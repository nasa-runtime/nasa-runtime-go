package nasched

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"nasa/nalog"
	"nasa/napart"
	"nasa/natelemetry"
)

// TaskSnapshot 是一个命名调度的本地触发和实际执行事实。
type TaskSnapshot struct {
	OwnerID       uint64 // 当前进程中的调度实例身份。
	TaskID        uint64 // 当前调度实例中的固定注册序号。
	Name          string // 注册时固定的有限任务名。
	Submitting    int    // 已占调度容量、尚未取得提交结果的触发；正文可能已经开始。
	Active        int    // 已受理但尚未真正结束的执行数。
	Accepted      uint64 // 成功交给 Runner 的触发数。
	Rejected      uint64 // 因容量、关闭或任务并发上限而跳过的触发数。
	Completed     uint64 // 已取得真实终态的执行数。
	Failed        uint64 // Completed 中业务失败、取消或 panic 的执行数。
	LeaderSkipped uint64 // 因当前节点不具备该任务的领导资格而跳过的触发数。
}

type managedTask struct {
	key        string
	identity   string
	run        func(context.Context) error
	leader     LeaderGate
	timeout    time.Duration
	misfire    MisfirePolicy
	mode       string
	initial    time.Duration
	period     time.Duration
	cron       *cron.SpecSchedule
	maximum    int
	stats      TaskSnapshot
	rejections [3]nalog.EventGate
	claimFault nalog.EventGate
	sweepFault nalog.EventGate
}

// Scheduler 是可独立关闭的本地调度 owner；所有任务通过指定 Runner 受理。
// 不提供持久化、分布式唯一执行或 RedisJob 的跨语言 cron 合同。
type Scheduler struct {
	mu            sync.Mutex
	runner        *napart.Runner
	options       SchedulerOptions
	maximum       int
	capacity      int
	active        int
	tasks         []*managedTask
	started       bool
	stopped       bool
	ctx           context.Context
	cancel        context.CancelFunc
	loops         sync.WaitGroup
	executions    sync.WaitGroup
	done          chan struct{}
	ownerID       uint64
	logger        *slog.Logger
	registerFault nalog.EventGate
	startFault    nalog.EventGate
	waitFault     nalog.EventGate
}

// NewScheduler 业务作用：创建有界调度注册表，实际任务使用未采样根传播链路。
// 参数说明：
// - runner：执行任务的独立 owner；应用内应绑定同一个共享准入。
// - maximum：最多注册的任务数，范围 1..65536。
// 返回：未启动的调度器，不接管外部 Runner 的关闭权；非法配置拒绝。
func NewScheduler(runner *napart.Runner, maximum int) (*Scheduler, error) {
	return NewSchedulerWithRecorder(runner, maximum, natelemetry.SpanRecorder{})
}

// NewSchedulerWithRecorder 业务作用：为本调度实例冻结实际任务的可选跨度记录器，并保留原 Runner 受理门禁。
// 参数说明：
// - runner：独立拥有执行容量的任务执行器。
// - maximum：本调度实例的任务登记上限，范围 1..65536。
// - recorder：借用的跨度记录器，零值仅建立未采样链路。导出器的排干和关闭由宿主负责。
// 返回：未启动的调度器。非法 Runner 或容量拒绝，构造时不记录任务跨度。
func NewSchedulerWithRecorder(runner *napart.Runner, maximum int, recorder natelemetry.SpanRecorder) (*Scheduler, error) {
	return NewSchedulerWithOptions(runner, maximum, SchedulerOptions{SpanRecorder: recorder})
}

// NewSchedulerWithOptions 业务作用：固定本实例的容量、可选记录器与分组领导资格来源。
// 参数说明：
// - runner：独立拥有执行容量的任务执行器。
// - maximum：本调度实例的任务登记上限，范围 1..65536。
// - options：宿主借用的记录器及默认和分组门禁，门禁映射在返回前复制。
// 返回：尚未启动的调度器；非法执行域、容量或分组门禁拒绝，无后台副作用。
func NewSchedulerWithOptions(runner *napart.Runner, maximum int, options SchedulerOptions) (*Scheduler, error) {
	if runner == nil || maximum < 1 || maximum > 65536 {
		observeSchedulerConfig(false)
		return nil, errors.New("nasched: invalid scheduler configuration")
	}
	if len(options.GroupLeaders) > 65536 {
		observeSchedulerConfig(false)
		return nil, ErrLeaderGate
	}
	for group, gate := range options.GroupLeaders {
		if group == "" || gate == nil {
			observeSchedulerConfig(false)
			return nil, ErrLeaderGate
		}
	}
	if !freezeMisfireOptions(&options) {
		observeSchedulerConfig(false)
		return nil, ErrClaimPlan
	}
	options.GroupLeaders = maps.Clone(options.GroupLeaders)
	ctx, cancel := context.WithCancel(context.Background())
	ownerID := schedulerSequence.Add(1)
	s := &Scheduler{
		runner:   runner,
		options:  options,
		maximum:  maximum,
		capacity: runner.Snapshot().Capacity,
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
		ownerID:  ownerID,
		logger:   schedulerLogger.With("runtime", "scheduler", "owner_id", ownerID, "runner_owner_id", runner.Snapshot().OwnerID),
	}
	observeSchedulerConfig(true)
	s.logger.Info("scheduler created", "operation", "create", "state_sequence", 1, "maximum", maximum, "capacity", s.capacity)
	return s, nil
}

// Register 业务作用：在启动前冻结一项本地调度，所有表达式和时区提前校验。
// 参数说明：
// - name：本 owner 内唯一的非空名称。
// - key：交给 Runner 的固定路由键，同分区仍串行。
// - schedule：Cron、FixedRate、FixedDelay 或 OneShot 的值；不接受可变指针。
// - task：接收本调度 owner 取消信号的业务正文。
// 返回：成功登记；重名、超出容量、已经启动或配置非法时拒绝。
// FixedRate 的零 MaxInFlight 使用 Runner 总容量；Cron 的单任务并发上限为一。
func (s *Scheduler) Register(name, key string, schedule Schedule, task func(context.Context) error) error {
	return s.RegisterWithOptions(name, key, schedule, task, TaskOptions{})
}

// RegisterWithOptions 业务作用：冻结计划、顺序域、领导来源、实际执行期限和持久认领策略。
// 参数说明：
// - name：本实例唯一的任务名。
// - key：交给 Runner 的分区路由键。
// - schedule：四种受支持的值计划。
// - task：只有取得真实执行资格才能开始的正文。
// - options：是否要求领导资格、选择的组、正文超时与持久认领策略。
// 返回：完整登记成功。无效输入、重名、容量耗尽或已启动时拒绝。
func (s *Scheduler) RegisterWithOptions(name, key string, schedule Schedule, task func(context.Context) error, options TaskOptions) error {
	if name == "" || schedule == nil || task == nil || options.Timeout < 0 {
		s.observeRegistration("invalid_task")
		return errors.New("nasched: invalid task")
	}
	compiled, err := compileManaged(schedule, s.runner.Snapshot().Capacity)
	if err != nil {
		s.observeRegistration("invalid_schedule")
		return err
	}
	_, isCron := schedule.(Cron)
	if options.Misfire > MisfireFireOnce || options.Misfire != MisfireSkip &&
		(!isCron || !options.Leader || compiled.mode != "disabled" && s.options.FireLog == nil) {
		s.observeRegistration("invalid_claim_plan")
		return ErrClaimPlan
	}
	if options.Leader {
		compiled.leader = s.options.GroupLeaders[options.Group]
		if compiled.leader == nil {
			compiled.leader = s.options.DefaultLeader
		}
		if compiled.leader == nil {
			s.observeRegistration("leader_gate_missing")
			return ErrLeaderGate
		}
	}
	compiled.key = key
	compiled.identity = name
	if value, ok := schedule.(Cron); ok && compiled.cron != nil {
		compiled.identity = name + "|cron|" + value.Expr + "|" + compiled.cron.Location.String()
	}
	compiled.run = task
	compiled.timeout = options.Timeout
	compiled.misfire = options.Misfire
	compiled.stats.Name = name
	s.mu.Lock()
	if s.started || s.stopped {
		// 注册集合冻结后不得新增执行责任，锁外日志不改变本次拒绝裁决。
		s.mu.Unlock()
		s.observeRegistration("registration_closed")
		return errors.New("nasched: registration closed")
	}
	if len(s.tasks) == s.maximum {
		s.mu.Unlock()
		s.observeRegistration("registration_capacity")
		return errors.New("nasched: registration capacity exhausted")
	}
	for _, existing := range s.tasks {
		if existing.stats.Name == name {
			s.mu.Unlock()
			s.observeRegistration("duplicate_task")
			return fmt.Errorf("nasched: duplicate task %q", name)
		}
	}
	compiled.stats.OwnerID = s.ownerID
	compiled.stats.TaskID = uint64(len(s.tasks) + 1)
	s.tasks = append(s.tasks, compiled)
	s.mu.Unlock()
	s.observeRegistration("")
	s.logger.Info("scheduler task registered", "operation", "register", "task_id", compiled.stats.TaskID, "mode", compiled.mode, "max_inflight", compiled.maximum)
	return nil
}

// compileManaged 业务作用：把可变配置值转为不可变的本地触发计划。
// 参数说明：
// - schedule：四种受支持的值形式。
// - capacity：执行域提供的全局硬容量。
// 返回：已校验计划；cron 仅接受六字段，禁用表达式不触发任务。
func compileManaged(schedule Schedule, capacity int) (*managedTask, error) {
	task := &managedTask{maximum: 1}
	switch value := schedule.(type) {
	case Cron:
		if err := value.validate(); err != nil {
			return nil, err
		}
		if value.Expr == "-" {
			task.mode = "disabled"
			return task, nil
		}
		// 时区只由 Zone 冻结，拒绝表达式内的第二来源，避免静默覆盖配置。
		if len(strings.Fields(value.Expr)) != 6 {
			return nil, errors.New("nasched: six-field cron without timezone prefix required")
		}
		location, err := loadLocation(value.Zone)
		if err != nil {
			return nil, err
		}
		parser := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
		parsed, err := parser.Parse(value.Expr)
		if err != nil {
			return nil, err
		}
		spec, ok := parsed.(*cron.SpecSchedule)
		if !ok {
			return nil, errors.New("nasched: six-field cron required")
		}
		spec.Location = location
		task.mode = "cron"
		task.cron = spec
	case FixedRate:
		if err := value.validate(); err != nil {
			return nil, err
		}
		task.mode = "rate"
		task.initial = value.InitialDelay
		task.period = value.Period
		task.maximum = value.MaxInFlight
		if task.maximum == 0 {
			task.maximum = capacity
		}
	case FixedDelay:
		if err := value.validate(); err != nil {
			return nil, err
		}
		task.mode = "delay"
		task.initial = value.InitialDelay
		task.period = value.Delay
	case OneShot:
		if err := value.validate(); err != nil {
			return nil, err
		}
		task.mode = "once"
		task.initial = value.Delay
	default:
		return nil, errors.New("nasched: schedule must be an immutable value")
	}
	return task, nil
}

// Start 业务作用：冻结注册表并启动等待开放的正常触发和补偿巡检。
// 参数说明：
// - activation：应用共享开放通知；nil 表示独立运行并立即开始计时。
// 返回：成功启动；重复启动或已经关闭时拒绝，不重复创建循环。
func (s *Scheduler) Start(activation <-chan struct{}) error {
	s.mu.Lock()
	if s.started || s.stopped {
		s.mu.Unlock()
		if decision := s.startFault.Failure(); decision.Emit {
			s.logger.Warn("scheduler start rejected", "operation", "start", "reason", "already_started_or_stopped", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return errors.New("nasched: scheduler already started or stopped")
	}
	s.started = true
	s.loops.Add(len(s.tasks))
	count := len(s.tasks)
	var misfires []*managedTask
	for _, task := range s.tasks {
		go s.runManaged(task, activation)
		if task.misfire == MisfireFireOnce && task.cron != nil {
			misfires = append(misfires, task)
		}
	}
	if len(misfires) != 0 {
		s.loops.Add(1)
		go s.runMisfire(activation, misfires)
	}
	go func() {
		// 触发循环全部退出之后才等待执行，防止等待归零后又登记新的已受理任务。
		s.loops.Wait()
		s.executions.Wait()
		s.completeManaged()
	}()
	s.mu.Unlock()
	s.logger.Info("scheduler started", "operation", "start", "state_sequence", 2, "registered", count, "activation_required", activation != nil)
	return nil
}

// runManaged 业务作用：按固定触发计划提交任务，错过的周期不无限追赶。
// 参数说明：
// - task：冻结的命名计划。
// - activation：成功开放通知，失败启动时由本 owner 的取消信号解除等待。
// 返回：一次性触发结束或调度停止；仍在运行的正文由 executions 保留责任。
func (s *Scheduler) runManaged(task *managedTask, activation <-chan struct{}) {
	defer s.loops.Done()
	if activation != nil {
		select {
		case <-activation:
		case <-s.ctx.Done():
			return
		}
	}
	if task.mode == "disabled" {
		s.logger.Info("scheduler task disabled", "operation", "activate", "task_id", task.stats.TaskID, "mode", task.mode)
		return
	}
	// 停止与开放同时可见时优先保留撤权，不把取消后的循环称为已激活。
	if s.ctx.Err() != nil {
		return
	}
	s.logger.Info("scheduler task activated", "operation", "activate", "task_id", task.stats.TaskID, "mode", task.mode)
	next := time.Now().Add(task.initial)
	if task.mode == "cron" {
		next = task.cron.Next(time.Now())
	}
	for !next.IsZero() {
		if !s.waitUntil(next) {
			return
		}
		receipt := s.fireManaged(task, next)
		switch task.mode {
		case "once":
			return
		case "delay":
			if receipt != nil {
				select {
				case <-receipt.Done():
				case <-s.ctx.Done():
					return
				}
			}
			// 固定延迟锚定真实执行结束；拒绝的触发从本次拒绝后退避一个间隔。
			next = time.Now().Add(task.period)
		case "rate":
			next = next.Add(task.period)
			if now := time.Now(); !next.After(now) {
				elapsed := now.Sub(next)
				next = next.Add((elapsed / task.period) * task.period).Add(task.period)
			}
		case "cron":
			next = task.cron.Next(time.Now())
		}
	}
	if task.mode == "cron" && s.ctx.Err() == nil {
		s.logger.Warn("scheduler cron has no next occurrence", "operation", "schedule_exhausted", "task_id", task.stats.TaskID, "reason", "no_future_occurrence")
	}
}

// waitUntil 业务作用：在同一 owner 取消信号下等待触发，不在停机后发出新任务。
// 参数说明：
// - deadline：已经确定的下一触发时刻。
// 返回：到时为 true，停止为 false。
func (s *Scheduler) waitUntil(deadline time.Time) bool {
	if s.ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-timer.C:
		return s.ctx.Err() == nil
	case <-s.ctx.Done():
		return false
	}
}

// fireManaged 业务作用：以正常拍点的名义时刻作为同拍认领界线。
// 参数说明：
// - task：当前触发的冻结任务。
// - scheduledAt：本次计划触发的原时刻，可能早于实际获准执行的时刻。
// 返回：本次实际受理凭据。容量、关闭或领导资格拒绝时为空。
func (s *Scheduler) fireManaged(task *managedTask, scheduledAt time.Time) *napart.Submission {
	return s.fireWithClaimThreshold(task, scheduledAt, scheduledAt.UnixMilli())
}

// fireWithClaimThreshold 业务作用：为正常触发与补偿共用执行权和结果观察，按各自界线认领同一账本。
// 参数说明：
// - task：当前的冻结任务。
// - scheduledAt：本次应执行的原名义时刻。
// - staleBeforeMS：原认领可覆盖的严格 Unix 毫秒界线。
// 返回：实际受理凭据。拒绝时按有限类别记录，不创建额外业务责任。
func (s *Scheduler) fireWithClaimThreshold(task *managedTask, scheduledAt time.Time, staleBeforeMS int64) *napart.Submission {
	event := s.runEvent(task, scheduledAt)
	// 先复验本次拍点的领导资格，跟随节点不占用本地提交容量。
	if !task.leader.allows() {
		s.recordLeaderSkip(task)
		s.skipped(event, SkipNotLeader)
		return nil
	}
	s.mu.Lock()
	// 结果观察也占用容量，防止正文快速结束而尚未收尾的观察任务持续累积。
	if s.stopped || s.active >= s.capacity || task.stats.Active+task.stats.Submitting >= task.maximum {
		index, reason := 0, "scheduler_capacity"
		skip := SkipInFlightLimit
		if s.stopped {
			index, reason = 2, "admission_closed"
			skip = SkipAdmission
		} else if task.stats.Active+task.stats.Submitting >= task.maximum {
			index, reason = 1, "task_capacity"
		}
		task.stats.Rejected++
		s.mu.Unlock()
		s.observeTrigger(task, index, reason)
		s.skipped(event, skip)
		return nil
	}
	// 先登记有限提交责任再释放门禁锁；Runner 的日志 I/O 不得阻止调度撤权。
	task.stats.Submitting++
	s.active++
	s.executions.Add(1)
	s.mu.Unlock()
	entered := false
	receipt, err := s.runner.TrySubmit(s.ctx, task.key, func(ctx context.Context) error {
		// 排队期间可能交接任期，旧触发须在首次进入正文前复验本地门禁。
		if !task.leader.allows() {
			s.recordLeaderSkip(task)
			s.skipped(event, SkipNotLeader)
			return nil
		}
		if !s.claimTask(ctx, task, event, staleBeforeMS) {
			return nil
		}
		entered = true
		begin := event
		begin.Phase = RunStarted
		s.options.Recorder.record(begin)
		// 只有 Runner 真正进入正文才建立跨度，容量拒绝或在队列中撤销的触发没有实际执行。
		return s.runTracedTask(ctx, task, scheduledAt)
	})
	s.mu.Lock()
	task.stats.Submitting--
	if err != nil {
		s.active--
		task.stats.Rejected++
		s.mu.Unlock()
		// Runner 负责其准入失败的主事件；此处仅保留调度关联，不重复输出 WARN。
		s.logger.Debug("scheduler runner submission rejected", "operation", "submit", "task_id", task.stats.TaskID, "reason", "runner_rejected")
		s.skipped(event, rejectedRunReason(err))
		s.executions.Done()
		return nil
	}
	task.stats.Active++
	task.stats.Accepted++
	s.mu.Unlock()
	s.observeTrigger(task, -1, "")
	s.logger.Debug("scheduler execution accepted", "operation", "submit", "task_id", task.stats.TaskID, "runner_task_id", receipt.ID(), "result", "accepted")
	go func() {
		defer s.executions.Done()
		outcome, _ := receipt.Wait(context.Background())
		// 等待原凭据后才读取 entered，回调尚未结束时不发布完成。
		s.observeRunOutcome(event, entered, outcome)
		// 观察日志仍属于有限执行责任，输出结束前保留容量，防止慢日志堆积观察 goroutine。
		// 正文失败由 Runner 记录，调度只提供凭据映射，不再逐层重复 ERROR。
		s.logger.Debug("scheduler execution observed", "operation", "execution_complete", "task_id", task.stats.TaskID, "runner_task_id", receipt.ID(), "failed", outcome.Err != nil)
		s.mu.Lock()
		task.stats.Active--
		s.active--
		task.stats.Completed++
		if outcome.Err != nil {
			task.stats.Failed++
		}
		s.mu.Unlock()
	}()
	return receipt
}

// StopAdmission 业务作用：停止触发并请求已受理正文协作取消，不提前归还执行额度。
// 参数说明: 无。
// 返回：无返回值；重复调用安全，未启动的 owner 也可关闭。
func (s *Scheduler) StopAdmission() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	// 先冻结触发和传播协作取消，再释放锁输出，慢日志不能延迟撤权。
	s.stopped = true
	s.cancel()
	unstarted := !s.started
	pending := s.active
	s.mu.Unlock()
	s.logger.Info("scheduler admission closed", "operation", "admission_stop", "state_sequence", 3, "pending", pending)
	if unstarted {
		s.completeManaged()
	}
}

// Wait 业务作用：同时等待触发循环和全部已受理正文真实结束。
// 参数说明：
// - ctx：本次等待期限；应先 StopAdmission。
// 返回：真实退出或观察取消，不关闭外部 Runner。
func (s *Scheduler) Wait(ctx context.Context) error {
	select {
	case <-s.done:
		return nil
	default:
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		select {
		case <-s.done:
			return nil
		default:
		}
		s.observeWait(ctx.Err())
		return ctx.Err()
	}
}

// Shutdown 业务作用：停止并等待本调度 owner 的全部执行责任。
// 参数说明：
// - ctx：调用方的统一等待期限。
// 返回：完成或等待错误；调用方可再次观察同一 owner。
func (s *Scheduler) Shutdown(ctx context.Context) error {
	s.StopAdmission()
	return s.Wait(ctx)
}

// Snapshot 业务作用：提供有限注册任务集合的实际执行与拒绝计数。
// 参数说明: 无。
// 返回：独立快照，不含正文、依赖资源或业务 key。
func (s *Scheduler) Snapshot() []TaskSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]TaskSnapshot, len(s.tasks))
	for i, task := range s.tasks {
		result[i] = task.stats
	}
	return result
}
