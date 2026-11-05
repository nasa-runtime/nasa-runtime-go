package nasched

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
	"nasa/nalog"
)

type registered struct {
	name     string
	schedule Schedule
	task     Task
}

var (
	mu                  sync.Mutex
	tasks               []registered
	legacyCurrent       *legacyScheduler
	legacyRegisterFault nalog.EventGate
	legacyStartFault    nalog.EventGate
	legacyResetFault    nalog.EventGate
)

type legacyScheduler struct {
	mu         sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	stopped    bool
	ready      chan struct{}
	done       chan struct{}
	stopDone   chan struct{}
	loops      sync.WaitGroup
	executions sync.WaitGroup
	cron       *cron.Cron
	cronLog    *legacyCronLogger
	tasks      []*legacyTask
	logger     *slog.Logger
}

type legacyTask struct {
	schedule  Schedule
	run       Task
	logger    *slog.Logger
	inflight  atomic.Int64
	completed atomic.Uint64
	failed    atomic.Uint64
	fault     [5]nalog.EventGate
	overload  nalog.EventGate
}

// Register 业务作用：在包级调度未运行时登记不可变的兼容计划。
// 参数说明：
// - name：当前注册集合内唯一的非空名称，不写入组件日志。
// - schedule：四种受支持的配置值；cron 表达式和时区在 Start 时完整解析。
// - task：业务正文；不接收运行时 context，关闭仍等待其真实返回。
// 返回：登记成功；非法输入、重名、运行或排干期间拒绝，不更改已有集合。
func Register(name string, schedule Schedule, task Task) error {
	reason, err := validateLegacyRegistration(name, schedule, task)
	if err == nil {
		mu.Lock()
		if legacyCurrent != nil {
			// 运行和排干阶段都保留冻结集合，不能让迟到注册绕过旧实例的责任边界。
			reason, err = "registration_closed", errors.New("nasched: registration closed")
		} else {
			for _, existing := range tasks {
				if existing.name == name {
					reason, err = "duplicate_task", fmt.Errorf("nasched: duplicate task %q", name)
					break
				}
			}
			if err == nil {
				tasks = append(tasks, registered{
					name:     name,
					schedule: schedule,
					task:     task,
				})
			}
		}
		mu.Unlock()
	}
	observeLegacyConfig(&legacyRegisterFault, "register", reason)
	return err
}

// validateLegacyRegistration 业务作用：在触及注册集合前拒绝不可冻结的配置或无正文计划。
// 参数说明：
// - name：候选任务名称。
// - schedule：候选配置值。
// - task：候选正文。
// 返回：有限拒绝原因及错误；成功时两者为空，不解析 cron 时区。
func validateLegacyRegistration(name string, schedule Schedule, task Task) (string, error) {
	if name == "" || task == nil {
		return "invalid_task", errors.New("nasched: invalid task")
	}
	switch schedule.(type) {
	case Cron, FixedRate, FixedDelay, OneShot:
	default:
		return "invalid_schedule", errors.New("nasched: schedule must be an immutable value")
	}
	if err := schedule.validate(); err != nil {
		return "invalid_schedule", err
	}
	return "", nil
}

// Start 业务作用：完整准备包级任务集合后启动独立执行域，避免部分配置提前执行。
// 参数说明：
// - ctx：本执行域的生命周期；取消会停止所有触发，包括 cron。
// 返回：已启动或正在运行时成功；配置无效或旧执行域仍在排干时拒绝，可在排干后重新启动。
func Start(ctx context.Context) error {
	if ctx == nil || ctx.Err() != nil {
		observeLegacyConfig(&legacyStartFault, "start", "invalid_context")
		return errors.New("nasched: live context required")
	}
	mu.Lock()
	if current := legacyCurrent; current != nil {
		current.mu.Lock()
		stopped := current.stopped || current.ctx.Err() != nil
		current.mu.Unlock()
		mu.Unlock()
		if stopped {
			// 旧任务真实结束前禁止新执行域并行接管同一包级注册集合。
			observeLegacyConfig(&legacyStartFault, "start", "draining")
			return errors.New("nasched: scheduler draining")
		}
		return nil
	}
	owner, reason, err := prepareLegacy(ctx, tasks)
	if err != nil {
		mu.Unlock()
		observeLegacyConfig(&legacyStartFault, "start", reason)
		return err
	}
	legacyCurrent = owner
	// 先登记所有循环及启动日志责任，再允许停止观察；日志始终在注册锁外。
	owner.loops.Add(1)
	for _, task := range owner.tasks {
		if _, isCron := task.schedule.(Cron); !isCron {
			owner.loops.Add(1)
			go owner.runLoop(task)
		}
	}
	if owner.cron != nil {
		owner.cron.Start()
	}
	go owner.finish()
	mu.Unlock()
	defer owner.loops.Done()
	observeLegacyConfig(&legacyStartFault, "start", "")
	owner.logger.Info("legacy scheduler started", "operation", "start", "state_sequence", 1, "registered", len(owner.tasks))
	for _, task := range owner.tasks {
		mode := "enabled"
		if value, ok := task.schedule.(Cron); ok && value.Expr == "-" {
			mode = "disabled"
		}
		task.logger.Info("legacy schedule installed", "operation", "activate", "result", mode)
	}
	close(owner.ready)
	return nil
}

// prepareLegacy 业务作用：冻结任务身份并完整校验 cron，准备阶段不启动任何后台任务。
// 参数说明：
// - ctx：本次执行域的父生命周期。
// - definitions：注册锁内冻结的候选集合。
// 返回：可启动执行域；任一配置无效时撤销候选 context 并返回有限原因与错误。
func prepareLegacy(ctx context.Context, definitions []registered) (*legacyScheduler, string, error) {
	runCtx, cancel := context.WithCancel(ctx)
	owner := &legacyScheduler{
		ctx:      runCtx,
		cancel:   cancel,
		ready:    make(chan struct{}),
		done:     make(chan struct{}),
		stopDone: make(chan struct{}),
		logger:   schedulerLogger.With("runtime", "legacy", "owner_id", schedulerSequence.Add(1)),
	}
	for index, definition := range definitions {
		task := &legacyTask{
			schedule: definition.schedule,
			run:      definition.task,
			logger:   owner.logger.With("task_id", index+1),
		}
		owner.tasks = append(owner.tasks, task)
		value, isCron := definition.schedule.(Cron)
		if !isCron || value.Expr == "-" {
			continue
		}
		location, err := loadLocation(value.Zone)
		if err != nil {
			// 候选尚未发布，先撤销其生命周期，不留下部分任务或备用触发源。
			cancel()
			return nil, "invalid_zone", err
		}
		if owner.cron == nil {
			owner.cronLog = &legacyCronLogger{
				logger: owner.logger,
				done:   make(chan struct{}),
			}
			owner.cron = cron.New(cron.WithSeconds(), cron.WithLocation(location), cron.WithLogger(owner.cronLog))
		} else if location.String() != owner.cron.Location().String() {
			// 同一兼容 cron 实例只有一个默认时区，配置不一致时整批拒绝。
			cancel()
			return nil, "inconsistent_zone", errors.New("nasched: package cron requires one zone")
		}
		if _, err := owner.cron.AddFunc(value.Expr, func() {
			if owner.awaitReady() && owner.admit(task, 0) {
				owner.execute(task)
			}
		}); err != nil {
			// 表达式准备失败时不启动其它已准备任务，避免部分生效。
			cancel()
			return nil, "invalid_expression", err
		}
	}
	return owner, "", nil
}

// Shutdown 业务作用：撤销包级执行域的触发资格，并等待当前正文和全部日志责任结束。
// 参数说明: 无。
// 返回：当前执行域实际退出；没有调用方等待上限，重复调用等待同一个实例，不关闭新实例。
func Shutdown() {
	mu.Lock()
	owner := legacyCurrent
	mu.Unlock()
	if owner == nil {
		return
	}
	owner.stop()
	<-owner.done
}

// Reset 业务作用：清空已经停止的包级注册集合，供宿主安装新计划。
// 参数说明: 无。
// 返回：无返回值；运行或排干期间拒绝清空并保留原集合，记录有限警告。
func Reset() {
	mu.Lock()
	busy := legacyCurrent != nil
	if !busy {
		tasks = nil
	}
	mu.Unlock()
	reason := ""
	if busy {
		reason = "scheduler_active"
	}
	observeLegacyConfig(&legacyResetFault, "reset", reason)
	if !busy {
		schedulerLogger.Info("legacy schedule registry cleared", "runtime", "legacy", "operation", "reset")
	}
}

// stop 业务作用：先撤销所有触发资格并传播取消，再记录停止开始。
// 参数说明: 无。
// 返回：无返回值；重复调用不重复日志，正文仍由执行域保留直到真正退出。
func (s *legacyScheduler) stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	// 撤权先于输出，慢日志不允许 cron 或周期循环继续受理正文。
	s.stopped = true
	s.cancel()
	s.mu.Unlock()
	defer close(s.stopDone)
	s.logger.Info("legacy scheduler admission closed", "operation", "admission_stop", "state_sequence", 2)
}

// finish 业务作用：保留父取消或显式停止后的真实关闭责任，不持注册锁等待业务正文。
// 参数说明: 无。
// 返回：cron、循环、执行及终态日志全部结束后释放包级实例并关闭 done。
func (s *legacyScheduler) finish() {
	<-s.ctx.Done()
	s.stop()
	if s.cron != nil {
		<-s.cron.Stop().Done()
		// cron 的 Stop 只等待 job；适配器另行保留其最后一条循环日志责任。
		<-s.cronLog.done
	}
	s.loops.Wait()
	// 全部触发源结束后才等待执行，避免 Wait 观察归零后又出现新的 Add。
	s.executions.Wait()
	<-s.stopDone
	var completed, failed, suppressed, skipped uint64
	for _, task := range s.tasks {
		completed += task.completed.Load()
		failed += task.failed.Load()
		for index := range task.fault {
			suppressed += task.fault[index].Snapshot().Suppressed
		}
		skipped += task.overload.Snapshot().Suppressed
	}
	var cronSuppressed uint64
	if s.cronLog != nil {
		cronSuppressed = s.cronLog.fault.Snapshot().Suppressed
	}
	s.logger.Info("legacy scheduler work completed", "operation", "work_complete", "state_sequence", 3,
		"completed", completed, "failed", failed, "failure_suppressed", suppressed, "capacity_suppressed", skipped,
		"cron_suppressed", cronSuppressed,
	)
	mu.Lock()
	if legacyCurrent == s {
		legacyCurrent = nil
	}
	close(s.done)
	mu.Unlock()
}

// awaitReady 业务作用：阻止完整安装日志结束前开始正文，并优先观察停止信号。
// 参数说明: 无。
// 返回：已开放且未取消为 true；失败启动或停止为 false。
func (s *legacyScheduler) awaitReady() bool {
	select {
	case <-s.ready:
		return s.ctx.Err() == nil
	case <-s.ctx.Done():
		return false
	}
}

// admit 业务作用：在同一停止门禁内登记本次执行与真实并发责任。
// 参数说明：
// - task：已冻结的计划。
// - maximum：当前计划的并发上限；零表示兼容入口不限。
// 返回：已登记执行时为 true；停止或过载为 false，拒绝日志在锁外输出。
func (s *legacyScheduler) admit(task *legacyTask, maximum int) bool {
	s.mu.Lock()
	if s.stopped || s.ctx.Err() != nil {
		// 停止或父取消后不能因 ticker 与取消同时就绪而新增正文。
		s.mu.Unlock()
		return false
	}
	if maximum > 0 && task.inflight.Load() >= int64(maximum) {
		s.mu.Unlock()
		if decision := task.overload.Failure(); decision.Emit {
			task.logger.Warn("legacy trigger skipped", "operation", "trigger", "reason", "task_capacity", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return false
	}
	task.inflight.Add(1)
	s.executions.Add(1)
	s.mu.Unlock()
	if decision := task.overload.Recovery(); decision.Emit {
		task.logger.Info("legacy trigger admission resumed", "operation", "trigger", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	return true
}

// execute 业务作用：在已登记的执行名额内同步调用正文，并分类失败或异常退出。
// 参数说明：
// - task：已经受理并持有执行责任的计划。
// 返回：正文和失败日志结束后归还名额；Goexit 撤销整个执行域再报告异常。
func (s *legacyScheduler) execute(task *legacyTask) {
	returned := false
	var err error
	defer s.executions.Done()
	defer task.inflight.Add(-1)
	defer func() {
		reason, level, index := "", nalog.LevelError, 0
		if recover() != nil {
			reason, index = "task_panicked", 1
		} else if !returned {
			// 正文异常退出可能永久丢失串行触发循环，先撤销整个执行域的准入。
			s.stop()
			reason, index = "execution_exited", 2
		} else if err != nil {
			reason = "execution_failed"
			if errors.Is(err, context.Canceled) {
				level, reason, index = nalog.LevelInfo, "canceled", 3
			} else if errors.Is(err, context.DeadlineExceeded) {
				level, reason, index = nalog.LevelWarn, "deadline_exceeded", 4
			}
		}
		task.completed.Add(1)
		if reason == "" {
			for index, cause := range []string{"execution_failed", "task_panicked", "execution_exited", "canceled", "deadline_exceeded"} {
				if decision := task.fault[index].Recovery(); decision.Emit {
					task.logger.Info("legacy execution recovered", "operation", "task_complete", "reason", cause, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
				}
			}
			return
		}
		task.failed.Add(1)
		if decision := task.fault[index].Failure(); decision.Emit {
			task.logger.Log(context.Background(), slog.Level(level), "legacy execution failed", "operation", "task_complete", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}()
	err = task.run()
	returned = true
}

// runLoop 业务作用：驱动非 cron 计划，保留串行正文或独立固定频率执行的关闭责任。
// 参数说明：
// - task：冻结的计划及正文。
// 返回：停止或一次性执行结束；实际并发正文由 executions 独立等待。
func (s *legacyScheduler) runLoop(task *legacyTask) {
	defer s.loops.Done()
	if !s.awaitReady() {
		return
	}
	var initial, period time.Duration
	maximum, parallel := 0, false
	switch value := task.schedule.(type) {
	case FixedRate:
		initial, period, maximum, parallel = value.InitialDelay, value.Period, value.MaxInFlight, true
	case FixedDelay:
		initial, period = value.InitialDelay, value.Delay
	case OneShot:
		initial = value.Delay
	}
	if !waitLegacy(s.ctx, initial) {
		return
	}
	var ticker *time.Ticker
	if parallel {
		ticker = time.NewTicker(period)
		defer ticker.Stop()
	}
	for {
		if s.admit(task, maximum) {
			if parallel {
				go s.execute(task)
			} else {
				s.execute(task)
			}
		}
		if period == 0 {
			return
		}
		if parallel {
			select {
			case <-ticker.C:
			case <-s.ctx.Done():
				return
			}
		} else if !waitLegacy(s.ctx, period) {
			return
		}
	}
}

// waitLegacy 业务作用：在兼容执行域的同一取消信号下等待延迟。
// 参数说明：
// - ctx：执行域生命周期。
// - delay：非负等待间隔。
// 返回：间隔到期且仍未取消为 true，否则为 false。
func waitLegacy(ctx context.Context, delay time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// observeLegacyConfig 业务作用：对固定入口的拒绝和恢复限频，不保存任意名称或配置历史。
// 参数说明：
// - gate：入口固定持有的限频状态。
// - operation：注册、启动或清空入口。
// - reason：有限拒绝原因；空串表示成功。
// 返回：无返回值；原始错误由调用方接收，不自动输出到日志。
func observeLegacyConfig(gate *nalog.EventGate, operation, reason string) {
	if reason == "" {
		if decision := gate.Recovery(); decision.Emit {
			schedulerLogger.Info("legacy configuration accepted", "runtime", "legacy", "operation", operation, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Failure(); decision.Emit {
		schedulerLogger.Warn("legacy configuration rejected", "runtime", "legacy", "operation", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

type legacyCronLogger struct {
	logger *slog.Logger
	done   chan struct{}
	fault  nalog.EventGate
}

// Info 业务作用：把 cron 内部正常事件送入统一 DEBUG 路径，并保留循环最终输出责任。
// 参数说明：
// - message：cron 的固定事件名称，未知值统一分类。
// - fields：第三方原始字段，不自动记录。
// 返回：无返回值；stop 日志返回后关闭循环观察通道。
func (l *legacyCronLogger) Info(message string, fields ...interface{}) {
	if message == "stop" {
		defer close(l.done)
	}
	switch message {
	case "start", "stop", "schedule", "wake", "run", "added", "removed":
	default:
		message = "other"
	}
	l.logger.Debug("legacy cron event", "operation", "cron", "event", message)
}

// Error 业务作用：接管 cron 的内部错误，避免第三方默认 logger 旁路与敏感正文泄漏。
// 参数说明：
// - err：第三方错误，不自动输出正文。
// - message：第三方错误描述，不自动输出正文。
// - fields：第三方原始字段，不自动记录。
// 返回：无返回值；固定来源限频，不递归调用第三方 logger。
func (l *legacyCronLogger) Error(err error, message string, fields ...interface{}) {
	if decision := l.fault.Failure(); decision.Emit {
		l.logger.Error("legacy cron failed", "operation", "cron", "reason", "cron_failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
