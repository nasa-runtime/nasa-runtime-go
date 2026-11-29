package hystrix

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrManagedConfiguration = errors.New("hystrix: invalid managed configuration")
	ErrManagedConflict      = errors.New("hystrix: managed runtime conflicts with existing owner")
	ErrManagedDirectory     = errors.New("hystrix: managed command directory rejected")
	ErrManagedClosed        = errors.New("hystrix: managed runtime closed")
	ErrManagedObserver      = errors.New("hystrix: managed observer exited abnormally")
)

// ManagedRuntimeOptions 给一个命令代次配置固定目录容量、隔离规则和应用路径前缀。
type ManagedRuntimeOptions struct {
	MaxCommands  int
	Isolation    []IsolationRule
	ContextPath  string
	Fallback     FallbackHandler
	CommandSlots []*CommandSlot
}

// ManagedRuntimeSnapshot 记录命令目录、真实在途活动以及两层退出证据。
type ManagedRuntimeSnapshot struct {
	Commands     int
	Active       int
	Running      bool
	ObserverDone bool
	Closed       bool
}

// ManagedRuntime 持有一代进程级 Hystrix 命令目录、真实执行与集中观测的关闭责任。
type ManagedRuntime struct {
	state *managedRuntimeState
}

type managedRuntimeState struct {
	mu           sync.Mutex
	limit        int
	commands     map[managedCommandIdentity]*Command
	slots        map[*commandSlotState]*Command
	routes       *isolationTable
	fallback     FallbackHandler
	active       int
	stopped      bool
	observerErr  error
	stop         chan struct{}
	idle         chan struct{}
	observerDone chan struct{}
	done         chan struct{}
}

type managedActivity struct {
	owner *managedRuntimeState
	refs  atomic.Int32
}

type managedCommandIdentity struct {
	name  string
	group string
}

// managedCommandOwner 与全局命令目录共用 registryMu，独立构造和换代不能交错交付。
var managedCommandOwner *managedRuntimeState

// StartManagedRuntime 业务作用：独占当前进程的命令目录并建立一个集中周期观测循环。
// 参数说明：
// - options：目录容量、固定隔离规则、上下文路径、终态处理器及启动代码槽。容量为零使用 256。
// 返回：当前代唯一 owner。已有独立命令、隔离配置或另一代尚未实际退出时拒绝。
func StartManagedRuntime(options ManagedRuntimeOptions) (*ManagedRuntime, error) {
	limit := options.MaxCommands
	if limit == 0 {
		limit = 256
	}
	if limit < 1 || limit > 4096 || len(options.Isolation) > limit || len(options.CommandSlots) > limit ||
		len(options.ContextPath) > 512 ||
		options.ContextPath != "" && !strings.HasPrefix(options.ContextPath, "/") {
		return nil, ErrManagedConfiguration
	}
	for _, rule := range options.Isolation {
		if len(rule.Pattern) > 512 || rule.MaxConcurrent > 65_536 || rule.TimeoutMs > 3_600_000 {
			return nil, ErrManagedConfiguration
		}
	}
	table, _, err := prepareIsolation(options.Isolation, options.ContextPath)
	if err != nil {
		return nil, ErrManagedConfiguration
	}
	state := &managedRuntimeState{
		limit:        limit,
		commands:     make(map[managedCommandIdentity]*Command),
		slots:        make(map[*commandSlotState]*Command),
		routes:       table,
		fallback:     options.Fallback,
		stop:         make(chan struct{}),
		idle:         make(chan struct{}),
		observerDone: make(chan struct{}),
		done:         make(chan struct{}),
	}
	slots, err := state.prepareSlots(options.CommandSlots)
	if err != nil {
		return nil, err
	}
	registryMu.Lock()
	if managedCommandOwner != nil || len(registry) != 0 || isolation.Load() != nil || globalFallback.Load() != nil {
		// 旧目录、独立规则或未完成退役仍有权使用现有入口，不能隐式收编或换代。
		registryMu.Unlock()
		return nil, ErrManagedConflict
	}
	var construction *managedActivity
	if len(slots) != 0 {
		// 启动槽的同步登记日志也属于原代，先接纳此责任再公布整个命令目录。
		construction, _ = state.admit()
	}
	// 规则完整后与命令目录一起安装，在线请求只能取得已经固定完整的本代隔离表。
	table.owner = state
	for slot := range state.slots {
		slot.hasManaged = true
	}
	registry = slots
	managedCommandOwner = state
	isolation.Store(&isolationState{table: table})
	registryMu.Unlock()
	go state.observe()
	go state.retire()
	if construction != nil {
		defer construction.release()
		complete := false
		defer func() {
			if !complete {
				// 构造观察异常退出后宿主拿不到代次，原后台收尾仍要永久撤销已安装目录。
				state.stopAdmission()
			}
		}()
		for _, command := range slots {
			command.observeCreated()
		}
		complete = true
	}
	return &ManagedRuntime{state: state}, nil
}

// Command 业务作用：将独立配置的命令绑定到本代进程目录并冻结其执行预算。
// 参数说明：
// - options：固定命令名、组、最大并发、等待期限和响应配置。
// 返回：命令已登记且构造观察结束时交付。无效、重名、容量耗尽或关闭时拒绝。
func (r *ManagedRuntime) Command(options Options) (*Command, error) {
	if r == nil || r.state == nil {
		return nil, ErrManagedClosed
	}
	registryMu.Lock()
	command, activity, err := r.state.register(options)
	registryMu.Unlock()
	if err != nil {
		return nil, err
	}
	defer activity.release()
	command.observeCreated()
	return command, nil
}

// register 业务作用：在全局目录锁内裁决唯一名称、容量和原代构造资格。
// 参数说明：
// - options：冻结前的原命令选项。
// 返回：实际命令与须在构造日志后归还的责任；失败时不增加执行或目录条目。
func (s *managedRuntimeState) register(options Options) (*Command, *managedActivity, error) {
	if managedCommandOwner != s {
		return nil, nil, ErrManagedClosed
	}
	identity, err := fixedCommandIdentity(&options)
	if err != nil {
		return nil, nil, err
	}
	if _, duplicate := s.commands[identity]; duplicate || len(s.commands) >= s.limit {
		return nil, nil, ErrManagedDirectory
	}
	activity, err := s.admit()
	if err != nil {
		return nil, nil, err
	}
	target := allocateCommand(options)
	target.managed = s
	// 发布后持有构造及观察责任，真实结束前旧代不能释放全局目录。
	s.commands[identity] = target
	registry = append(registry, target)
	return target, activity, nil
}

// IsRunning 业务作用：为宿主提供当前代实际接纳状态。
// 参数说明: 无。
// 返回：本代准入尚未永久关闭时为真。
func (r *ManagedRuntime) IsRunning() bool {
	if r == nil || r.state == nil {
		return false
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	return !r.state.stopped
}

// WithRunning 业务作用：在本代准入仍有效时，持有相同权威完成宿主的短时发布。
// 参数说明：
// - publish：同步内存发布动作，不阻塞、不执行 I/O，也不重新进入本运行时。
// 返回：原发布结果。观察已退出、关闭或参数非法时拒绝执行发布。
func (r *ManagedRuntime) WithRunning(publish func() error) error {
	if publish == nil {
		return ErrManagedConfiguration
	}
	if r == nil || r.state == nil {
		return ErrManagedClosed
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	if r.state.stopped {
		// 同一代已撤权后不允许本次发布给宿主新的接流证据。
		return ErrManagedClosed
	}
	return publish()
}

// StopAdmission 业务作用：永久撤销原代准入并通知周期任务退出。
// 参数说明: 无。
// 返回：无。已接纳责任继续使用原代，外层等待取消不能解除全局占有。
func (r *ManagedRuntime) StopAdmission() {
	if r != nil && r.state != nil {
		r.state.stopAdmission()
	}
}

// Close 业务作用：撤销新命令和业务准入，等待原代实际正文、日志和指标目录完成退役。
// 参数说明：
// - ctx：本次观察原代结束的期限，不延长也不取消后台真实收尾。
// 返回：全部结束返回原观察结论；超时仍保留原代的全局占有，可继续等待。
func (r *ManagedRuntime) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrManagedConfiguration
	}
	if r == nil || r.state == nil {
		return nil
	}
	r.StopAdmission()
	return waitManagedCompletion(ctx, r.state.done, func() error {
		return r.state.observerErr
	})
}

// Snapshot 业务作用：读取本代目录与执行退出状态，不执行日志或访问业务。
// 参数说明: 无。
// 返回：当前命令和实际活动计数、准入与退出证据；未构造状态视为已关闭。
func (r *ManagedRuntime) Snapshot() ManagedRuntimeSnapshot {
	if r == nil || r.state == nil {
		return ManagedRuntimeSnapshot{
			ObserverDone: true,
			Closed:       true,
		}
	}
	state := r.state
	registryMu.Lock()
	defer registryMu.Unlock()
	state.mu.Lock()
	defer state.mu.Unlock()
	return ManagedRuntimeSnapshot{
		Commands:     len(state.commands),
		Active:       state.active,
		Running:      !state.stopped,
		ObserverDone: managedFinished(state.observerDone),
		Closed:       managedFinished(state.done),
	}
}

// admit 业务作用：在关闭竞争中取得一次构造或业务执行的完整责任。
// 参数说明: 无。
// 返回：由实际调用者归还的唯一票据；停止后拒绝借用原代。
func (s *managedRuntimeState) admit() (*managedActivity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return nil, ErrManagedClosed
	}
	// 活动先计入原代再开放正文，关闭与同一计数锁共同裁决。
	s.active++
	activity := &managedActivity{owner: s}
	activity.refs.Store(1)
	return activity, nil
}

// admitManaged 业务作用：在通用和 HTTP 入口复验原命令的构造状态及本代业务权限。
// 参数说明: 无。
// 返回：受管活动或对应拒绝；独立命令沿原有执行限制，返回空受管活动。
func (c *Command) admitManaged() (*managedActivity, error) {
	if c.admissionFailure != nil {
		return nil, c.admissionFailure
	}
	if c.managed == nil {
		return nil, nil
	}
	return c.managed.admit()
}

// retain 业务作用：在受理者内部把同一活动延伸到异步正文及其终态观察。
// 参数说明: 无。
// 返回：无。必须在启动正文之前取得，不开启新的活动或绕过原代止流。
func (a *managedActivity) retain() {
	if a != nil {
		a.refs.Add(1)
	}
}

// release 业务作用：只有该活动的调用方和实际正文均结束时才归还本代责任。
// 参数说明: 无。
// 返回：无。已停止代次的最后责任退出时交付真实空闲证据。
func (a *managedActivity) release() {
	if a == nil || a.refs.Add(-1) != 0 {
		return
	}
	state := a.owner
	state.mu.Lock()
	defer state.mu.Unlock()
	state.active--
	if state.stopped && state.active == 0 {
		// 准入已永久撤销且所有在途责任退出，收尾进程此后可撤销原目录。
		close(state.idle)
	}
}

// stopAdmission 业务作用：由宿主停止或观察任务异常共同撤销原代。
// 参数说明: 无。
// 返回：无。多次调用只首次执行止流与观察通知。
func (s *managedRuntimeState) stopAdmission() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	// 先关业务入口再请求观测退出，只有真实无活动时发布空闲。
	s.stopped = true
	close(s.stop)
	if s.active == 0 {
		close(s.idle)
	}
}

// observe 业务作用：用一个周期轮次读取本代命令，并将观察异常收束到本代永久退役。
// 参数说明: 无。
// 返回：无。已进入的同步日志先完成，再交付实际退出和可能的失败。
func (s *managedRuntimeState) observe() {
	normal := false
	defer func() {
		if recovered := recover(); recovered != nil || !normal {
			s.observerErr = ErrManagedObserver
		}
		// 观察丢失后不能继续把本代当作已准备状态，先撤销入口再交付退出证据。
		s.stopAdmission()
		close(s.observerDone)
	}()
	ticker := time.NewTicker(windowSecs * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			normal = true
			return
		case <-ticker.C:
		}
		for _, command := range snapshotRegistry() {
			select {
			case <-s.stop:
				normal = true
				return
			default:
			}
			if command.managed == s {
				command.logCost()
			}
		}
	}
}

// retire 业务作用：在实际代次退出后按原身份注销目录，允许下一代安全取得全局入口。
// 参数说明: 无。
// 返回：无。等待独立于任何 Close 的观察预算。
func (s *managedRuntimeState) retire() {
	<-s.observerDone
	<-s.idle
	registryMu.Lock()
	defer registryMu.Unlock()
	if managedCommandOwner == s {
		// 全部正文、构造与观察完成后，先注销命令再允许其它代次安装。
		registry = nil
		clear(s.commands)
		clear(s.slots)
		s.routes.commands.Clear()
		s.fallback = nil
		isolation.Store(nil)
		managedCommandOwner = nil
	}
	close(s.done)
}

// managedFinished 业务作用：无等待读取生命周期的实际完成信号。
// 参数说明：
// - done：单一负责者发布的生命周期阶段退出通知。
// 返回：信号已关闭时为真。
func managedFinished(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// waitManagedCompletion 业务作用：在短期等待预算内只观察独立的实际退出。
// 参数说明：
// - ctx：观察取消与截止时间。
// - done：退出事实的唯一发布信号。
// - result：信号结束后读取确定的错误结论。
// 返回：完成结论或 ctx 错误；同时可见时使用已完成的结果。
func waitManagedCompletion(ctx context.Context, done <-chan struct{}, result func() error) error {
	select {
	case <-done:
		return result()
	case <-ctx.Done():
		if managedFinished(done) {
			return result()
		}
		return ctx.Err()
	}
}
