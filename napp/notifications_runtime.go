package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"nasa/nalog"
	notify "nasa/nanotify-core"
)

const MaxNotificationLifecycleOperations = 1024

var ErrNotificationRuntimeInvalid = errors.New("napp: invalid notification runtime")
var ErrNotificationRuntimePhase = errors.New("napp: notification runtime phase is not available")
var ErrNotificationRuntimeStopped = errors.New("napp: notification runtime is stopping")
var ErrNotificationRuntimeBusy = errors.New("napp: notification lifecycle operation limit reached")
var ErrNotificationRuntimeInterrupted = errors.New("napp: notification lifecycle operation did not complete")

// NotificationRuntime 把启动期生产、命名登记、目录封口与唯一消费权交付绑定到同一通知执行域。
type NotificationRuntime struct {
	state *notificationRuntimeState
}

type NotificationRuntimeSnapshot struct {
	SnapshotVersion    uint64
	RegistrationClosed bool
	Preparing          bool
	Prepared           bool
	Taken              bool
	Stopping           bool
	Failed             bool
	Operations         int
	Closed             bool
	Registry           NotificationRegistrySnapshot
	Dispatcher         NotificationDispatcherSnapshot
}

type notificationRuntimeState struct {
	mu            sync.Mutex
	registry      NotificationProviderRegistry
	dispatcher    NotificationDispatcher
	binding       *notificationDirectoryState
	changed       chan struct{}
	sealed        bool
	preparing     bool
	prepared      bool
	taken         bool
	stopping      bool
	failed        bool
	operations    int
	registrations int
	faults        [7]nalog.EventGate
}

// NewNotificationRuntime 业务作用：在登记窗口前建立同代有界生产能力，启动期消息只入队，不提前执行渠道。
// 参数说明：
// - plan：已经完整校验的原通知计划，公开字段副本不能扩张权限。
// 返回：独立且尚未启动任务的运行时；无引用不建队列，不创建客户端或取得业务实现关闭权。
func NewNotificationRuntime(plan *NotificationPlan) (*NotificationRuntime, error) {
	if plan == nil || plan.state == nil {
		observeNotificationRuntime(nil, nil, "notification_runtime_created", ErrNotificationRuntimeInvalid)
		return nil, ErrNotificationRuntimeInvalid
	}
	frozen := plan.state
	registry, err := NewNotificationProviderRegistry(&NotificationPlan{state: frozen})
	if err != nil {
		return nil, err
	}
	// 配置及目录身份从构造起保持不变；命名实现只在封口后、消费权交付前发布。
	binding := &notificationDirectoryState{
		version:    frozen.fields.SnapshotVersion,
		references: append([]string(nil), frozen.fields.References...),
		dispatcher: frozen.fields.Dispatcher,
	}
	dispatcher, err := NewNotificationDispatcher(&NotificationProviderDirectory{state: binding})
	if err != nil {
		return nil, err
	}
	state := &notificationRuntimeState{
		registry:   *registry,
		dispatcher: *dispatcher,
		binding:    binding,
		changed:    make(chan struct{}),
	}
	observeNotificationRuntime(state, nil, "notification_runtime_created", nil)
	return &NotificationRuntime{state: state}, nil
}

// RegisterCustom 业务作用：在本运行时登记窗口提供原配置允许的业务实现，并保留登记及日志的实际责任。
// 参数说明：
// - ctx：本次登记预算与任务元数据。
// - providerID：原计划声明且启用的命名渠道，不能登记default或替换既有实现。
// - provider：业务拥有的并发安全实现，不在登记阶段调用。
// 返回：原登记结果；封口、停止或生命周期调用达到上限拒绝，不取得客户端关闭权。
func (r *NotificationRuntime) RegisterCustom(ctx context.Context, providerID string, provider notify.Notifier) error {
	if r == nil || r.state == nil || ctx == nil {
		observeNotificationRuntime(nil, ctx, "notification_runtime_register", ErrNotificationRuntimeInvalid)
		return ErrNotificationRuntimeInvalid
	}
	state := r.state
	state.mu.Lock()
	var err error
	switch {
	case state.stopping:
		err = ErrNotificationRuntimeStopped
	case state.sealed:
		err = ErrNotificationRuntimePhase
	case state.operations >= MaxNotificationLifecycleOperations:
		err = ErrNotificationRuntimeBusy
	default:
		state.operations++
		state.registrations++
	}
	state.mu.Unlock()
	if err != nil {
		observeNotificationRuntime(state, ctx, "notification_runtime_register", err)
		return err
	}
	defer state.finishNotificationOperation(true)
	return state.registry.RegisterCustom(ctx, providerID, provider)
}

// Prepare 业务作用：永久结束登记窗口，等待已受理登记及其日志退出，再冻结同队列使用的完整命名图。
// 参数说明：
// - ctx：本次封口预算及任务元数据，取消后的半完成运行时不能重新取得消费权。
// 返回：完整准备成功；任何封口失败或异常先停止生产，实际调用责任仍持续到原栈退出。
func (r *NotificationRuntime) Prepare(ctx context.Context) (err error) {
	if r == nil || r.state == nil || ctx == nil {
		observeNotificationRuntime(nil, ctx, "notification_runtime_prepared", ErrNotificationRuntimeInvalid)
		return ErrNotificationRuntimeInvalid
	}
	state := r.state
	if err = ctx.Err(); err != nil {
		observeNotificationRuntime(state, ctx, "notification_runtime_prepared", err)
		return err
	}
	state.mu.Lock()
	switch {
	case state.stopping:
		err = ErrNotificationRuntimeStopped
	case state.sealed:
		err = ErrNotificationRuntimePhase
	case state.operations >= MaxNotificationLifecycleOperations:
		err = ErrNotificationRuntimeBusy
	default:
		// 先撤销后续登记资格，已有登记必须真正退出后才能裁决完整渠道图。
		state.sealed = true
		state.preparing = true
		state.operations++
	}
	state.mu.Unlock()
	if err != nil {
		observeNotificationRuntime(state, ctx, "notification_runtime_prepared", err)
		return err
	}
	normal, returned := false, false
	defer func() {
		if !normal {
			// 封口或生效观察没有完成时禁止交付消费者，避免准备失败后发送启动期消息。
			state.stopNotificationRuntime(true)
		}
		state.mu.Lock()
		state.preparing = false
		state.mu.Unlock()
		state.finishNotificationOperation(false)
	}()
	defer func() {
		observed := err
		if !returned && observed == nil {
			observed = ErrNotificationRuntimeInterrupted
		}
		if !returned || err != nil {
			// 失败先关闭生产入口，再观察失败；堵塞的诊断不能继续接收启动期消息。
			state.stopNotificationRuntime(true)
		}
		observeNotificationRuntime(state, ctx, "notification_runtime_prepared", observed)
		normal = returned && err == nil
	}()
	if err = state.waitNotificationOperations(ctx, true); err != nil {
		return err
	}
	var directory *NotificationProviderDirectory
	directory, err = state.registry.Freeze(ctx)
	if err != nil {
		return err
	}
	state.mu.Lock()
	if state.stopping {
		err = ErrNotificationRuntimeStopped
	} else {
		// 尚无消费者可访问custom；发布发生在唯一领取许可之前，关闭清理只读取不变身份。
		state.binding.custom = directory.state.custom
		state.prepared = true
	}
	state.mu.Unlock()
	returned = true
	return err
}

// TakeDispatcher 业务作用：在完整Prepare实际退出后一次交付原队列消费权，交付本身不创建任务或执行网络。
// 参数说明：
// - ctx：领取预算与任务身份；宿主仍须在自身就绪屏障后启动返回的执行域。
// 返回：启用时返回独立句柄和true，无引用返回nil和false；未准备、重复、停止或取消拒绝。
func (r *NotificationRuntime) TakeDispatcher(ctx context.Context) (dispatcher *NotificationDispatcher, enabled bool, err error) {
	if r == nil || r.state == nil || ctx == nil {
		observeNotificationRuntime(nil, ctx, "notification_runtime_taken", ErrNotificationRuntimeInvalid)
		return nil, false, ErrNotificationRuntimeInvalid
	}
	state := r.state
	if err = ctx.Err(); err != nil {
		observeNotificationRuntime(state, ctx, "notification_runtime_taken", err)
		return nil, false, err
	}
	state.mu.Lock()
	switch {
	case state.stopping:
		err = ErrNotificationRuntimeStopped
	case !state.prepared || state.preparing || state.taken:
		err = ErrNotificationRuntimePhase
	default:
		// 一次领取先于日志生效，旧句柄不能通过重复Ready建立第二个接收者。
		state.taken = true
		state.operations++
		enabled = state.dispatcher.state.enabled
		if enabled {
			dispatcher = &NotificationDispatcher{state: state.dispatcher.state}
		}
	}
	state.mu.Unlock()
	if err != nil {
		observeNotificationRuntime(state, ctx, "notification_runtime_taken", err)
		return nil, false, err
	}
	normal := false
	defer func() {
		if !normal {
			state.stopNotificationRuntime(true)
		}
		state.finishNotificationOperation(false)
	}()
	observeNotificationRuntime(state, ctx, "notification_runtime_taken", nil)
	normal = true
	return dispatcher, enabled, nil
}

// Producer 业务作用：在命名实现封口前后借出同一有界生产端，不交出接收或客户端关闭权。
// 参数说明: 无。
// 返回：原生产句柄及启用事实，零运行时拒绝，不触发任何投递。
func (r *NotificationRuntime) Producer() (notify.NotificationProducer, bool, error) {
	if r == nil || r.state == nil {
		return notify.NotificationProducer{}, false, ErrNotificationRuntimeInvalid
	}
	return r.state.dispatcher.Producer()
}

// Route 业务作用：在登记窗口开始前装配固定引用路由，default保留未安装时忽略的门禁。
// 参数说明：
// - providerID：原计划的精确渠道引用，不在运行期增建路由。
// 返回：同一队列路由及存在事实，零运行时拒绝，无日志或通知I/O。
func (r *NotificationRuntime) Route(providerID string) (notify.AlertRoute, bool, error) {
	if r == nil || r.state == nil {
		return notify.AlertRoute{}, false, ErrNotificationRuntimeInvalid
	}
	return r.state.dispatcher.Route(providerID)
}

// MetricsSource 业务作用：在启动期就把原队列的完整中立指标交给宿主，不建立第二个统计域。
// 参数说明：
// - config：完整指标目录及标签预算，无引用时仍验证预算。
// 返回：原队列Reader及启用事实，零运行时拒绝，不启动后台采集或取得出口关闭权。
func (r *NotificationRuntime) MetricsSource(config notify.QueueMetricsConfig) (*notify.QueueMetricsSource, bool, error) {
	if r == nil || r.state == nil {
		return nil, false, ErrNotificationRuntimeInvalid
	}
	return r.state.dispatcher.MetricsSource(config)
}

// StopAdmission 业务作用：无I/O同时撤销登记及全部旧路由生产资格，请求原执行域开始排干。
// 参数说明: 无。
// 返回：幂等，不等待在途登记、渠道或日志，不表示业务客户端已经可以关闭。
func (r *NotificationRuntime) StopAdmission() {
	if r != nil && r.state != nil {
		r.state.stopNotificationRuntime(false)
	}
}

// Close 业务作用：停止生产并等待原投递域及所有已受理生命周期调用真正结束，未启动时只清除消息。
// 参数说明：
// - ctx：本次观察预算，更早绝对期限沿原dispatcher缩短排干上界，不强制结束业务代码。
// 返回：真实全部退出才成功，异常生命周期返回固定错误；超时或取消保留实际责任，不拥有客户端Close权。
func (r *NotificationRuntime) Close(ctx context.Context) error {
	if r == nil || r.state == nil || ctx == nil {
		observeNotificationRuntime(nil, ctx, "notification_runtime_close", ErrNotificationRuntimeInvalid)
		return ErrNotificationRuntimeInvalid
	}
	state := r.state
	state.stopNotificationRuntime(false)
	if err := state.dispatcher.Close(ctx); err != nil {
		return err
	}
	if err := state.waitNotificationOperations(ctx, false); err != nil {
		observeNotificationRuntime(state, ctx, "notification_runtime_close", err)
		return err
	}
	state.mu.Lock()
	failed := state.failed
	state.mu.Unlock()
	if failed {
		return ErrNotificationRuntimeInterrupted
	}
	return nil
}

// Snapshot 业务作用：观察启动窗口、实际调用责任与原执行域，避免把封口或等待结束当作客户端释放凭据。
// 参数说明: 无。
// 返回：固定规模的独立事实；Closed要求原dispatcher与全部登记、封口、领取日志均实际退出。
func (r *NotificationRuntime) Snapshot() (NotificationRuntimeSnapshot, error) {
	if r == nil || r.state == nil {
		return NotificationRuntimeSnapshot{}, ErrNotificationRuntimeInvalid
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	registry, _ := state.registry.Snapshot()
	dispatcher, _ := state.dispatcher.Snapshot()
	return NotificationRuntimeSnapshot{
		SnapshotVersion:    state.binding.version,
		RegistrationClosed: state.sealed,
		Preparing:          state.preparing,
		Prepared:           state.prepared,
		Taken:              state.taken,
		Stopping:           state.stopping,
		Failed:             state.failed,
		Operations:         state.operations,
		Closed:             dispatcher.Done && state.operations == 0,
		Registry:           registry,
		Dispatcher:         dispatcher,
	}, nil
}

// String 业务作用：避免格式化展开命名实现、队列消息或登记图。
// 参数说明: 无。
// 返回：固定类型名称。
func (r NotificationRuntime) String() string {
	return "napp.NotificationRuntime"
}

// GoString 业务作用：在详细格式化中保持通知材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (r NotificationRuntime) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止结构化日志递归展开业务通知实现或消息。
// 参数说明: 无。
// 返回：固定类型文本。
func (r NotificationRuntime) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
