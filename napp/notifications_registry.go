package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"nasa/nalog"
	notify "nasa/nanotify-core"
)

var ErrNotificationRegistryInvalid = errors.New("napp: invalid notification provider registry or implementation")
var ErrNotificationRegistrySealed = errors.New("napp: notification provider registration is sealed")
var ErrNotificationProviderRegistered = errors.New("napp: notification provider is already registered")
var ErrNotificationDirectoryNotReady = errors.New("napp: notification provider directory is not ready")
var ErrNotificationProviderReference = errors.New("napp: notification provider reference is outside the frozen directory")
var ErrNotificationRegistryInterrupted = errors.New("napp: notification registration did not complete")

var notificationRegistryInputFault nalog.EventGate

// NotificationProviderRegistry 提供由原通知计划限制的登记窗口，不拥有业务实现关闭权。
type NotificationProviderRegistry struct {
	state *notificationRegistryState
}

type NotificationRegistrySnapshot struct {
	SnapshotVersion uint64
	Declared        int
	Registered      int
	References      int
	Sealed          bool
}

type notificationRegistryState struct {
	mu        sync.Mutex
	plan      *notificationPlanState
	custom    map[string]notify.Notifier
	directory *notificationDirectoryState
	faults    [5]nalog.EventGate
}

// NotificationProviderDirectory 保留封口时命名实现的共享引用，default只读取进程一次安装入口。
type NotificationProviderDirectory struct {
	state *notificationDirectoryState
}

type notificationDirectoryState struct {
	version            uint64
	references         []string
	custom             map[string]notify.Notifier
	dispatcher         notify.DispatcherConfig
	deliveryFaults     [10]nalog.EventGate
	deliveryRejections nalog.EventGate
}

// NewNotificationProviderRegistry 业务作用：从原私有通知计划建立有界登记窗口，阻止返回字段副本扩大渠道权限。
// 参数说明：
// - plan：已经整体校验的同代通知声明计划，零值拒绝；命名渠道可以尚无业务实现。
// 返回：独立未封口登记域，引用原冻结声明、不调用实现或创建队列，客户端生命周期仍归业务。
func NewNotificationProviderRegistry(plan *NotificationPlan) (*NotificationProviderRegistry, error) {
	// 原私有计划承载完整同代校验事实，零值或公开字段副本不能自行授予登记资格。
	if plan == nil || plan.state == nil {
		observeNotificationRegistry(nil, nil, "notification_registry_create", ErrNotificationRegistryInvalid)
		return nil, ErrNotificationRegistryInvalid
	}
	state := &notificationRegistryState{
		plan:   plan.state,
		custom: make(map[string]notify.Notifier, len(plan.state.fields.Providers)),
	}
	observeNotificationRegistry(state, nil, "notification_registry_created", nil)
	return &NotificationProviderRegistry{state: state}, nil
}

// RegisterCustom 业务作用：在封口前登记声明且启用的业务实现，不允许default、替换或运行期扩张渠道。
// 参数说明：
// - ctx：登记预算及任务身份，入口已取消不登记新实现，成功发布后不因随后取消撤销映射。
// - providerID：原计划中已声明且启用的精确ID，未被规则引用的合法渠道也可以登记。
// - provider：业务拥有、可并发调用的共享实现，空接口与类型化nil拒绝，不调用其方法。
// 返回：首次登记成功；非法、重复、封口或取消拒绝且保留原映射，状态先于日志生效，不取得关闭权。
func (r *NotificationProviderRegistry) RegisterCustom(ctx context.Context, providerID string, provider notify.Notifier) (err error) {
	var state *notificationRegistryState
	if r != nil {
		state = r.state
	}
	completed := false
	defer func() {
		observed := err
		if !completed && observed == nil {
			observed = ErrNotificationRegistryInterrupted
		}
		observeNotificationRegistry(state, ctx, "notification_provider_registered", observed)
	}()
	// default只能由进程一次安装入口发布，空实现或目录外名称不能取得本登记域的权限。
	if ctx == nil || state == nil || providerID == notify.DefaultProviderID || !notify.ValidProviderID(providerID) || nilResourceValue(provider) {
		return ErrNotificationRegistryInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	// 封口永久撤销登记资格；即使旧调用保留句柄，也不能改变在途投递或重试使用的实现。
	if state.directory != nil {
		return ErrNotificationRegistrySealed
	}
	declaredID := ""
	for _, declaration := range state.plan.fields.Providers {
		if declaration.ID == providerID && declaration.Enabled {
			declaredID = declaration.ID
			break
		}
	}
	if declaredID == "" {
		// 未声明或停用的渠道没有登记资格，不能因为尚未封口就扩大原配置许可。
		return ErrNotificationRegistryInvalid
	}
	if _, exists := state.custom[declaredID]; exists {
		// 已登记的业务引用必须稳定，禁止重复登记替换后续投递或重试使用的实现。
		return ErrNotificationProviderRegistered
	}
	state.custom[declaredID] = provider
	completed = true
	return nil
}

// Freeze 业务作用：一次封口命名实现图并发布只读目录，缺少实现不制造默认回退或启动失败。
// 参数说明：
// - ctx：本次封口预算及任务身份，取消不发布部分目录。
// 返回：已封口目录，重复封口拒绝；先撤登记权并发布完整映射，再锁外记录生效，不调用渠道。
func (r *NotificationProviderRegistry) Freeze(ctx context.Context) (directory *NotificationProviderDirectory, err error) {
	var state *notificationRegistryState
	if r != nil {
		state = r.state
	}
	defer func() {
		observed := err
		if directory == nil && observed == nil {
			observed = ErrNotificationRegistryInterrupted
		}
		observeNotificationRegistry(state, ctx, "notification_directory_frozen", observed)
	}()
	if ctx == nil || state == nil {
		return nil, ErrNotificationRegistryInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.directory != nil {
		return nil, ErrNotificationRegistrySealed
	}
	frozen := &notificationDirectoryState{
		version:    state.plan.fields.SnapshotVersion,
		references: append([]string(nil), state.plan.fields.References...),
		custom:     make(map[string]notify.Notifier, len(state.plan.fields.References)),
		dispatcher: state.plan.fields.Dispatcher,
	}
	for _, reference := range frozen.references {
		// 缺失命名实现保留为nil，不能绕过原规则改投其它实现；default在真正读取时观察外部安装槽。
		frozen.custom[reference] = state.custom[reference]
	}
	state.directory = frozen
	return &NotificationProviderDirectory{state: frozen}, nil
}

// Directory 业务作用：读取已经发布的同一冻结图，不因封口终态日志阻塞隐藏已生效的映射。
// 参数说明: 无。
// 返回：原冻结目录的独立值句柄；未封口或零登记域拒绝，不触发惰性封口、实现调用或网络I/O。
func (r *NotificationProviderRegistry) Directory() (*NotificationProviderDirectory, error) {
	if r == nil || r.state == nil {
		return nil, ErrNotificationRegistryInvalid
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.directory == nil {
		return nil, ErrNotificationDirectoryNotReady
	}
	return &NotificationProviderDirectory{state: state.directory}, nil
}

// Snapshot 业务作用：交付原登记域的有限阶段与规模事实，不输出渠道名或业务实现。
// 参数说明: 无。
// 返回：同锁完整快照，封口前后均可观察；零值拒绝，不取得任何生命周期权。
func (r *NotificationProviderRegistry) Snapshot() (NotificationRegistrySnapshot, error) {
	if r == nil || r.state == nil {
		return NotificationRegistrySnapshot{}, ErrNotificationRegistryInvalid
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return NotificationRegistrySnapshot{
		SnapshotVersion: state.plan.fields.SnapshotVersion,
		Declared:        len(state.plan.fields.Providers),
		Registered:      len(state.custom),
		References:      len(state.plan.fields.References),
		Sealed:          state.directory != nil,
	}, nil
}

// Resolve 业务作用：只解析原规则引用目录内的冻结目标，不因缺失实现回退或临时增加渠道。
// 参数说明：
// - providerID：原计划启用规则引用的精确ID。
// 返回：命名渠道的封口时共享实现，缺失为nil且无错误；default读取当前进程实现。目录外或零值拒绝，不调用实现，不接管其关闭。
func (d *NotificationProviderDirectory) Resolve(providerID string) (notify.Notifier, error) {
	if d == nil || d.state == nil {
		return nil, ErrNotificationRegistryInvalid
	}
	if !notify.ValidProviderID(providerID) {
		return nil, ErrNotificationProviderReference
	}
	provider, known := d.state.custom[providerID]
	if !known {
		// 声明目录不等于规则引用目录，未被原规则引用的渠道不能获得投递解析资格。
		return nil, ErrNotificationProviderReference
	}
	if providerID == notify.DefaultProviderID {
		return notify.Get(), nil
	}
	return provider, nil
}

// References 业务作用：向后续队列装配交付同代启用规则引用的固定有序目录，不暴露登记映射。
// 参数说明: 无。
// 返回：独立ASCII名称切片，修改副本不改变解析权限；零值拒绝。
func (d *NotificationProviderDirectory) References() ([]string, error) {
	if d == nil || d.state == nil {
		return nil, ErrNotificationRegistryInvalid
	}
	return append([]string(nil), d.state.references...), nil
}

// String 业务作用：格式化登记域时隐藏渠道目录与业务实现。
// 参数说明: 无。
// 返回：固定类型标识，不读取状态或调用实现。
func (r NotificationProviderRegistry) String() string {
	return "napp.NotificationProviderRegistry"
}

// GoString 业务作用：详细格式化仍保持登记域的业务引用私有。
// 参数说明: 无。
// 返回：与普通格式化相同的固定标识。
func (r NotificationProviderRegistry) GoString() string {
	return r.String()
}

// String 业务作用：格式化冻结目录时隐藏渠道与业务实现引用。
// 参数说明: 无。
// 返回：固定类型标识，不解析default或执行外部动作。
func (d NotificationProviderDirectory) String() string {
	return "napp.NotificationProviderDirectory"
}

// GoString 业务作用：详细格式化也保持冻结目标映射私有。
// 参数说明: 无。
// 返回：与普通格式化相同的固定标识。
func (d NotificationProviderDirectory) GoString() string {
	return d.String()
}

// observeNotificationRegistry 业务作用：观察有限登记和封口状态变化，不格式化业务实现、渠道ID或原始错误。
// 参数说明：
// - state：原登记域，nil使用固定输入来源门禁。
// - ctx：任务元数据，构造或非法输入时可为nil。
// - operation：组件内部固定操作名，不接受业务文本。
// - err：原错误引用，仅比较静态哨兵，不调用错误方法。
// 返回：真实生效和恢复INFO，声明阶段拒绝WARN，取消INFO，其它失败ERROR；不持登记控制锁输出。
func observeNotificationRegistry(state *notificationRegistryState, ctx context.Context, operation string, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if state == nil {
		if event := notificationRegistryInputFault.Failure(); event.Emit {
			applicationLogger.WarnContext(ctx, "Notification registry input declined", "operation", "notification_registry_invalid", "suppressed", event.Suppressed)
		}
		return
	}
	version := state.plan.fields.SnapshotVersion
	if err == nil {
		if event := notificationRegistryInputFault.Recovery(); event.Emit {
			applicationLogger.InfoContext(ctx, "Notification registry input recovered", "operation", "notification_registry_input_recovered", "suppressed", event.Suppressed)
		}
		for category := range state.faults {
			if event := state.faults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Notification registration recovered", "operation", "notification_registry_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Notification registration state published", "operation", operation, "version", version)
		return
	}
	category, level := 4, slog.LevelError
	switch err {
	case ErrNotificationRegistryInvalid:
		category, level = 0, slog.LevelWarn
	case ErrNotificationRegistrySealed:
		category, level = 1, slog.LevelWarn
	case ErrNotificationProviderRegistered:
		category, level = 2, slog.LevelWarn
	case context.Canceled:
		category, level = 3, slog.LevelInfo
	case context.DeadlineExceeded:
		category, level = 3, slog.LevelWarn
	}
	if event := state.faults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Notification registration declined", "operation", "notification_registry_rejected", "version", version, "category", category, "suppressed", event.Suppressed)
	}
}
