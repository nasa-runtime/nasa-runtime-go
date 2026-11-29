package napp

import (
	"context"
	"sync/atomic"

	"nasa/nalog"
	metrics "nasa/nametrics-core"
	notify "nasa/nanotify-core"
)

const serviceNotificationsComponent = "napp.notifications"
const serviceNotificationsPrepareComponent = "napp.notifications.prepare"
const serviceNotificationsTask = "napp.notifications.dispatcher"
const NotificationRoutesResource = "notification_routes"
const NotificationMetricsResource = "notification_metrics"

// NotificationRoutes 只交付原固定引用的非阻塞生产路由，不包含登记、领取、停止或关闭权限。
type NotificationRoutes interface {
	Route(providerID string) (notify.AlertRoute, bool, error)
}

type serviceNotifications struct {
	plan       NotificationPlan
	runtime    atomic.Pointer[NotificationRuntime]
	gate       atomic.Pointer[Gate]
	drainFault nalog.EventGate
}

type serviceNotificationRoutes struct {
	runtime NotificationRuntime
	gate    *Gate
}

type serviceNotificationMetrics struct {
	metrics.Reader
	gate *Gate
}

// withServiceNotifications 业务作用：把启动期生产、业务登记后的封口与就绪后的后台消费固定到原Service依赖图。
// 参数说明：
// - components：已经装配业务登记及收尾责任的原组件，复制后才增加直接依赖。
// - tasks：原静态任务，启用队列时与通知后台任务共享256项总量。
// - hook：原可选业务登记窗口，nil仍准备冻结的可选通知图。
// - plan：原私有同代通知计划，nil不增加组件、任务或资源。
// 返回：冻结的完整图及私有通知owner；非法计划、保留名称或容量拒绝，不执行回调或分配运行队列。
func withServiceNotifications(components []Component, tasks []ManagedTask, hook *ServiceHook, plan *NotificationPlan) ([]Component, []ManagedTask, *serviceNotifications, error) {
	if plan == nil {
		return components, tasks, nil, nil
	}
	if plan.state == nil || len(components) > 1020 {
		return nil, nil, nil, ErrNotificationConfigInvalid
	}
	owner := &serviceNotifications{plan: *plan}
	owned := make([]Component, 0, len(components)+2)
	edges := 0
	for _, component := range components {
		if component.Name == serviceNotificationsComponent || component.Name == serviceNotificationsPrepareComponent || len(component.Dependencies) > 16384-edges {
			return nil, nil, nil, ErrServicePlan
		}
		edges += len(component.Dependencies)
		component.Dependencies = append([]string(nil), component.Dependencies...)
		required := []string{
			serviceNotificationsComponent,
			serviceNotificationsPrepareComponent,
		}
		if component.Name == serviceHookComponent {
			// 生产owner必须先于UserHook取得回收责任，登记回调失败时也要清除原队列。
			required = required[:1]
		}
		for _, dependency := range required {
			exists := false
			for _, declared := range component.Dependencies {
				exists = exists || declared == dependency
			}
			if !exists {
				if edges == 16384 {
					return nil, nil, nil, ErrServicePlan
				}
				component.Dependencies = append(component.Dependencies, dependency)
				edges++
			}
		}
		owned = append(owned, component)
	}
	sealDependencies := []string{serviceNotificationsComponent}
	if hook != nil {
		hook.notifications = owner
		sealDependencies = append(sealDependencies, serviceHookComponent)
	}
	if len(sealDependencies) > 16384-edges {
		return nil, nil, nil, ErrServicePlan
	}
	owned = append(owned, Component{
		Name:          serviceNotificationsComponent,
		Prepare:       owner.prepareProducer,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}, Component{
		Name:         serviceNotificationsPrepareComponent,
		Dependencies: sealDependencies,
		Prepare:      owner.prepareDirectory,
	})
	frozenTasks := append([]ManagedTask(nil), tasks...)
	if len(plan.state.fields.References) != 0 {
		if len(tasks) >= MaxManagedTasks {
			return nil, nil, nil, ErrTaskPlan
		}
		for _, task := range tasks {
			if task.Name == serviceNotificationsTask {
				return nil, nil, nil, ErrTaskPlan
			}
		}
		frozenTasks = append(frozenTasks, ManagedTask{
			Name: serviceNotificationsTask,
			Role: BackgroundTask,
			Run:  owner.run,
		})
	}
	return owned, frozenTasks, owner, nil
}

// prepareProducer 业务作用：先把同代队列回收权绑定原应用，再向后续直接依赖提供窄路由及指标资源。
// 参数说明：
// - ctx：全应用启动预算，资源发布失败仍由本组件回收。
// - scope：原内部组件的真实准备作用域，不能用同名新应用重绑。
// 返回：准备资源后成功；部分发布或日志异常保留已接管运行时，不调用业务渠道。
func (o *serviceNotifications) prepareProducer(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	if !o.gate.CompareAndSwap(nil, scope.gate) {
		// 原组件描述只能属于一个Gate，后来的失败清理不能夺取仍运行的旧应用。
		return ErrResourceRegistrationClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime, err := NewNotificationRuntime(&o.plan)
	if err != nil {
		return err
	}
	// 先保留唯一回收句柄再发布任何资源，后续目录日志失败不能遗失队列责任。
	o.runtime.Store(runtime)
	if err := Provide[NotificationRoutes](scope, NotificationRoutesResource, serviceNotificationRoutes{
		runtime: *runtime,
		gate:    scope.gate,
	}); err != nil {
		return err
	}
	reader, enabled, err := runtime.MetricsSource(notify.DefaultQueueMetricsConfig())
	if err != nil || !enabled {
		return err
	}
	return Provide[metrics.Reader](scope, NotificationMetricsResource, serviceNotificationMetrics{
		Reader: reader,
		gate:   scope.gate,
	})
}

// lookupServiceNotificationMetricSource 业务作用：将真实 Service 通知队列纳入当前应用指标出口，并复用原受管借用责任。
// 参数说明：
// - scope：出口组件在本应用准备期的原作用域，Service 依赖图必须先准备原通知所有者。
// 返回：原通知只读资源句柄。应用未装配队列时返回空句柄，伪造或混代资源拒绝准备。
func lookupServiceNotificationMetricSource(scope *Scope) (Handle[metrics.Reader], error) {
	if !scope.dependencies[serviceNotificationsComponent] {
		return Handle[metrics.Reader]{}, nil
	}
	key := resourceKey{
		owner: serviceNotificationsComponent,
		name:  NotificationMetricsResource,
	}
	// 原 Service 已完成通知准备，空队列目录是允许的配置，不作为资源故障。
	scope.directory.mu.Lock()
	_, exists := scope.directory.entries[key]
	scope.directory.mu.Unlock()
	if !exists {
		return Handle[metrics.Reader]{}, nil
	}
	handle, err := LookupNotificationMetrics(scope)
	if err != nil {
		return Handle[metrics.Reader]{}, err
	}
	// 目录名和接口可由业务声明，必须核对原 Service 发出的本代私有读者。
	source, ok := handle.value.(serviceNotificationMetrics)
	if !ok || source.gate != scope.gate {
		return Handle[metrics.Reader]{}, ErrResourceInvalid
	}
	return handle, nil
}

// prepareDirectory 业务作用：在原UserHook实际退出后封口命名实现，显式资源尚未开始准备时固定投递图。
// 参数说明：
// - ctx：原启动总预算。
// - scope：本代内部封口组件的准备作用域。
// 返回：完整通知准备成功；无实现允许继续，任何失败保持共享门禁未开放。
func (o *serviceNotifications) prepareDirectory(ctx context.Context, scope *Scope) error {
	if !validResourceScope(scope) || o.gate.Load() != scope.gate {
		return ErrResourceInvalid
	}
	runtime := o.runtime.Load()
	if runtime == nil {
		return ErrNotificationRuntimeInvalid
	}
	return runtime.Prepare(ctx)
}

// run 业务作用：由原TaskSupervisor在共享就绪屏障后领取一次消费权，并持续持有真实通知任务责任。
// 参数说明：
// - ctx：原后台任务的生命周期，取消发起通知排干，正文仍等待全部渠道和日志真实退出。
// 返回：原执行域实际结果；通知为BackgroundTask，失败不提升为数据库readiness失败。
func (o *serviceNotifications) run(ctx context.Context) error {
	dispatcher, err := o.startDispatcher(ctx, ctx)
	if err != nil || dispatcher == nil {
		return err
	}
	<-dispatcher.state.done
	return dispatcher.state.notificationOwnerResult()
}

// startDispatcher 业务作用：将原通知的唯一消费权交给就绪应用，拒绝领取过程已经失去的原准入。
// 参数说明：
// - prepare：本次受理和登记交接预算，可短于任务生命周期。
// - execution：受管投递任务使用的原宿主生命周期。
// 返回：实际已启动的执行域，无引用时返回空；停止、取消或登记失败不启动投递。
func (o *serviceNotifications) startDispatcher(prepare, execution context.Context) (*NotificationDispatcher, error) {
	gate, runtime := o.gate.Load(), o.runtime.Load()
	if gate == nil || runtime == nil {
		return nil, ErrNotificationRuntimeInvalid
	}
	if len(o.plan.state.fields.References) == 0 {
		return nil, prepare.Err()
	}
	// 只有原应用开闸才开始交接，交接日志退出后的启动还须在同一门禁内复验。
	if err := gate.Admit(func() error {
		return nil
	}); err != nil {
		return nil, err
	}
	dispatcher, enabled, err := runtime.TakeDispatcher(prepare)
	if err != nil || !enabled {
		return nil, err
	}
	if err := prepare.Err(); err != nil {
		return nil, err
	}
	if err := dispatcher.start(execution, gate); err != nil {
		return nil, err
	}
	return dispatcher, nil
}

// stop 业务作用：原应用失去资格后撤销通知生产和登记，不让跨代描述清理停止另一个仍开放的原Gate。
// 参数说明: 无。
// 返回：无I/O，不等待后台正文、业务客户端或日志。
func (o *serviceNotifications) stop() {
	if !o.stopping() {
		return
	}
	if runtime := o.runtime.Load(); runtime != nil {
		runtime.StopAdmission()
	}
}

// stopping 业务作用：只认可构造时绑定的原Gate已经永久停止，不通过名称取得停止权威。
// 参数说明: 无。
// 返回：未绑定或原应用仍开放时false，已保护时true。
func (o *serviceNotifications) stopping() bool {
	gate := o.gate.Load()
	if gate == nil {
		return false
	}
	gate.mu.RLock()
	stopping := gate.closed
	gate.mu.RUnlock()
	return stopping
}

// drain 业务作用：在任何业务资源物理关闭前等待通知渠道、defer、生命周期调用和日志实际退出。
// 参数说明：
// - ctx：首次应用停止固定的共享停机预算，不为重试创建新预算。
// 返回：真实全部完成才允许依赖进入Close，观察超时保留原运行时；未就绪的队列只清除不发送。
func (o *serviceNotifications) drain(ctx context.Context) error {
	if !o.stopping() {
		return ErrResourceRegistrationClosed
	}
	if runtime := o.runtime.Load(); runtime != nil {
		err := runtime.Close(ctx)
		if err == ErrNotificationRuntimeInterrupted || err == ErrNotificationDispatcherInterrupted {
			state, stateErr := runtime.Snapshot()
			if stateErr == nil && state.Closed {
				// 已记录的通知失败不否定真实退出；全部调用结束后才允许业务拥有的客户端关闭。
				if event := o.drainFault.Failure(); event.Emit {
					applicationLogger.Error("Notification service drained after a recorded failure", "operation", "notification_service_drained_with_failure", "version", state.SnapshotVersion, "suppressed", event.Suppressed)
				}
				return nil
			}
		}
		return err
	}
	return nil
}

// Route 业务作用：仅按原目录提供队列生产能力，资源消费者不能取得登记或关闭权限。
// 参数说明：
// - providerID：同代计划中的固定引用。
// 返回：原可选路由及存在事实，不执行渠道或日志I/O。
func (r serviceNotificationRoutes) Route(providerID string) (notify.AlertRoute, bool, error) {
	return r.runtime.Route(providerID)
}

// LookupNotificationRoutes 业务作用：为 Service 或有限 Batch 中拥有原通知直接依赖的调用取得窄路由资源。
// 参数说明：
// - scope：原组件或初始化阶段作用域，不能使用名称绕过直接依赖及同代校验。
// 返回：受原资源借用退役控制的Handle；未配置通知或无直接权限时明确拒绝。
func LookupNotificationRoutes(scope *Scope) (Handle[NotificationRoutes], error) {
	return Lookup[NotificationRoutes](scope, serviceNotificationsComponent, NotificationRoutesResource)
}

// LookupNotificationMetrics 业务作用：取得本应用唯一通知队列的中立指标读者，保持原应用资源借用责任。
// 参数说明：
// - scope：具有原内部通知owner直接依赖的准备作用域。
// 返回：精确Reader句柄；未配置或无启用引用时没有通知指标资源，不伪造零队列。
func LookupNotificationMetrics(scope *Scope) (Handle[metrics.Reader], error) {
	return Lookup[metrics.Reader](scope, serviceNotificationsComponent, NotificationMetricsResource)
}

// NotificationState 业务作用：观察原Service通知生命周期，不改变共享准入、登记或消费权。
// 参数说明: 无。
// 返回：未配置为false，已配置但未进入准备为原版本空状态，准备后返回原运行时真实快照。
func (r *ServiceRunner) NotificationState() (NotificationRuntimeSnapshot, bool, error) {
	if r == nil || r.notifications == nil {
		return NotificationRuntimeSnapshot{}, false, nil
	}
	owner := r.notifications
	if runtime := owner.runtime.Load(); runtime != nil {
		state, err := runtime.Snapshot()
		return state, true, err
	}
	return NotificationRuntimeSnapshot{SnapshotVersion: owner.plan.state.fields.SnapshotVersion}, true, nil
}
