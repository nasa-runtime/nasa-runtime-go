package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"nasa/nalog"
)

const serviceHookComponent = "napp.service.hook"

var (
	ErrServiceHookClosed   = errors.New("napp: service hook registration closed")
	ErrServiceHookCapacity = errors.New("napp: service hook registration capacity exceeded")
	serviceHookFault       nalog.EventGate
)

// ServiceHook在Service首个准备阶段接收有限业务计划及显式资源，不取得尚未移交资源的关闭权。
// 使用后不可复制；回调必须等待自身派生操作，资源必须通过受管接口或后续工厂、阶段明确移交。
type ServiceHook struct {
	mu            sync.Mutex
	open          bool
	active        int
	users         sync.WaitGroup
	ctx           context.Context
	callback      func(context.Context, *ServiceHook) error
	pending       []Initializer
	plan          *initializerPlan
	application   *Application
	resourceScope *Scope
	resources     []*serviceResourceCleanup
	shutdownTasks *shutdownTaskGroup
	notifications *serviceNotifications
	grpc          *serviceGRPC
}

// withServiceHook 业务作用：把可选业务登记窗口固定在所有显式资源Prepare之前，保留统一图审计和失败回收顺序。
// 参数说明：
// - components：原输入图，复制后才添加依赖边。
// - callback：有限登记回调，nil不增加内部组件或依赖。
// 返回：新的组件集合及窗口；名称冲突或不足以预留窗口与初始化owner时拒绝，最终总边数仍由Application校验。
func withServiceHook(components []Component, callback func(context.Context, *ServiceHook) error) ([]Component, *ServiceHook, error) {
	if callback == nil {
		return components, nil, nil
	}
	if len(components) > 1021 {
		return nil, nil, ErrServicePlan
	}
	hook := &ServiceHook{callback: callback}
	owned := make([]Component, 0, len(components)+1)
	edges := len(components)
	for _, component := range components {
		if component.Name == serviceHookComponent || len(component.Dependencies) > 16384-edges {
			return nil, nil, ErrServicePlan
		}
		edges += len(component.Dependencies)
		component.Dependencies = append(append([]string(nil), component.Dependencies...), serviceHookComponent)
		owned = append(owned, component)
	}
	owned = append(owned, Component{
		Name:          serviceHookComponent,
		Prepare:       hook.prepare,
		StopAdmission: hook.stopTasks,
		Drain:         hook.drainTasks,
		Close:         hook.closeResources,
	})
	return owned, hook, nil
}

// RegisterInitializer 业务作用：在当前Service业务登记窗口暂存一个冻结声明，封口时统一校验完整依赖图。
// 参数说明：
// - spec：与静态项共用256总量及名称空间的初始化声明，依赖可指向随后登记的动态项。
// 返回：登记和INFO日志真实结束后成功；拒绝不执行工厂，输出异常不撤销已暂存声明。
func (h *ServiceHook) RegisterInitializer(spec Initializer) (err error) {
	admitted := false
	defer func() {
		if admitted {
			defer h.release()
		}
		observeServiceHook(err)
	}()
	if err := h.acquire(); err != nil {
		return err
	}
	admitted = true
	spec, err = freezeInitializerDeclaration(spec)
	if err != nil {
		return err
	}
	id, err := h.register(spec)
	if err == nil {
		applicationLogger.Info("service initializer registered", "operation", "service_hook_registered", "owner_id", h.application.id, "registration_id", id)
	}
	return err
}

// register 业务作用：与原应用停止及窗口封口同锁裁决声明、名称和容量，不允许晚到扩展初始化计划。
// 参数说明：
// - spec：已冻结并通过单项校验的声明。
// 返回：本窗口内登记编号；失权、重名或总量超限不改变暂存集合，不输出日志。
func (h *ServiceHook) register(spec Initializer) (int, error) {
	h.application.gate.mu.RLock()
	defer h.application.gate.mu.RUnlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 失去全局启动资格时立即拒绝新声明，保留旧窗口引用不能重新授予权威。
	if !h.open || h.application.gate.closed {
		return 0, ErrServiceHookClosed
	}
	if err := h.ctx.Err(); err != nil {
		return 0, err
	}
	if len(h.plan.entries)+len(h.pending) >= MaxInitializers {
		return 0, ErrServiceHookCapacity
	}
	for _, entry := range h.plan.entries {
		if entry.spec.Name == spec.Name {
			return 0, ErrInitializerPlan
		}
	}
	for _, existing := range h.pending {
		if existing.Name == spec.Name {
			return 0, ErrInitializerPlan
		}
	}
	h.pending = append(h.pending, spec)
	return len(h.pending), nil
}

// prepare 业务作用：在原启动预算内运行唯一业务登记回调，服务目录和初始化图封口校验后才允许资源准备。
// 参数说明：
// - ctx：与资源、工厂、三轮屏障共享的原启动context。
// - scope：有限业务资源登记使用的内部作用域，不向业务暴露可变目录。
// 返回：业务或完整图错误会阻止全部显式资源及初始化；实际回调、派生操作及登记日志必须真实退出。
func (h *ServiceHook) prepare(ctx context.Context, scope *Scope) error {
	h.mu.Lock()
	h.ctx = ctx
	h.resourceScope = scope
	h.open = true
	h.mu.Unlock()
	defer func() {
		h.seal()
		scope.freeze()
		if h.grpc != nil {
			// 失败路径也在所有登记栈归还后释放未移交的服务目录，晚到调用只能观察窗口已关闭。
			h.grpc.registry = nil
		}
		h.mu.Lock()
		h.pending = nil
		h.callback = nil
		h.mu.Unlock()
	}()
	err := h.callback(ctx, h)
	h.seal()
	scope.freeze()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if h.grpc != nil {
		if err := h.grpc.sealServices(); err != nil {
			return err
		}
	}
	specs := make([]Initializer, 0, len(h.plan.entries)+len(h.pending))
	for _, entry := range h.plan.entries {
		specs = append(specs, entry.spec)
	}
	specs = append(specs, h.pending...)
	plan, err := freezeInitializers(specs)
	if err != nil {
		observeServiceHook(err)
		return err
	}
	h.shutdownTasks.freezeRegistration()
	h.application.gate.mu.RLock()
	// 完整图校验不能代替发布时的停止复验；先发布冻结计划，随后才允许日志和下一个组件准备。
	if h.application.gate.closed || ctx.Err() != nil {
		h.application.gate.mu.RUnlock()
		return ErrServiceHookClosed
	}
	h.plan.entries = plan.entries
	h.application.gate.mu.RUnlock()
	applicationLogger.Info("service initializer registration sealed", "operation", "service_hook_sealed", "owner_id", h.application.id, "initializers", len(plan.entries))
	return ctx.Err()
}

// seal 业务作用：永久收回当前登记权限，再等已经受理的调用及其日志真实退出。
// 参数说明: 无。
// 返回：全部登记栈结束，重复封口不重新开放权限，不在锁内等待或输出。
func (h *ServiceHook) seal() {
	h.mu.Lock()
	h.open = false
	h.mu.Unlock()
	h.users.Wait()
}

// acquire 业务作用：把有限的业务登记调用及其日志计入当前窗口，封口不能遗漏已受理责任。
// 参数说明: 无。
// 返回：成功后调用者必须在全部输出退出后release；缺失、关闭或并发受理达到256时拒绝。
func (h *ServiceHook) acquire() error {
	if h == nil || h.application == nil {
		return ErrServiceHookClosed
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.open || h.active >= MaxInitializers {
		return ErrServiceHookClosed
	}
	// 与封口共用同一锁登记实际责任，禁止Wait与尚未计数的Add交错。
	h.active++
	h.users.Add(1)
	return nil
}

// release 业务作用：真实登记、恢复和结果日志全部退出后归还窗口调用责任。
// 参数说明: 无。
// 返回：释放一个受理名额，不重新开放已封口窗口。
func (h *ServiceHook) release() {
	h.mu.Lock()
	h.active--
	h.mu.Unlock()
	h.users.Done()
}

// stopTasks 业务作用：窗口或更早资源失败时也撤销已经登记但尚未启动的原任务集合。
// 参数说明: 无。
// 返回：无I/O地取消原监督器，不重新创建任务组或覆盖已保存工厂失败。
func (h *ServiceHook) stopTasks() {
	h.plan.stopInitializerTasks()
}

// drainTasks 业务作用：等待业务窗口登记的任务及原集合终态日志，防止早期失败先释放其捕获的资源。
// 参数说明：
// - ctx：首次停止固定的原共享停机预算。
// 返回：真实任务集合完成后nil，观察超时仍由原监督器和应用保留责任。
func (h *ServiceHook) drainTasks(ctx context.Context) error {
	return h.plan.drainInitializerTasks(ctx)
}

// observeServiceHook 业务作用：有限报告登记拒绝与恢复，不暴露动态名称、依赖列表或业务错误正文。
// 参数说明：
// - err：固定校验或阶段裁决结果。
// 返回：失权或期限WARN、取消INFO、非法声明ERROR，后续健康登记报告抑制数量。
func observeServiceHook(err error) {
	if err == nil {
		if decision := serviceHookFault.Recovery(); decision.Emit {
			applicationLogger.Info("service initializer registration recovered", "operation", "service_hook_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := serviceHookFault.Failure(); decision.Emit {
		reason := "invalid"
		logger := applicationLogger.Error
		if err == ErrServiceHookCapacity {
			reason, logger = "capacity", applicationLogger.Warn
		} else if err == ErrServiceHookClosed || err == context.DeadlineExceeded {
			reason, logger = "registration_closed", applicationLogger.Warn
		} else if err == context.Canceled {
			reason, logger = "canceled", applicationLogger.Info
		}
		logger("service initializer registration declined", "operation", "service_hook_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// String 业务作用：避免格式化登记窗口时展开启动context、业务闭包或内部资源计划。
// 参数说明: 无。
// 返回：固定安全摘要。
func (h *ServiceHook) String() string {
	return "napp.ServiceHook"
}

// GoString 业务作用：避免详细格式化暴露窗口捕获的业务材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (h *ServiceHook) GoString() string {
	return h.String()
}

// LogValue 业务作用：使结构化日志只读取窗口的安全摘要，不遍历context或计划。
// 参数说明: 无。
// 返回：固定字符串日志值。
func (h *ServiceHook) LogValue() slog.Value {
	return slog.StringValue(h.String())
}
