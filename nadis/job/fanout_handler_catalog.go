package job

import (
	"errors"
	"log/slog"
	"sort"
)

var ErrFanoutHandlerCatalog = errors.New("nadis/job: fanout handler catalog rejected")

type FanoutHandlerCatalog struct {
	state *fanoutHandlerCatalogState
}

type FanoutHandlerCatalogDescription struct {
	Qualifier  string
	Namespace  string
	ExecutorID string
	Bindings   []HandlerBindingDescription
}

type fanoutHandlerCatalogState struct {
	profile  *runtimeProfileState
	registry *executorRegistryState
	ordered  []handlerBindingState
	byWorker map[string]int
	accept   fanoutAcceptControl
	start    fanoutStartControl
	renew    fanoutRenewControl
	finish   fanoutFinishControl
	capacity fanoutCapacityDeferControl
}

// NewFanoutHandlerCatalog 业务作用：整批冻结Fanout能力与本地函数引用，使通知定位和接收请求始终沿原Worker声明路由。
// 参数说明：
// - bindings：1至MaxExecutorDeclarations项本profile原FANOUT_ONLY声明及非nil Handler，任务和Worker分别唯一；构造期间不得并发改写。
// 返回：不可变绑定表及同计划登记owner；来源、完整配置、身份、角色、回调或唯一性不成立整体拒绝，无Redis调用。不执行Handler、登记能力、建立执行上下文或取得业务permit，闭包捕获的业务状态仍由宿主管理。
func (p *RuntimeProfile) NewFanoutHandlerCatalog(bindings []HandlerBinding) (*FanoutHandlerCatalog, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if len(bindings) == 0 || len(bindings) > MaxExecutorDeclarations {
		return nil, ErrFanoutHandlerCatalog
	}
	s := &fanoutHandlerCatalogState{
		profile:  p.state,
		ordered:  make([]handlerBindingState, 0, len(bindings)),
		byWorker: make(map[string]int, len(bindings)),
	}
	jobs := make(map[string]struct{}, len(bindings))
	declarations := make([]*ExecutorDeclaration, 0, len(bindings))
	for _, binding := range bindings {
		if binding.Declaration == nil || binding.Declaration.state == nil || binding.Handler == nil {
			return nil, ErrFanoutHandlerCatalog
		}
		d := binding.Declaration.state
		// 普通角色不能借能力名进入Fanout入口，同名覆盖也不能隐式替换业务函数。
		if !d.description.FanoutCapable || d.definition.description.Trigger != TriggerFanoutOnly {
			return nil, ErrFanoutHandlerCatalog
		}
		if _, exists := jobs[d.definition.description.Name]; exists {
			return nil, ErrFanoutHandlerCatalog
		}
		worker := d.description.WorkerName
		if _, exists := s.byWorker[worker]; exists {
			return nil, ErrFanoutHandlerCatalog
		}
		jobs[d.definition.description.Name] = struct{}{}
		s.byWorker[worker] = len(s.ordered)
		s.ordered = append(s.ordered, handlerBindingState{
			declaration: d,
			handler:     binding.Handler,
		})
		declarations = append(declarations, &ExecutorDeclaration{
			state: d,
		})
	}
	// 全部声明必须能由同一原登记owner管理；相同公开描述不能替代完整私有来源与配置。
	registry, err := p.NewExecutorRegistry(declarations)
	if err != nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s.registry = registry.state
	sort.Slice(s.ordered, func(left, right int) bool {
		return s.ordered[left].declaration.description.WorkerName < s.ordered[right].declaration.description.WorkerName
	})
	for index, binding := range s.ordered {
		s.byWorker[binding.declaration.description.WorkerName] = index
	}
	return &FanoutHandlerCatalog{
		state: s,
	}, nil
}

// Resolve 业务作用：按精确Worker交付原声明及函数引用，避免外部通知按默认或近似名称改绑业务实现。
// 参数说明：
// - workerName：已规范的精确Worker名称，不裁剪、不改变大小写，不回退到其它绑定。
// 返回：独立声明wrapper与原函数引用；空表、非法或未知Worker拒绝。修改返回绑定不改变原表，直接调用函数的执行和真实退出责任由宿主承担，不授予Fanout执行权。
func (c *FanoutHandlerCatalog) Resolve(workerName string) (HandlerBinding, error) {
	if c == nil || c.state == nil {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	if !canonicalName(workerName) {
		return HandlerBinding{}, ErrHandlerNotFound
	}
	index, ok := c.state.byWorker[workerName]
	if !ok {
		return HandlerBinding{}, ErrHandlerNotFound
	}
	binding := c.state.ordered[index]
	return HandlerBinding{
		Declaration: &ExecutorDeclaration{
			state: binding.declaration,
		},
		Handler: binding.handler,
	}, nil
}

// Registry 业务作用：交付同一冻结计划的登记owner，保留原登记、心跳、撤回和注销的共享责任。
// 参数说明: 无。
// 返回：指向同一状态的独立wrapper；空catalog拒绝。不发布能力、启动后台循环或与其它登记owner合并，重复取句柄不能重开已撤回实例。
func (c *FanoutHandlerCatalog) Registry() (*ExecutorRegistry, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	return &ExecutorRegistry{
		state: c.state.registry,
	}, nil
}

// ParseNotification 业务作用：仅用本地绑定的原声明解析完整通知频道和信封，保证后续请求可回到同一业务函数。
// 参数说明：
// - workerName：本catalog精确Worker名称，未知名称拒绝。
// - channel：原完整通知频道，必须匹配FID桶与本地节点。
// - envelope：有界原通知字节，调用期间不得并发改写。
// 返回：原纯定位句柄或固定错误；不访问Redis、确认消息、接收或执行Handler，当前持久权威仍须另行核对。
func (c *FanoutHandlerCatalog) ParseNotification(workerName, channel string, envelope []byte) (*FanoutNotification, error) {
	binding, err := c.Resolve(workerName)
	if err != nil {
		return nil, err
	}
	return (&RuntimeProfile{
		state: c.state.profile,
	}).ParseFanoutNotification(binding.Declaration, channel, envelope)
}

// NewAcceptRequest 业务作用：将本地精确绑定的通知与真实分片观察冻结成原接收请求，阻止相同公开合同改绑函数。
// 参数说明：
// - notification：receiver为本catalog精确原声明的真实通知定位，调用期间不得替换wrapper。
// - observed：同私有来源读取的完整AWAITING_RECEIPT观察，遵循原参数预算与原消息身份。
// 返回：原五键十二参数冻结请求；通知来源或绑定不成立先拒绝，再按原请求合同校验观察。不占Source、读时钟、接收或调用Handler。
func (c *FanoutHandlerCatalog) NewAcceptRequest(notification *FanoutNotification, observed *FanoutShardRecord) (*FanoutAcceptRequest, error) {
	if notification == nil || notification.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	if _, err := c.bindNotification(notification.state); err != nil {
		return nil, err
	}
	return (&RuntimeProfile{
		state: c.state.profile,
	}).NewFanoutAcceptRequest(notification, observed)
}

// ResolveRequest 业务作用：从真实原接收请求找回本catalog精确声明与函数，供宿主核对业务路由而不重建执行权。
// 参数说明：
// - request：本私有来源、完整配置及本catalog精确原声明形成的真实冻结请求。
// 返回：独立绑定wrapper与原函数引用；外来、公开同形或重新构造的不同声明拒绝。不复验当前登记、普通根或分片，不取得permit或执行业务。
func (c *FanoutHandlerCatalog) ResolveRequest(request *FanoutAcceptRequest) (HandlerBinding, error) {
	if request == nil || request.state == nil {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	return c.bindNotification(request.state.notification)
}

// bindNotification 业务作用：保留本地Handler与原声明的指针关联，使外来或重新构造的同形通知不能选择另一业务函数。
// 参数说明：
// - notification：已冻结的原通知私有状态。
// 返回：完整原绑定或固定拒绝；只读本地不可变状态，不把登记描述当成Handler或执行资格。
func (c *FanoutHandlerCatalog) bindNotification(notification *fanoutNotificationState) (HandlerBinding, error) {
	if c == nil || c.state == nil || notification == nil || notification.receiver == nil {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	s := c.state
	if notification.keyspace != s.profile.layout.keyspace || notification.config != s.profile.description.Config {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	binding, err := c.Resolve(notification.receiver.description.WorkerName)
	// 本地同名合同并不意味着同一业务实现，必须保持构造时冻结的原声明关联。
	if err != nil || binding.Declaration.state != notification.receiver {
		return HandlerBinding{}, ErrFanoutHandlerCatalog
	}
	return binding, nil
}

// Description 业务作用：显式交付按Worker有序的本地绑定合同，便于宿主核对登记计划与函数路由。
// 参数说明: 无。
// 返回：完整值及独立绑定切片；空catalog拒绝。不包含函数或闭包状态，不推断能力已登记或Handler正在执行。
func (c *FanoutHandlerCatalog) Description() (FanoutHandlerCatalogDescription, error) {
	if c == nil || c.state == nil {
		return FanoutHandlerCatalogDescription{}, ErrFanoutHandlerCatalog
	}
	s := c.state
	view := FanoutHandlerCatalogDescription{
		Qualifier:  s.profile.layout.source.qualifier,
		Namespace:  s.profile.layout.keyspace.config.Namespace,
		ExecutorID: s.registry.identity.description.ExecutorID,
		Bindings:   make([]HandlerBindingDescription, 0, len(s.ordered)),
	}
	for _, binding := range s.ordered {
		d := binding.declaration.definition.description
		view.Bindings = append(view.Bindings, HandlerBindingDescription{
			JobName:            d.Name,
			WorkerName:         d.WorkerName,
			DefinitionRevision: d.DefinitionRevision,
			ContractRevision:   d.ContractRevision,
			SchemaID:           d.SchemaID,
			WireCodecs:         d.WireCodecs,
		})
	}
	return view, nil
}

// String 业务作用：默认格式化不展开节点、Worker、函数或登记材料。
// 参数说明: 无。
// 返回：固定Fanout绑定表类别摘要。
func (c FanoutHandlerCatalog) String() string {
	return "job.FanoutHandlerCatalog"
}

// GoString 业务作用：详细格式化仍保持本地函数计划私有。
// 参数说明: 无。
// 返回：固定类别摘要，不展开闭包状态。
func (c FanoutHandlerCatalog) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构日志不隐式读取业务函数、声明或闭包引用。
// 参数说明: 无。
// 返回：固定字符串属性，不触发登记、接收或业务调用。
func (c FanoutHandlerCatalog) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
