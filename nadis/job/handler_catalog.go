package job

import (
	"context"
	"errors"
	"log/slog"
	"sort"
)

var (
	ErrHandlerCatalog  = errors.New("nadis/job: handler catalog rejected")
	ErrHandlerNotFound = errors.New("nadis/job: handler not found")
)

// Handler 业务作用：表达原普通执行上下文对应的同步业务调用合同，真实调用者保留回调及其子任务责任。
// 参数说明：
// - ctx：实际执行的协作取消与期限，取消不等同于业务代码已经退出。
// - execution：已经核对合同、载荷及本地窗口的原上下文，副作用前仍须执行checkpoint和下游fencing。
// 返回：显式Outcome及业务错误；空结果不代表默认成功，错误正文不自动转为摘要。函数类型不提供容量、Run去重、续租或执行监督。
type Handler func(ctx context.Context, execution *Execution) (*Outcome, error)

type HandlerBinding struct {
	Declaration *ExecutorDeclaration
	Handler     Handler
}

type HandlerBindingDescription struct {
	JobName            string
	WorkerName         string
	DefinitionRevision int64
	ContractRevision   int64
	SchemaID           string
	WireCodecs         string
}

type HandlerCatalogDescription struct {
	Qualifier  string
	Namespace  string
	ExecutorID string
	Bindings   []HandlerBindingDescription
}

type HandlerCatalog struct {
	state *handlerCatalogState
}

type handlerCatalogState struct {
	profile  *runtimeProfileState
	registry *executorRegistryState
	ordered  []handlerBindingState
	byJob    map[string]int
}

type handlerBindingState struct {
	declaration *executorDeclarationState
	handler     Handler
}

// NewHandlerCatalog 业务作用：整批冻结普通任务到本地Handler的唯一绑定，使登记声明、领取材料与后续回调来自同一显式计划。
// 参数说明：
// - bindings：1至MaxExecutorDeclarations项本profile原普通声明及非nil函数，同一执行器身份且任务与Worker均不重复；构造期间不得并发改写。
// 返回：不可变绑定表及同计划注册owner；非法来源、配置、身份、角色、空回调或歧义整体拒绝且无Redis调用。不调用Handler、不登记远端能力、不复制闭包捕获的业务状态或启动执行协程。
func (p *RuntimeProfile) NewHandlerCatalog(bindings []HandlerBinding) (*HandlerCatalog, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if len(bindings) == 0 || len(bindings) > MaxExecutorDeclarations {
		return nil, ErrHandlerCatalog
	}
	declarations := make([]*ExecutorDeclaration, 0, len(bindings))
	s := &handlerCatalogState{
		profile: p.state,
		ordered: make([]handlerBindingState, 0, len(bindings)),
		byJob:   make(map[string]int, len(bindings)),
	}
	for _, binding := range bindings {
		if binding.Declaration == nil || binding.Declaration.state == nil || binding.Handler == nil {
			return nil, ErrHandlerCatalog
		}
		d := binding.Declaration.state
		// 普通绑定不能借Fanout声明取得普通领取入口，也不能由同名覆盖隐藏另一份本地业务实现。
		if d.description.FanoutCapable || d.definition.description.Trigger == TriggerFanoutOnly {
			return nil, ErrHandlerCatalog
		}
		name := d.definition.description.Name
		if _, exists := s.byJob[name]; exists {
			return nil, ErrHandlerCatalog
		}
		s.byJob[name] = len(s.ordered)
		s.ordered = append(s.ordered, handlerBindingState{
			declaration: d,
			handler:     binding.Handler,
		})
		declarations = append(declarations, &ExecutorDeclaration{state: d})
	}
	// 原注册表统一复验全部来源、完整参数、身份及Worker唯一性，不能冻结一份无法按原合同登记的绑定计划。
	registry, err := p.NewExecutorRegistry(declarations)
	if err != nil {
		return nil, ErrHandlerCatalog
	}
	s.registry = registry.state
	sort.Slice(s.ordered, func(left, right int) bool {
		return s.ordered[left].declaration.definition.description.Name < s.ordered[right].declaration.definition.description.Name
	})
	for index, binding := range s.ordered {
		s.byJob[binding.declaration.definition.description.Name] = index
	}
	return &HandlerCatalog{state: s}, nil
}

// Resolve 业务作用：按精确任务名交付原声明及函数引用，使调用方无需按外部消息自行重建Handler路由。
// 参数说明：
// - jobName：已规范的精确任务名，不裁剪、不改变大小写，未知名称不回退到其它绑定。
// 返回：独立声明wrapper与原函数引用；空表句柄、非法或未知任务拒绝。修改返回值不改变原表，直接调用函数的执行和退出责任由调用者承担，不授予本地窗口或容量。
func (c *HandlerCatalog) Resolve(jobName string) (HandlerBinding, error) {
	if c == nil || c.state == nil {
		return HandlerBinding{}, ErrHandlerCatalog
	}
	if !canonicalName(jobName) {
		return HandlerBinding{}, ErrHandlerNotFound
	}
	index, ok := c.state.byJob[jobName]
	if !ok {
		return HandlerBinding{}, ErrHandlerNotFound
	}
	binding := c.state.ordered[index]
	return HandlerBinding{
		Declaration: &ExecutorDeclaration{state: binding.declaration},
		Handler:     binding.handler,
	}, nil
}

// Registry 业务作用：交付同一冻结绑定计划的共享执行器登记owner，保留既有真实调用、心跳及注销责任。
// 参数说明: 无。
// 返回：指向同一注册状态的独立句柄；空catalog拒绝。不发布能力、启动心跳或证明Handler正在执行，重复取句柄不会建立可重新开放的登记实例。
func (c *HandlerCatalog) Registry() (*ExecutorRegistry, error) {
	if c == nil || c.state == nil {
		return nil, ErrHandlerCatalog
	}
	return &ExecutorRegistry{state: c.state.registry}, nil
}

// NewRunStartRequest 业务作用：仅用原绑定声明冻结普通领取请求，防止任务定位时改绑业务实现、来源或执行器身份。
// 参数说明：
// - jobName：本catalog精确任务名，不使用默认或回退路由。
// - runID：待领取的规范Run身份，不证明远端存在。
// - messageID：原Dispatch消息身份，不证明PEL或所有权成立。
// 返回：原私有声明对应的普通冻结请求；无效句柄、未知任务或非法身份拒绝且无Redis调用。不取得容量、Run唯一责任或执行权。
func (c *HandlerCatalog) NewRunStartRequest(jobName, runID, messageID string) (*RunStartRequest, error) {
	binding, err := c.Resolve(jobName)
	if err != nil {
		return nil, err
	}
	return (&RuntimeProfile{state: c.state.profile}).NewRunStartRequest(binding.Declaration, runID, messageID)
}

// Description 业务作用：显式交付按任务名有序的冻结绑定及执行器身份，便于宿主核对本地计划与声明合同。
// 参数说明: 无。
// 返回：独立描述及绑定切片；空句柄拒绝，不包含函数、闭包状态或能力已发布的推断。
func (c *HandlerCatalog) Description() (HandlerCatalogDescription, error) {
	if c == nil || c.state == nil {
		return HandlerCatalogDescription{}, ErrHandlerCatalog
	}
	s := c.state
	view := HandlerCatalogDescription{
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

// String 业务作用：默认格式化不展开任务、函数或执行器材料。
// 参数说明: 无。
// 返回：固定绑定表类别摘要。
func (c HandlerCatalog) String() string {
	return "job.HandlerCatalog"
}

// GoString 业务作用：详细格式化仍保持绑定计划私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (c HandlerCatalog) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构日志不自动读取任务声明或闭包引用。
// 参数说明: 无。
// 返回：固定字符串属性，不触发回调或登记。
func (c HandlerCatalog) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
