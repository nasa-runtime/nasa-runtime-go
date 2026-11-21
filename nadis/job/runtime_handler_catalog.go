package job

import (
	"errors"
	"log/slog"
)

var ErrRuntimeHandlerCatalog = errors.New("nadis/job: runtime handler catalog rejected")

type RuntimeHandlerCatalog struct {
	state *runtimeHandlerCatalogState
}

type RuntimeHandlerCatalogDescription struct {
	Qualifier  string
	Namespace  string
	ExecutorID string
	Ordinary   []HandlerBindingDescription
	Fanout     []HandlerBindingDescription
}

type runtimeHandlerCatalogState struct {
	profile  *runtimeProfileState
	registry *executorRegistryState
	ordinary *handlerCatalogState
	fanout   *fanoutHandlerCatalogState
}

// NewRuntimeHandlerCatalog 业务作用：整批冻结普通与Fanout的本地函数，使两角色沿同一完整声明集合共享登记、心跳及清理责任。
// 参数说明：
// - bindings：1至MaxExecutorDeclarations项本profile原声明及非nil Handler，完整身份相同且任务名与Worker名跨角色唯一；构造期间不得并发改写。
// 返回：纯内存、未启动的不可变计划；来源、配置、身份、角色或唯一性不成立整体拒绝。不登记、订阅、调用Handler或占用Source；角色执行器仍分别管理容量和真实业务责任。
func (p *RuntimeProfile) NewRuntimeHandlerCatalog(bindings []HandlerBinding) (*RuntimeHandlerCatalog, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if len(bindings) == 0 || len(bindings) > MaxExecutorDeclarations {
		return nil, ErrRuntimeHandlerCatalog
	}
	declarations := make([]*ExecutorDeclaration, 0, len(bindings))
	ordinary := make([]HandlerBinding, 0, len(bindings))
	fanout := make([]HandlerBinding, 0, len(bindings))
	jobs := make(map[string]struct{}, len(bindings))
	for _, binding := range bindings {
		if binding.Declaration == nil || binding.Declaration.state == nil || binding.Handler == nil {
			return nil, ErrRuntimeHandlerCatalog
		}
		d := binding.Declaration.state
		// 同一任务不能通过另一角色绑定不同函数，完整批次必须在任何视图发布前排除歧义。
		if _, exists := jobs[d.definition.description.Name]; exists {
			return nil, ErrRuntimeHandlerCatalog
		}
		jobs[d.definition.description.Name] = struct{}{}
		declarations = append(declarations, binding.Declaration)
		if d.description.FanoutCapable {
			fanout = append(fanout, binding)
		} else {
			ordinary = append(ordinary, binding)
		}
	}
	registry, err := p.NewExecutorRegistry(declarations)
	if err != nil {
		return nil, ErrRuntimeHandlerCatalog
	}
	s := &runtimeHandlerCatalogState{
		profile:  p.state,
		registry: registry.state,
	}
	if len(ordinary) != 0 {
		catalog, err := p.NewHandlerCatalog(ordinary)
		if err != nil {
			return nil, ErrRuntimeHandlerCatalog
		}
		s.ordinary = catalog.state
	}
	if len(fanout) != 0 {
		catalog, err := p.NewFanoutHandlerCatalog(fanout)
		if err != nil {
			return nil, ErrRuntimeHandlerCatalog
		}
		s.fanout = catalog.state
	}
	// 所有视图尚未交给宿主；在首次发布前绑定唯一完整owner，不能让同身份的两个独立注册表并行推进修订。
	if s.ordinary != nil {
		s.ordinary.registry = registry.state
	}
	if s.fanout != nil {
		s.fanout.registry = registry.state
	}
	return &RuntimeHandlerCatalog{
		state: s,
	}, nil
}

// Registry 业务作用：交付包含全部角色声明的唯一登记owner，保证部分登记和未知结局仍保留全量清理坐标。
// 参数说明: 无。
// 返回：共享同一私有状态的独立wrapper；空计划拒绝。不登记、取得心跳发送权或证明远端能力已确认。
func (c *RuntimeHandlerCatalog) Registry() (*ExecutorRegistry, error) {
	if c == nil || c.state == nil {
		return nil, ErrRuntimeHandlerCatalog
	}
	return &ExecutorRegistry{
		state: c.state.registry,
	}, nil
}

// OrdinaryCatalog 业务作用：交付只路由普通任务的原绑定视图，沿完整运行时owner核对登记及业务窗口。
// 参数说明: 无。
// 返回：共享不可变绑定与全量Registry的独立wrapper；空计划拒绝，没有普通角色返回ErrHandlerNotFound。派生执行域仍有独立容量，不与Fanout执行域合并permit或去重。
func (c *RuntimeHandlerCatalog) OrdinaryCatalog() (*HandlerCatalog, error) {
	if c == nil || c.state == nil {
		return nil, ErrRuntimeHandlerCatalog
	}
	if c.state.ordinary == nil {
		return nil, ErrHandlerNotFound
	}
	return &HandlerCatalog{
		state: c.state.ordinary,
	}, nil
}

// FanoutCatalog 业务作用：交付只按Fanout Worker路由的原绑定视图，使通知与领取始终核对同一全量登记owner。
// 参数说明: 无。
// 返回：共享不可变绑定与全量Registry的独立wrapper；空计划拒绝，没有Fanout角色返回ErrHandlerNotFound。不建立订阅、开放准入或合并执行容量。
func (c *RuntimeHandlerCatalog) FanoutCatalog() (*FanoutHandlerCatalog, error) {
	if c == nil || c.state == nil {
		return nil, ErrRuntimeHandlerCatalog
	}
	if c.state.fanout == nil {
		return nil, ErrHandlerNotFound
	}
	return &FanoutHandlerCatalog{
		state: c.state.fanout,
	}, nil
}

// Description 业务作用：按角色交付同一运行时的冻结Handler合同，供宿主核对登记计划而不推断当前就绪。
// 参数说明: 无。
// 返回：普通按任务名、Fanout按Worker名排序的独立切片及同一执行器身份；空计划拒绝。不包含函数或闭包状态，不访问Redis。
func (c *RuntimeHandlerCatalog) Description() (RuntimeHandlerCatalogDescription, error) {
	if c == nil || c.state == nil {
		return RuntimeHandlerCatalogDescription{}, ErrRuntimeHandlerCatalog
	}
	s := c.state
	view := RuntimeHandlerCatalogDescription{
		Qualifier:  s.profile.layout.source.qualifier,
		Namespace:  s.profile.layout.keyspace.config.Namespace,
		ExecutorID: s.registry.identity.description.ExecutorID,
	}
	if s.ordinary != nil {
		ordinary, err := (&HandlerCatalog{state: s.ordinary}).Description()
		if err != nil {
			return RuntimeHandlerCatalogDescription{}, ErrRuntimeHandlerCatalog
		}
		view.Ordinary = ordinary.Bindings
	}
	if s.fanout != nil {
		fanout, err := (&FanoutHandlerCatalog{state: s.fanout}).Description()
		if err != nil {
			return RuntimeHandlerCatalogDescription{}, ErrRuntimeHandlerCatalog
		}
		view.Fanout = fanout.Bindings
	}
	return view, nil
}

// String 业务作用：默认格式化隔离两角色函数、完整身份与持久坐标。
// 参数说明: 无。
// 返回：固定运行时绑定类别，不取得登记或业务资格。
func (c RuntimeHandlerCatalog) String() string {
	return "job.RuntimeHandlerCatalog"
}

// GoString 业务作用：详细格式化同样保持原绑定及共享owner私有。
// 参数说明: 无。
// 返回：固定类别摘要，合同须显式调用Description。
func (c RuntimeHandlerCatalog) GoString() string {
	return c.String()
}

// LogValue 业务作用：结构日志不隐式展开Handler、身份或角色路由材料。
// 参数说明: 无。
// 返回：固定字符串属性，不触发任何运行时操作。
func (c RuntimeHandlerCatalog) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
