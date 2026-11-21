package job

import (
	"errors"
	"log/slog"
	"sync"
)

var (
	ErrRuntimeHandlerExecutor  = errors.New("nadis/job: runtime handler executor rejected")
	ErrRuntimeHandlerUnsettled = errors.New("nadis/job: runtime handler execution requires reconciliation")
)

const (
	runtimeHandlerOrdinary = iota
	runtimeHandlerFanout
)

type runtimeHandlerAdmissionKey struct{}

type RuntimeHandlerExecutor struct {
	state *runtimeHandlerExecutorState
}

type RuntimeHandlerExecutorStatus struct {
	Accepting         bool
	AutomaticRenewal  bool
	HasOrdinary       bool
	HasFanout         bool
	Capacity          int
	WorkerCapacity    int
	Active            int
	OrdinaryActive    int
	FanoutActive      int
	ControlActive     int
	Unsettled         bool
	OrdinaryUnsettled int
	FanoutUnsettled   int
}

type runtimeHandlerExecutorState struct {
	mu           sync.Mutex
	catalog      *runtimeHandlerCatalogState
	ordinary     *handlerExecutorState
	fanout       *fanoutHandlerExecutorState
	dispatch     *dispatchConsumerState
	notification *fanoutNotificationConsumerState
	admission    *ordinaryAdmission
	renewing     bool
	active       int
	roles        [2]int
	control      int
	idle         chan struct{}
}

// NewHandlerExecutor 业务作用：为同一运行时绑定建立两角色共同总容量与永久保护域，保持各自Worker及物理任务责任。
// 参数说明: 无。
// 返回：尚无后台任务的初始窗口执行域；空catalog或容量越界拒绝。只约束本域交付的子执行器，不影响另造独立域，不登记、运行心跳或管理客户端。
func (c *RuntimeHandlerCatalog) NewHandlerExecutor() (*RuntimeHandlerExecutor, error) {
	if c == nil || c.state == nil {
		return nil, ErrRuntimeHandlerCatalog
	}
	if c.state.profile.description.Config.ExecutorCapacity > MaxHandlerExecutorCapacity {
		return nil, ErrRuntimeHandlerExecutor
	}
	idle := make(chan struct{})
	close(idle)
	s := &runtimeHandlerExecutorState{
		catalog: c.state,
		admission: &ordinaryAdmission{
			done: make(chan struct{}),
		},
		idle: idle,
	}
	if c.state.ordinary != nil {
		executor, err := (&HandlerCatalog{state: c.state.ordinary}).NewHandlerExecutor()
		if err != nil {
			return nil, ErrRuntimeHandlerExecutor
		}
		s.ordinary = executor.state
	}
	if c.state.fanout != nil {
		executor, err := (&FanoutHandlerCatalog{state: c.state.fanout}).NewHandlerExecutor()
		if err != nil {
			return nil, ErrRuntimeHandlerExecutor
		}
		s.fanout = executor.state
	}
	// 子执行器尚未对外交付；只在本次创建的状态中绑定共同域，不改写已发布Registry或其它执行器。
	if s.ordinary != nil {
		s.ordinary.runtime, s.ordinary.admission = s, s.admission
	}
	if s.fanout != nil {
		s.fanout.runtime = s
	}
	return &RuntimeHandlerExecutor{
		state: s,
	}, nil
}

// NewRenewingHandlerExecutor 业务作用：显式建立两角色都沿原真实节点及任务窗口自动续租的共同执行域。
// 参数说明: 无。
// 返回：与初始窗口入口相同的共同容量、保护和真实退出责任；无后台工作，不延长尚未取得的租约，不运行节点心跳。
func (c *RuntimeHandlerCatalog) NewRenewingHandlerExecutor() (*RuntimeHandlerExecutor, error) {
	executor, err := c.NewHandlerExecutor()
	if err != nil {
		return nil, err
	}
	s := executor.state
	s.renewing = true
	if s.ordinary != nil {
		s.ordinary.renewing = true
	}
	if s.fanout != nil {
		s.fanout.renewing = true
	}
	return executor, nil
}

// OrdinaryExecutor 业务作用：交付共同总容量中的普通原执行器，复制句柄不能重建局部Worker或物理Run责任。
// 参数说明: 无。
// 返回：共享原状态的wrapper；空域拒绝，没有普通角色返回ErrHandlerNotFound。不创建额外容量或启动业务。
func (e *RuntimeHandlerExecutor) OrdinaryExecutor() (*HandlerExecutor, error) {
	if e == nil || e.state == nil {
		return nil, ErrRuntimeHandlerExecutor
	}
	if e.state.ordinary == nil {
		return nil, ErrHandlerNotFound
	}
	return &HandlerExecutor{
		state: e.state.ordinary,
	}, nil
}

// FanoutExecutor 业务作用：交付共同总容量中的Fanout原执行器，保留相同FID/seq及原未决账。
// 参数说明: 无。
// 返回：共享原状态的wrapper；空域拒绝，没有Fanout角色返回ErrHandlerNotFound。不接收通知或绕过当前私有登记门禁。
func (e *RuntimeHandlerExecutor) FanoutExecutor() (*FanoutHandlerExecutor, error) {
	if e == nil || e.state == nil {
		return nil, ErrRuntimeHandlerExecutor
	}
	if e.state.fanout == nil {
		return nil, ErrHandlerNotFound
	}
	return &FanoutHandlerExecutor{
		state: e.state.fanout,
	}, nil
}

// Registry 业务作用：交付本域原完整catalog共用的登记owner，使两角色核对同一连续确认与节点窗口。
// 参数说明: 无。
// 返回：同一私有状态的独立wrapper；空域拒绝。不发布能力、清理未知或证明业务已经退出。
func (e *RuntimeHandlerExecutor) Registry() (*ExecutorRegistry, error) {
	if e == nil || e.state == nil {
		return nil, ErrRuntimeHandlerExecutor
	}
	return &ExecutorRegistry{
		state: e.state.catalog.registry,
	}, nil
}

// String 业务作用：默认格式化隔离两角色原函数、节点身份及持久任务坐标。
// 参数说明: 无。
// 返回：固定共同执行域类别，不读取登记或任务权威。
func (e RuntimeHandlerExecutor) String() string {
	return "job.RuntimeHandlerExecutor"
}

// GoString 业务作用：详细格式化仍保持共同预算与子执行器私有。
// 参数说明: 无。
// 返回：固定类别摘要，状态须显式调用Status。
func (e RuntimeHandlerExecutor) GoString() string {
	return e.String()
}

// LogValue 业务作用：结构日志不隐式展开函数、身份、请求或共同域内部状态。
// 参数说明: 无。
// 返回：固定字符串属性，不触发业务控制。
func (e RuntimeHandlerExecutor) LogValue() slog.Value {
	return slog.StringValue(e.String())
}
