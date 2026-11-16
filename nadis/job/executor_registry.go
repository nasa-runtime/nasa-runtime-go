package job

import (
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"nasa/nalog"
)

const MaxExecutorDeclarations = 256

var (
	ErrExecutorRegistry         = errors.New("nadis/job: executor registry declaration rejected")
	ErrExecutorWithdrawn        = errors.New("nadis/job: executor registration admission withdrawn")
	ErrExecutorRegistryBusy     = errors.New("nadis/job: executor registry operation still active")
	ErrExecutorRegistryRejected = errors.New("nadis/job: executor registry operation refused")
	ErrExecutorRegistryUnknown  = errors.New("nadis/job: executor registry outcome unknown")
)

type ExecutorRegistry struct {
	state *executorRegistryState
}

type ExecutorRegistryStatus struct {
	KnownWorkers           int
	Withdrawn              bool
	OperationActive        bool
	CleanupPending         bool
	Unregistered           bool
	HeartbeatPending       bool
	ConfirmedRevision      int64
	ConfirmedFanoutWorkers int
	RegistrationUncertain  bool
	AuthorityExpired       bool
	RetiredCapabilities    int
}

type executorRegistryState struct {
	admission             *ordinaryAdmission
	profile               *runtimeProfileState
	identity              *executorIdentityState
	declarations          []*executorDeclarationState
	unregisterKeys        []string
	mu                    sync.Mutex
	withdrawn             bool
	active                bool
	cleanupPending        bool
	unregistered          bool
	lastUnregister        ExecutorUnregisterCode
	failures              [8]nalog.EventGate
	busy                  nalog.EventGate
	withdrawal            nalog.EventGate
	confirmedRevision     int64
	confirmedWorkers      map[*executorDeclarationState]struct{}
	confirmedState        string
	confirmedFanout       map[*executorDeclarationState]struct{}
	registrationUncertain bool
	heartbeatBinding      *executorHeartbeatBinding
	pendingHeartbeat      *executorHeartbeatState
	heartbeatFailures     [11]nalog.EventGate
	authorityStarted      time.Time
	authorityBudget       time.Duration
	authorityRevision     int64
	authorityExpired      bool
	authorityExpiry       nalog.EventGate
	retiredCapabilities   map[*executorDeclarationState]struct{}
	capabilityFailures    [3]nalog.EventGate
	heartbeatLoop         *heartbeatLoopState
}

// NewExecutorRegistry 业务作用：冻结一个进程的有界Worker集合与全部注销坐标，使未知登记结局仍可按原身份撤销。
// 参数说明：
// - declarations：1至256项原来源及相同运行参数的不可变登记声明，身份相同且每个Worker只能声明一次。
// 返回：只借用原客户端的注册表；来源、配置、身份、重复Worker或预算不成立整体拒绝。不发布能力、不安装Handler、不创建心跳或接管客户端关闭责任。
func (p *RuntimeProfile) NewExecutorRegistry(declarations []*ExecutorDeclaration) (*ExecutorRegistry, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if len(declarations) == 0 || len(declarations) > MaxExecutorDeclarations {
		return nil, ErrExecutorRegistry
	}
	s := &executorRegistryState{
		profile:             p.state,
		declarations:        make([]*executorDeclarationState, 0, len(declarations)),
		confirmedFanout:     make(map[*executorDeclarationState]struct{}, len(declarations)),
		confirmedWorkers:    make(map[*executorDeclarationState]struct{}, len(declarations)),
		retiredCapabilities: make(map[*executorDeclarationState]struct{}, len(declarations)),
	}
	for _, declaration := range declarations {
		if declaration == nil || declaration.state == nil || declaration.state.keyspace != p.state.layout.keyspace || declaration.state.config != p.state.description.Config {
			return nil, ErrExecutorRegistry
		}
		d := declaration.state
		if s.identity == nil {
			s.identity = d.identity
		} else if s.identity.description != d.identity.description {
			return nil, ErrExecutorRegistry
		}
		s.declarations = append(s.declarations, d)
	}
	sort.Slice(s.declarations, func(left, right int) bool {
		return s.declarations[left].description.WorkerName < s.declarations[right].description.WorkerName
	})
	for index := 1; index < len(s.declarations); index++ {
		// 同一成员元数据只能有一份本地合同，不能让不同定义按调用顺序轮流覆盖同一Worker能力。
		if s.declarations[index-1].description.WorkerName == s.declarations[index].description.WorkerName {
			return nil, ErrExecutorRegistry
		}
	}
	registry, err := (&Keyspace{
		state: p.state.layout.keyspace,
	}).Registry()
	if err != nil {
		return nil, ErrExecutorRegistry
	}
	s.unregisterKeys = make([]string, 0, 3+2*len(s.declarations))
	s.unregisterKeys = append(s.unregisterKeys, registry.Executors, s.declarations[0].keys[1], registry.GC)
	// 写入前已保留全量坐标，普通声明也可撤销该身份在已知Worker上的孤立成员，不能只记收到OK的登记。
	for _, declaration := range s.declarations {
		s.unregisterKeys = append(s.unregisterKeys, declaration.keys[2], declaration.keys[3])
	}
	return &ExecutorRegistry{
		state: s,
	}, nil
}

// StopAdmission 业务作用：永久关闭本注册表的新登记入口，已经取得发送许可的命令仍保留真实执行与注销责任。
// 参数说明: 无。
// 返回：本地撤权先于INFO日志生效；不取消或假定在途命令已退出，不自动执行Redis注销，宿主须继续调用Unregister直到结局明确。
func (r *ExecutorRegistry) StopAdmission() error {
	if r == nil || r.state == nil {
		return ErrExecutorRegistry
	}
	s := r.state
	s.mu.Lock()
	changed := !s.withdrawn
	// 先撤销本地授权再解锁和输出日志，阻塞日志不能让另一个调用重新开放登记。
	s.admission.close()
	s.withdrawn = true
	s.mu.Unlock()
	if changed {
		jobLogger.Info(
			"RedisJob executor registration admission withdrawn",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "executor_stop_admission",
		)
	}
	return nil
}

// Status 业务作用：交付本地注册表的真实在途与清理责任，取消不能把仍活动的命令变成已注销。
// 参数说明: 无。
// 返回：固定集合大小、撤权、真实在途、清理及历史心跳事实，AuthorityExpired只记录已经观察到的过期；本函数不读取时钟或记录日志，当前预算须调用Liveness复验。这些事实不证明远端资格或Handler排干。
func (r *ExecutorRegistry) Status() (ExecutorRegistryStatus, error) {
	if r == nil || r.state == nil {
		return ExecutorRegistryStatus{}, ErrExecutorRegistry
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return ExecutorRegistryStatus{
		KnownWorkers:           len(s.declarations),
		Withdrawn:              s.withdrawn,
		OperationActive:        s.active,
		CleanupPending:         s.cleanupPending,
		Unregistered:           s.unregistered,
		HeartbeatPending:       s.pendingHeartbeat != nil,
		ConfirmedRevision:      s.confirmedRevision,
		ConfirmedFanoutWorkers: len(s.confirmedFanout),
		RegistrationUncertain:  s.registrationUncertain,
		AuthorityExpired:       s.authorityExpired,
		RetiredCapabilities:    len(s.retiredCapabilities),
	}, nil
}

// begin 业务作用：串行化登记、心跳、单Worker撤销及全量注销，使清理不越过仍可能发布能力的真实在途命令。
// 参数说明：
// - registering：为真时还须持有本地登记准入；注销不受已撤销入口限制。
// 返回：取得唯一操作责任为nil；已撤权、仍有操作或未决心跳未解决时固定拒绝，不等待、不创建后台工作。
func (s *executorRegistryState) begin(registering bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if registering {
		if s.admission.closed() {
			// 装配节点已经关闭时不能再登记，但排干心跳由独立入口继续保留原窗口。
			return ErrExecutorWithdrawn
		}
		if err := s.checkLivenessLocked(time.Now()); err != nil {
			return err
		}
	}
	if registering && s.pendingHeartbeat != nil {
		// 先解决唯一旧逻辑心跳，不能让一次新登记推进修订后掩盖其未决结局。
		return ErrExecutorHeartbeatPending
	}
	if s.active {
		return ErrExecutorRegistryBusy
	}
	s.active = true
	return nil
}

// finish 业务作用：只在命令、回执解释与终态日志真实结束后解除本地操作责任。
// 参数说明: 无。
// 返回：后续显式操作可取得操作权；不会恢复已关闭的进程或Worker入口。
func (s *executorRegistryState) finish() {
	s.mu.Lock()
	s.active = false
	s.mu.Unlock()
}

// authorize 业务作用：在发送前复验本地撤权并保留可能写入的清理责任，日志和取消不能抹去未确定副作用。
// 参数说明：
// - request：登记需要再次确认整个进程及该Worker准入；注销即使没有主记录也必须处理固定坐标。
// 返回：本次取得发送许可为nil；登记已撤权时不开发送。许可之后的并发StopAdmission保留本次在途责任。
func (s *executorRegistryState) authorize(request executorRegistryRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !request.unregister {
		if s.admission.closed() {
			return ErrExecutorWithdrawn
		}
		if err := s.checkLivenessLocked(time.Now()); err != nil {
			return err
		}
		if _, retired := s.retiredCapabilities[request.declaration]; retired {
			return ErrExecutorCapabilityWithdrawn
		}
	}
	s.cleanupPending = true
	return nil
}

// String 业务作用：默认格式化不输出注册表身份、Worker集合或客户端。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r ExecutorRegistry) String() string {
	return "job.ExecutorRegistry"
}

// GoString 业务作用：详细格式化仍保持注册表内部来源和清理坐标私有。
// 参数说明: 无。
// 返回：固定类别摘要，不读取状态或发起注销。
func (r ExecutorRegistry) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开注册表资源或能力材料。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r ExecutorRegistry) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
