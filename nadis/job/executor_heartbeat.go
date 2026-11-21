package job

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
	"time"
)

var (
	ErrExecutorHeartbeatInput       = errors.New("nadis/job: executor heartbeat request rejected")
	ErrExecutorHeartbeatPending     = errors.New("nadis/job: executor heartbeat request unresolved")
	ErrExecutorHeartbeatUnconfirmed = errors.New("nadis/job: executor registration authority unconfirmed")
	ErrExecutorHeartbeatRejected    = errors.New("nadis/job: executor heartbeat refused")
	ErrExecutorHeartbeatUnknown     = errors.New("nadis/job: executor heartbeat outcome unknown")
)

type ExecutorHeartbeat struct {
	state *executorHeartbeatState
}

type ExecutorHeartbeatDescription struct {
	RequestID        string
	ExpectedRevision int64
	State            ExecutorState
	Inflight         int32
	Workers          []string
}

type executorHeartbeatBinding struct {
	keyspace *keyspaceState
	identity *executorIdentityState
	revision int64
}

type executorHeartbeatState struct {
	binding     *executorHeartbeatBinding
	description ExecutorHeartbeatDescription
	keys        []string
	args        []any
	expiry      int64
	recovery    *fanoutHeartbeatRecovery
}

// NewHeartbeat 业务作用：从完整登记或心跳确认的私有权威冻结单个逻辑请求，重发期间不得替换状态、在途数或Worker集合。
// 参数说明：
// - state：本逻辑请求明确发布的ACTIVE或DRAINING，不从其它可变字段推断。
// - inflight：0至int32上限的在途Handler观测值，不据此证明Handler存在或扩大执行容量。
// 返回：带独立随机标识和已确认修订的不可变请求，无Redis命令；撤权、活动操作、未确认登记或已有未决请求时拒绝。绑定订阅已失效或已排干时不能生成新的ACTIVE请求。请求只提供续租计算证据，不授予本地执行资格。
func (r *ExecutorRegistry) NewHeartbeat(state ExecutorState, inflight int32) (*ExecutorHeartbeat, error) {
	return r.newHeartbeat(state, inflight, nil)
}

// newHeartbeat 业务作用：从完整原权威冻结普通请求或唯一私有恢复责任，公开调用不能取得恢复旁路。
// 参数说明：
// - state：冻结发布状态，恢复只允许ACTIVE。
// - inflight：非负在途业务观测。
// - recovery：监督器已取得唯一Calling责任的私有证明；公开入口始终为nil。
// 返回：同原binding及连续修订的不可变请求；恢复证据不完整或已使用时拒绝，无网络和持久副作用。
func (r *ExecutorRegistry) newHeartbeat(state ExecutorState, inflight int32, recovery *fanoutHeartbeatRecovery) (*ExecutorHeartbeat, error) {
	if r == nil || r.state == nil {
		return nil, ErrExecutorRegistry
	}
	name, err := state.WireName()
	if err != nil || inflight < 0 {
		return nil, ErrExecutorHeartbeatInput
	}
	// 随机来源在控制锁外读取，标识生成不能延迟并发撤权或真实状态观察。
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, ErrExecutorHeartbeatInput
	}
	requestID := hex.EncodeToString(random[:])
	s := r.state
	s.mu.Lock()
	if err := s.checkLivenessLocked(time.Now()); err != nil {
		s.mu.Unlock()
		if err == ErrExecutorAuthorityExpired {
			s.observeAuthorityExpiry()
		}
		return nil, err
	}
	defer s.mu.Unlock()
	if s.active {
		return nil, ErrExecutorRegistryBusy
	}
	if s.pendingHeartbeat != nil {
		return nil, ErrExecutorHeartbeatPending
	}
	// 绑定订阅失效或已请求排干时，外部报告也不能生成新的ACTIVE意图；已冻结请求的持久事实仍独立保留。
	if state == ExecutorActive && !s.fanoutHeartbeatAdmissionLocked() && (recovery == nil || !s.authorizeFanoutRecoveryLocked(recovery)) {
		return nil, ErrFanoutSubscriptionUnavailable
	}
	if recovery != nil && (state != ExecutorActive || recovery.request != nil || !s.authorizeFanoutRecoveryLocked(recovery)) {
		return nil, ErrFanoutHeartbeatRecovery
	}
	// 不能用可能已经写入但尚无完整回执的登记初始化新的权威，必须先明确重新登记或注销。
	if s.registrationUncertain || s.heartbeatBinding == nil || s.confirmedRevision <= 0 {
		return nil, ErrExecutorHeartbeatUnconfirmed
	}
	if s.confirmedRevision >= MaxPersistentInteger {
		return nil, ErrExecutorHeartbeatInput
	}
	keyspace := &Keyspace{
		state: s.profile.layout.keyspace,
	}
	evidence, err := keyspace.FanoutEvidence(s.identity.description.NodeIdentity)
	if err != nil {
		return nil, ErrExecutorHeartbeatInput
	}
	keys := make([]string, 0, 3+len(s.confirmedFanout))
	keys = append(keys, s.unregisterKeys[0], s.unregisterKeys[1], evidence)
	workers := make([]string, 0, len(s.confirmedFanout))
	for _, declaration := range s.declarations {
		if _, confirmed := s.confirmedFanout[declaration]; confirmed {
			keys = append(keys, declaration.keys[2])
			workers = append(workers, declaration.description.WorkerName)
		}
	}
	digest := framedJobDigest(workers...)
	ready := "false"
	if state == ExecutorActive {
		ready = "true"
	}
	i := &s.identity.description
	expiry := s.profile.description.Config.ExecutorExpireMillis
	args := make([]any, 0, 12+len(workers))
	args = append(args,
		i.ExecutorID,
		name,
		strconv.FormatInt(expiry, 10),
		strconv.FormatInt(int64(inflight), 10),
		ready,
		requestID,
		strconv.FormatInt(s.confirmedRevision, 10),
		i.NodeIdentity,
		i.StartupID,
		i.ApplicationName,
		hex.EncodeToString(digest[:]),
		strconv.FormatInt(int64(s.profile.description.Config.ExecutorCapacity), 10),
	)
	for _, worker := range workers {
		args = append(args, worker)
	}
	if recovery != nil {
		// 专用尾标记只来自唯一私有恢复责任，普通请求的参数形状及DRAINING门禁保持原合同。
		args = append(args, "RECOVER_ACTIVE")
	}
	request := &ExecutorHeartbeat{
		state: &executorHeartbeatState{
			binding: s.heartbeatBinding,
			description: ExecutorHeartbeatDescription{
				RequestID:        requestID,
				ExpectedRevision: s.confirmedRevision,
				State:            state,
				Inflight:         inflight,
				Workers:          workers,
			},
			keys:     keys,
			args:     args,
			expiry:   expiry,
			recovery: recovery,
		},
	}
	if recovery != nil {
		recovery.request = request.state
	}
	return request, nil
}

// PendingHeartbeat 业务作用：交付本注册表唯一未决逻辑请求，调用方只能显式原样重发或继续全量注销。
// 参数说明: 无。
// 返回：未决请求的不可变句柄；没有未决请求时nil，不发送命令、不丢弃历史未知事实。
func (r *ExecutorRegistry) PendingHeartbeat() (*ExecutorHeartbeat, error) {
	if r == nil || r.state == nil {
		return nil, ErrExecutorRegistry
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pendingHeartbeat == nil {
		return nil, nil
	}
	return &ExecutorHeartbeat{
		state: s.pendingHeartbeat,
	}, nil
}

// Description 业务作用：显式交付心跳的冻结请求与Worker集合，观察结果不能更改待重发载荷。
// 参数说明: 无。
// 返回：独立切片与值描述；空句柄拒绝，不证明请求已发送或服务端仍接受该权威。
func (h *ExecutorHeartbeat) Description() (ExecutorHeartbeatDescription, error) {
	if h == nil || h.state == nil {
		return ExecutorHeartbeatDescription{}, ErrExecutorHeartbeatInput
	}
	description := h.state.description
	description.Workers = append([]string(nil), description.Workers...)
	return description, nil
}

// String 业务作用：默认格式化不自动展开心跳标识、修订或Worker。
// 参数说明: 无。
// 返回：固定请求类别摘要。
func (h ExecutorHeartbeat) String() string {
	return "job.ExecutorHeartbeat"
}

// GoString 业务作用：详细格式化仍保持心跳请求和权威材料私有。
// 参数说明: 无。
// 返回：固定摘要，字段须显式读取Description。
func (h ExecutorHeartbeat) GoString() string {
	return h.String()
}

// LogValue 业务作用：结构日志不隐式输出心跳载荷或来源绑定。
// 参数说明: 无。
// 返回：固定字符串属性，不发起续期或重发。
func (h ExecutorHeartbeat) LogValue() slog.Value {
	return slog.StringValue(h.String())
}
