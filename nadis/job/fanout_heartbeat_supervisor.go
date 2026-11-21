package job

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

var (
	ErrFanoutHeartbeatRecovery     = errors.New("nadis/job: fanout heartbeat recovery rejected")
	ErrFanoutHeartbeatRecoveryHeld = errors.New("nadis/job: fanout heartbeat recovery remains protected")
)

type FanoutHeartbeatSupervisor struct {
	state *heartbeatLoopState
}

type FanoutHeartbeatSupervisorStatus struct {
	HeartbeatLoopStatus
	Recovering           bool
	RecoveryAttempts     uint64
	RecoveryAcknowledged uint64
	Recovered            uint64
	ExplicitDraining     bool
}

type FanoutHeartbeatRecoveryResult struct {
	Generation     uint64
	Heartbeat      ExecutorHeartbeatResult
	Adopted        bool
	EffectiveState string
}

type fanoutHeartbeatRecovery struct {
	loop             *heartbeatLoopState
	subscription     *fanoutSubscriptionState
	generation       uint64
	inflight         int32
	expectedRevision int64
	binding          *executorHeartbeatBinding
	ctx              context.Context
	cancel           context.CancelFunc
	done             chan struct{}
	request          *executorHeartbeatState
	result           FanoutHeartbeatRecoveryResult
	err              error
	abnormal         bool
	cancelled        bool
	receipt          ExecutorHeartbeatResult
	receiptKnown     bool
	effectiveState   string
}

// NewFanoutHeartbeatSupervisor 业务作用：为同Registry准备可显式交接更高真实订阅代次的心跳监督域，控制权仍只在Run时取得。
// 参数说明：
// - subscription：同私有profile及完整身份的初始真实订阅，启动仍须全部ACK和完整ACTIVE登记。
// 返回：纯内存句柄；输入沿原Fanout绑定规则验证。监督器借用订阅，宿主承担重建及资源关闭，恢复须显式请求且不得解除永久排干。
func (r *ExecutorRegistry) NewFanoutHeartbeatSupervisor(subscription *FanoutSubscription) (*FanoutHeartbeatSupervisor, error) {
	loop, err := r.NewFanoutHeartbeatLoop(subscription)
	if err != nil {
		return nil, err
	}
	loop.state.recoverable = true
	return &FanoutHeartbeatSupervisor{state: loop.state}, nil
}

// loopHandle 业务作用：只把原私有控制域转交既有生命周期入口，不创建第二个Registry或owner。
// 参数说明: 无。
// 返回：共享状态wrapper；空监督器返回空句柄，由原入口统一拒绝。
func (h *FanoutHeartbeatSupervisor) loopHandle() *HeartbeatLoop {
	if h == nil {
		return nil
	}
	return &HeartbeatLoop{state: h.state}
}

// String 业务作用：默认格式化保持监督器的控制状态和来源身份私有。
// 参数说明: 无。
// 返回：固定类别摘要；状态须显式Snapshot读取。
func (h FanoutHeartbeatSupervisor) String() string {
	return "job.FanoutHeartbeatSupervisor"
}

// GoString 业务作用：详细格式化同样不展开私有订阅或恢复材料。
// 参数说明: 无。
// 返回：固定类别摘要，不授予控制权。
func (h FanoutHeartbeatSupervisor) GoString() string {
	return h.String()
}

// LogValue 业务作用：结构日志默认保持来源、代次与恢复意图不透明。
// 参数说明: 无。
// 返回：固定字符串属性，不访问Redis或改变监督生命期。
func (h FanoutHeartbeatSupervisor) LogValue() slog.Value {
	return slog.StringValue(h.String())
}

// Run 业务作用：取得原Registry唯一心跳控制权，持续监督旧窗口并在停止时等待全部实际恢复及普通周期退出。
// 参数说明：
// - ctx：显式监督生命期，取消先关节点再通知真实调用。
// 返回：沿原心跳循环交付停止、失权或未决事实，不自动登记、重建订阅或重发Unknown。
func (h *FanoutHeartbeatSupervisor) Run(ctx context.Context) error {
	return h.loopHandle().Run(ctx)
}

// Report 业务作用：发布显式在途观测和永久排干意图，宿主的DRAINING不能由订阅恢复解除。
// 参数说明：
// - state：ACTIVE或DRAINING，已排干后不能报告ACTIVE。
// - inflight：非负业务在途观测，不授予任务或扩大容量。
// 返回：报告已保存或固定拒绝；DRAINING先发布永久门禁再输出诊断，当前请求载荷保持冻结。
func (h *FanoutHeartbeatSupervisor) Report(state ExecutorState, inflight int32) error {
	return h.loopHandle().Report(state, inflight)
}

// StopAdmission 业务作用：永久关闭本owner节点及恢复入口，实际调用和借用订阅继续保留各自真实退出责任。
// 参数说明: 无。
// 返回：沿原循环幂等停止，不伪造远端注销或借用订阅关闭。
func (h *FanoutHeartbeatSupervisor) StopAdmission() error {
	return h.loopHandle().StopAdmission()
}

// Wait 业务作用：等待原Run、普通心跳、实际恢复及其诊断全部退出，未决事实不因资源idle被清除。
// 参数说明：
// - ctx：本次等待预算，取消不释放owner或真实调用。
// 返回：真实idle且无未决时成功；未知账或等待超时沿原循环固定错误交付。
func (h *FanoutHeartbeatSupervisor) Wait(ctx context.Context) error {
	return h.loopHandle().Wait(ctx)
}

// Snapshot 业务作用：在同一短锁内观察心跳和恢复责任，完整ACK计数与资格实际采用分别计数。
// 参数说明: 无。
// 返回：独立标量；Recovering包括全部实际调用与本地诊断，历史代次及计数不能替代当前节点或业务授权。
func (h *FanoutHeartbeatSupervisor) Snapshot() (FanoutHeartbeatSupervisorStatus, error) {
	if h == nil || h.state == nil {
		return FanoutHeartbeatSupervisorStatus{}, ErrHeartbeatLoop
	}
	s := h.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return FanoutHeartbeatSupervisorStatus{
		HeartbeatLoopStatus:  s.heartbeatSnapshotLocked(),
		Recovering:           s.recovery != nil,
		RecoveryAttempts:     s.recoveryAttempts,
		RecoveryAcknowledged: s.recoveryAcknowledged,
		Recovered:            s.recovered,
		ExplicitDraining:     s.explicitDrain,
	}, nil
}

// RecoverSubscription 业务作用：在同owner的已知DRAINING窗口内，以更高完整ACK代次提交连续ACTIVE心跳并最终交接本地资格。
// 参数说明：
// - ctx：原存活且期限最多30秒的恢复调用，同时受受理时捕获的旧节点截止约束。
// - replacement：同私有profile和完整身份的更高真实订阅，资源必须已实际Open并完成全部ACK。
// 返回：保留完整心跳事实及Adopted资格采用结果；实际请求和全部诊断真实退出才返回。候选或调用失效不采用，真正Unknown保原请求且停止；不接管候选的关闭责任。
func (h *FanoutHeartbeatSupervisor) RecoverSubscription(ctx context.Context, replacement *FanoutSubscription) (result FanoutHeartbeatRecoveryResult, err error) {
	if h == nil || h.state == nil {
		return result, ErrHeartbeatLoop
	}
	if layoutCallContext(ctx) != nil {
		return result, ErrLayoutContext
	}
	if replacement == nil || replacement.state == nil {
		return result, ErrFanoutHeartbeatRecovery
	}
	s := h.state
	sub := replacement.state
	if sub.plan.profile != s.registry.profile || sub.plan.identity.description != s.registry.identity.description {
		return result, ErrFanoutHeartbeatRecovery
	}
	if !sub.ready() {
		return result, ErrFanoutSubscriptionUnavailable
	}
	r := s.registry
	r.mu.Lock()
	now := time.Now()
	deadline := now.Add(r.remainingLocked(now))
	r.mu.Unlock()
	// 上下文构造放在控制锁外，父取消传播和定时器建立不能阻塞节点撤权。
	bounded, cancel := context.WithDeadline(ctx, deadline)
	call := &fanoutHeartbeatRecovery{
		loop:         s,
		subscription: sub,
		ctx:          bounded,
		cancel:       cancel,
		done:         make(chan struct{}),
	}
	if err = s.reserveFanoutRecovery(call); err != nil {
		cancel()
		return result, err
	}
	completed := false
	defer s.finishFanoutRecovery(call, &result, &err, &completed)
	defer func() {
		// 清理取消不属于业务失败证据，必须先记录真正的父取消或期限耗尽，再释放计时资源。
		call.cancelled = bounded.Err() != nil
		cancel()
	}()
	result.Generation = call.generation
	registry := &ExecutorRegistry{state: r}
	request, err := registry.newHeartbeat(ExecutorActive, call.inflight, call)
	if err == nil {
		result.Heartbeat, err = registry.Heartbeat(bounded, request)
	}
	r.mu.Lock()
	result.EffectiveState = call.effectiveState
	r.mu.Unlock()
	// 原Raw已经结束并归还Source；本地诊断仍由恢复Calling责任持有，最终采用必须在诊断之后复验。
	s.observeFanoutRecoveryReceipt(result.Heartbeat, result.EffectiveState, err)
	if err == nil {
		result.Adopted, err = s.adoptFanoutRecovery(call, result.Heartbeat)
	}
	if err != nil && bounded.Err() != nil {
		err = errors.Join(err, bounded.Err())
	}
	completed = true
	return result, err
}
