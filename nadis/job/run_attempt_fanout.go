package job

import (
	"context"
	"time"
)

// PrepareFanoutRoot 业务作用：以本owner真实领取的attempt和token准备普通根移交，串行等待原调用退出后才提交持久意图。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，等待和发送共同消耗原保守租约窗口。
// - snapshot：本profile原私有来源及完整运行参数产生的非空兼容快照。
// 返回：完整准备事实或固定错误；PREPARED、ADOPTED及已发送Unknown不可逆关闭普通checkpoint、续租与完成权威。确定未发送不产生移交，真实调用和日志仍须退出，不自动建立Fanout桶。
func (a *RunAttempt) PrepareFanoutRoot(ctx context.Context, snapshot *ClusterSnapshot) (*FanoutRootPrepareResult, error) {
	return a.prepareFanoutRoot(ctx, snapshot, nil)
}

// prepareFanoutRoot 业务作用：为本地移交保留单次准备责任，暂停新续租并在低层日志前发布完成权威归属。
// 参数说明：
// - ctx：调用方原预算，不能因等待在途续租而重新计时。
// - snapshot：不可从公开描述重建的冻结目标快照。
// - transferred：受管执行的内部关门通知，只在持久意图成立或发送结局未知后调用。
// 返回：完整持久回执或固定拒绝；通知不释放owner责任，Goexit同样执行保护和真实退出守卫。
func (a *RunAttempt) prepareFanoutRoot(ctx context.Context, snapshot *ClusterSnapshot, transferred func(unknown bool)) (result *FanoutRootPrepareResult, err error) {
	if a == nil || a.state == nil {
		return nil, ErrRunAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := a.state
	s.mu.Lock()
	if err := s.authorityErrorLocked(time.Now()); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if s.preparing {
		s.mu.Unlock()
		return nil, ErrRunAttemptBusy
	}
	p := &RuntimeProfile{state: s.profile}
	request, err := p.NewFanoutRootPrepareRequest(&ExecutorDeclaration{state: s.request.declaration}, s.request.description.RunID, int64(s.attempt), s.token, snapshot)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	// 先保留准备责任再等待旧调用；监督者仍检查旧截止，但不能在两种完成路径之间发出新续租。
	s.preparing = true
	s.prepareDone = make(chan struct{})
	oldDone, oldBusy := s.done, s.busy
	deadline := s.authorityStarted.Add(s.budget)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.preparing = false
		close(s.prepareDone)
		s.mu.Unlock()
	}()
	rpc, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if oldBusy {
		select {
		case <-oldDone:
		case <-rpc.Done():
			return nil, ErrLayoutContext
		}
	}
	s.mu.Lock()
	err = s.authorityErrorLocked(time.Now())
	if err == nil && rpc.Err() != nil {
		err = ErrLayoutContext
	}
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	s.beginCallLocked(rpc)
	s.mu.Unlock()
	defer s.endCall()
	return p.prepareFanoutRoot(rpc, request, func(result *FanoutRootPrepareResult, err error, sent bool) {
		known := err == nil && result != nil && result.description != nil && (result.description.Code == FanoutRootPreparePrepared || result.description.Code == FanoutRootPrepareAdopted)
		unknown := sent && err == ErrFanoutRootPrepareUnknown
		if !known && !unknown {
			return
		}
		// 准备回执改变完成路径，必须在任何诊断之前不可逆撤回普通权威；迟到ACK也只能交付持久事实。
		s.mu.Lock()
		s.fanoutTransferred, s.revoked = true, true
		s.fanoutUnknown = unknown
		s.fanoutPrepared = result
		s.mu.Unlock()
		if transferred != nil {
			transferred(unknown)
		}
	})
}

// PrepareFanoutRoot 业务作用：沿冻结Execution的原owner准备普通根移交，受管回调返回后拒绝新的控制调用。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用预算，受管调用还受原节点和业务取消约束。
// - snapshot：同一私有来源与完整运行参数的非空目标快照。
// 返回：原完整准备事实或固定错误；Fanout分片上下文拒绝递归创建。受管普通调用在持久移交或已发送Unknown后先关闭业务及普通完成出口，Handler和派生控制调用真实退出之前持续占用容量。
func (e *Execution) PrepareFanoutRoot(ctx context.Context, snapshot *ClusterSnapshot) (*FanoutRootPrepareResult, error) {
	if e == nil || e.state == nil {
		return nil, ErrExecution
	}
	// 分片的完成责任属于原Fanout，不能将其身份冒充普通根进入另一条移交路径。
	if e.state.fanoutOwner != nil {
		return nil, ErrFanoutRootPrepareRequest
	}
	if g := e.state.guard; g != nil {
		return g.prepareFanoutRoot(ctx, snapshot)
	}
	return (&RunAttempt{state: e.state.owner}).PrepareFanoutRoot(ctx, snapshot)
}
