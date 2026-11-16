package job

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	ErrRunAttempt            = errors.New("nadis/job: run attempt owner rejected")
	ErrRunAttemptStarted     = errors.New("nadis/job: run attempt already started")
	ErrRunAttemptBusy        = errors.New("nadis/job: run attempt call still running")
	ErrRunAttemptInactive    = errors.New("nadis/job: run attempt has no local authority")
	ErrRunAttemptStopped     = errors.New("nadis/job: run attempt permanently revoked")
	ErrRunAttemptExpired     = errors.New("nadis/job: run attempt local authority expired")
	ErrRunAttemptCancelled   = errors.New("nadis/job: run attempt cancellation requested")
	ErrRunAttemptTransferred = errors.New("nadis/job: run attempt transferred to fanout")
	ErrRunAttemptPreparing   = errors.New("nadis/job: run attempt preparing fanout")
)

type RunAttempt struct {
	state *runAttemptState
}

type runAttemptState struct {
	mu                sync.Mutex
	profile           *runtimeProfileState
	request           *runStartRequestState
	started           bool
	busy              bool
	done              chan struct{}
	callContext       context.Context
	revoked           bool
	expired           bool
	cancelled         bool
	authorityStarted  time.Time
	budget            time.Duration
	attempt           int32
	token             int64
	events            [8]nalog.EventGate
	execution         *executionState
	managedRenewal    bool
	preparing         bool
	prepareDone       chan struct{}
	fanoutTransferred bool
	fanoutUnknown     bool
	fanoutPrepared    *FanoutRootPrepareResult
}

// NewRunAttempt 业务作用：为原普通领取请求建立单次本地attempt责任，后续只采用该owner真实调用得到的持久租约证据。
// 参数说明：
// - request：本profile原私有Keyspace和完整运行参数的普通领取请求，不能从公开描述重建。
// 返回：尚无执行权的独立owner；非法来源或请求整体拒绝且无Redis调用。不创建全进程Run去重表、不借用Handler容量或启动自动循环。
func (p *RuntimeProfile) NewRunAttempt(request *RunStartRequest) (*RunAttempt, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.declaration.keyspace != s.layout.keyspace || request.state.config != s.description.Config {
		return nil, ErrRunAttempt
	}
	return &RunAttempt{state: &runAttemptState{
		profile: s,
		request: request.state,
	}}, nil
}

// Start 业务作用：仅一次领取原普通Run，并从调用前单调起点折算保守本地窗口，持久ACK与本地可执行性分别交付。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；实际命令和日志退出前保留本owner在途责任。
// 返回：原完整领取回执及错误；已知未领取、Unknown或本地已失权均不开放窗口。完整ACK可与本地过期、取消或撤权错误同时返回，不自动重发或执行Handler。
func (a *RunAttempt) Start(ctx context.Context) (result *RunStartResult, err error) {
	if a == nil || a.state == nil {
		return nil, ErrRunAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := a.state
	s.mu.Lock()
	if s.busy {
		s.mu.Unlock()
		s.observeAttempt(3)
		return nil, ErrRunAttemptBusy
	}
	if s.revoked {
		err = s.authorityErrorLocked(time.Now())
		s.mu.Unlock()
		return nil, err
	}
	if s.started {
		s.mu.Unlock()
		return nil, ErrRunAttemptStarted
	}
	s.started = true
	started := s.beginCallLocked(ctx)
	s.mu.Unlock()
	defer s.endCall()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.revokeAttempt(false)
			s.observeAttempt(6)
			result, err = nil, ErrRunAttemptStopped
		}
	}()
	s.observeAttemptRecovery(3)
	p := &RuntimeProfile{state: s.profile}
	request := &RunStartRequest{state: s.request}
	if s.request.declaration.definition.description.Concurrency == ConcurrencyParallel {
		result, err = p.StartParallelRun(ctx, request)
	} else {
		result, err = p.StartSerialRun(ctx, request)
	}
	if err != nil {
		s.revokeAttempt(false)
	} else {
		view := result.description
		s.mu.Lock()
		s.attempt, s.token = view.Attempt, view.AttemptToken
		s.mu.Unlock()
		err = s.adoptAttemptLease(started, view.RedisNow, view.LeaseUntil, true, false)
		if err == nil {
			s.observeAttempt(0)
		}
	}
	if err == nil {
		err = a.checkAfterCall(ctx)
	}
	completed = true
	return result, err
}

// Renew 业务作用：仅为仍处保守窗口的原attempt续租，旧窗口或新证据已耗尽时永久撤权，不用迟到成功重新开门。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用，不能提前归还仍在运行的命令及日志责任。
// 返回：原完整续租回执及错误；准备预约以ErrRunAttemptPreparing暂停发送，已移交以ErrRunAttemptTransferred拒绝。取消信号立即关门，命令、确认或解码失败不延长窗口，本地拒绝与完整持久ACK可同时交付，不隐式完成Run。
func (a *RunAttempt) Renew(ctx context.Context) (result *RunRenewResult, err error) {
	if a == nil || a.state == nil {
		return nil, ErrRunAttempt
	}
	s := a.state
	s.mu.Lock()
	if s.preparing {
		s.mu.Unlock()
		return nil, ErrRunAttemptPreparing
	}
	if s.busy {
		s.mu.Unlock()
		s.observeAttempt(3)
		return nil, ErrRunAttemptBusy
	}
	err = s.authorityErrorLocked(time.Now())
	if err != nil {
		s.mu.Unlock()
		if err == ErrRunAttemptExpired {
			s.observeAttempt(2)
		}
		return nil, err
	}
	started := s.beginCallLocked(ctx)
	token := s.token
	s.mu.Unlock()
	defer s.endCall()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.revokeAttempt(false)
			s.observeAttempt(6)
			result, err = nil, ErrRunAttemptStopped
		}
	}()
	s.observeAttemptRecovery(3)
	p := &RuntimeProfile{state: s.profile}
	request, inputErr := p.NewRunRenewRequest(&ExecutorDeclaration{state: s.request.declaration}, s.request.description.RunID, token)
	if inputErr != nil {
		err = inputErr
	} else {
		if s.managedRenewal {
			result, err = p.renewRun(ctx, request, s)
		} else {
			result, err = p.RenewRun(ctx, request)
		}
	}
	if err != nil {
		// 续租失败没有新的持权证据；先永久关门，调用方仍保留原持久回执或Unknown责任。
		s.revokeAttempt(false)
	} else {
		view := result.description
		err = s.adoptAttemptLease(started, view.RedisNow, view.LeaseUntil, false, view.CancellationRequested)
		if err == nil {
			s.observeAttempt(1)
		}
	}
	if err == nil {
		err = a.checkAfterCall(ctx)
	}
	completed = true
	return result, err
}

// beginCallLocked 业务作用：在任何确认、排队及网络等待之前固定单调起点，并保留一个真实在途调用。
// 参数说明：
// - ctx：实际调用原上下文，安全点同时观察它的取消，不创建额外监视协程。
// 返回：不可由调用方替换的单调起点；调用方持锁且已排除并发调用，done只在最终日志结束后关闭。
func (s *runAttemptState) beginCallLocked(ctx context.Context) time.Time {
	s.busy = true
	s.done = make(chan struct{})
	s.callContext = ctx
	return time.Now()
}

// endCall 业务作用：在实际调用及终态日志退出后解除本owner在途责任，让等待者观察真实完成。
// 参数说明: 无。
// 返回：无；不恢复执行权、不关闭借用Redis客户端，也不代表Handler退出。
func (s *runAttemptState) endCall() {
	s.mu.Lock()
	s.busy = false
	s.callContext = nil
	close(s.done)
	s.mu.Unlock()
}

// checkAfterCall 业务作用：在全部输出返回后再次验证取消和单调窗口，避免阻塞日志交付已失效的本地成功。
// 参数说明：
// - ctx：本次实际调用的原上下文。
// 返回：当前安全点可用时nil；取消先永久撤权，过期或显式撤权保留原错误，完整持久回执不丢弃。
func (a *RunAttempt) checkAfterCall(ctx context.Context) error {
	if ctx.Err() != nil {
		a.state.revokeAttempt(false)
	}
	return a.Checkpoint()
}
