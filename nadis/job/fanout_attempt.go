package job

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	ErrFanoutAttempt           = errors.New("nadis/job: fanout attempt owner rejected")
	ErrFanoutAttemptStarted    = errors.New("nadis/job: fanout attempt already started")
	ErrFanoutAttemptBusy       = errors.New("nadis/job: fanout attempt call still running")
	ErrFanoutAttemptInactive   = errors.New("nadis/job: fanout attempt has no local authority")
	ErrFanoutAttemptStopped    = errors.New("nadis/job: fanout attempt permanently revoked")
	ErrFanoutAttemptExpired    = errors.New("nadis/job: fanout attempt local authority expired")
	ErrFanoutAttemptCancelled  = errors.New("nadis/job: fanout attempt cancellation requested")
	ErrFanoutAttemptCompletion = errors.New("nadis/job: fanout attempt completion already requested")
)

type FanoutAttempt struct {
	state *fanoutAttemptState
}
type fanoutAttemptState struct {
	native              *nativeInitialDeliveryObservation
	mu                  sync.Mutex
	catalog             *fanoutHandlerCatalogState
	profile             *runtimeProfileState
	request             *fanoutStartRequestState
	started             bool
	busy                bool
	renewing            bool
	done                chan struct{}
	callContext         context.Context
	revoked             bool
	completionBlocked   bool
	completionRequested bool
	completionConfirmed bool
	completionUnknown   bool
	completionIntent    *fanoutFinishPendingKey
	expired             bool
	cancelled           bool
	authorityStarted    time.Time
	budget              time.Duration
	attempt             int32
	token               int64
	leaseUntil          int64
	startedAt           int64
	execution           *executionState
	events              [9]nalog.EventGate
	executionEvents     [16]nalog.EventGate
}

// NewFanoutAttempt 业务作用：为本catalog原领取链建立单次本地持权责任，历史数据和纯构造不能开放业务安全点。
// 参数说明：
// - request：本catalog精确原FANOUT_ONLY声明及同私有来源、完整配置形成的冻结领取请求。
// 返回：没有窗口的独立owner；空catalog或外来请求拒绝，无Redis、时钟、permit或Handler调用。不建立全局去重表，宿主须管理同一物理分片的执行域。
func (c *FanoutHandlerCatalog) NewFanoutAttempt(request *FanoutStartRequest) (*FanoutAttempt, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{
		state: c.state,
	}
	if _, err := c.ResolveStartRequest(request); err != nil {
		return nil, ErrFanoutAttempt
	}
	return &FanoutAttempt{
		state: &fanoutAttemptState{
			catalog: c.state,
			profile: c.state.profile,
			request: request.state,
		},
	}, nil
}

// Start 业务作用：仅一次领取原Fanout分片，并从调用前单调起点折算保守本地窗口，持久ACK与本地可执行性分别交付。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总调用；实际命令和日志退出前保留本owner在途责任。
// 返回：原完整领取回执及错误；已知未领取、Unknown或本地已失权均不开放窗口。完整ACK可与本地过期、取消或撤权错误同时返回，不自动重发或执行Handler。
func (a *FanoutAttempt) Start(ctx context.Context) (result *FanoutStartResult, err error) {
	if a == nil || a.state == nil {
		return nil, ErrFanoutAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, fanoutSignalPreflightError(ctx, err)
	}
	a = &FanoutAttempt{
		state: a.state,
	}
	s := a.state
	s.mu.Lock()
	if s.busy {
		s.mu.Unlock()
		s.observeFanoutAttempt(2)
		return nil, ErrFanoutAttemptBusy
	}
	if s.revoked {
		err = s.fanoutAuthorityErrorLocked(time.Now())
		s.mu.Unlock()
		return nil, err
	}
	if s.started {
		s.mu.Unlock()
		return nil, ErrFanoutAttemptStarted
	}
	s.started = true
	started := s.beginFanoutCallLocked(ctx)
	s.mu.Unlock()
	defer s.endFanoutCall()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			protectFanoutHandlerUnsettled(ctx, false)
			s.revokeFanoutAttempt(false)
			s.observeFanoutAttempt(5)
			result, err = nil, ErrFanoutAttemptStopped
		}
	}()
	c := &FanoutHandlerCatalog{
		state: s.catalog,
	}
	request := &FanoutStartRequest{
		state: s.request,
	}
	// 新持有者将用回执开放业务安全点，须让同槽脚本核实开窗资格，历史观察本身只证明持久状态。
	result, err = c.start(ctx, request, fanoutLocalClaim)
	if err != nil {
		s.revokeFanoutAttempt(false)
	} else {
		view := result.description
		s.mu.Lock()
		s.native = result.native
		s.attempt, s.token = view.Attempt, view.AttemptToken
		s.leaseUntil, s.startedAt = view.LeaseUntil, view.StartedAt
		s.mu.Unlock()
		err = s.adoptFanoutLease(started, result)
		if err == nil {
			s.observeFanoutAttempt(0)
		}
	}
	if err == nil {
		err = a.checkFanoutAfterCall(ctx)
	}
	completed = true
	return result, err
}

// beginFanoutCallLocked 业务作用：在任何确认、排队及网络等待之前固定单调起点，并保留一个真实在途调用。
// 参数说明：
// - ctx：实际调用原上下文，安全点同时观察它的取消，不创建额外监视协程。
// 返回：不可由调用方替换的单调起点；调用方持锁且已排除并发调用，done只在最终日志结束后关闭。
func (s *fanoutAttemptState) beginFanoutCallLocked(ctx context.Context) time.Time {
	s.busy = true
	s.done = make(chan struct{})
	s.callContext = ctx
	return time.Now()
}

// endFanoutCall 业务作用：在实际调用及终态日志退出后解除本owner在途责任，让等待者观察真实完成。
// 参数说明: 无。
// 返回：无；不恢复执行权、不关闭借用Redis客户端，也不代表Handler退出。
func (s *fanoutAttemptState) endFanoutCall() {
	s.mu.Lock()
	s.busy = false
	s.renewing = false
	s.callContext = nil
	close(s.done)
	s.mu.Unlock()
}

// checkFanoutAfterCall 业务作用：在全部输出返回后再次验证取消和单调窗口，避免阻塞日志交付已失效的本地成功。
// 参数说明：
// - ctx：本次实际调用的原上下文。
// 返回：当前安全点可用时nil；取消先永久撤权，过期或显式撤权保留原错误，完整持久回执不丢弃。
func (a *FanoutAttempt) checkFanoutAfterCall(ctx context.Context) error {
	if ctx.Err() != nil {
		a.state.revokeFanoutAttempt(false)
	}
	s := a.state
	s.mu.Lock()
	err := s.fanoutAuthorityErrorLocked(time.Now())
	s.mu.Unlock()
	if err != nil {
		protectFanoutHandlerUnsettled(ctx, false)
	}
	if err == ErrFanoutAttemptExpired {
		s.observeFanoutAttempt(1)
	} else if err == ErrFanoutAttemptStopped {
		s.observeFanoutAttempt(3)
	}
	return err
}
