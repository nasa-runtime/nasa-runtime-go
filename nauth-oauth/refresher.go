package oauth

import (
	"context"
	"errors"
	"sync"
	"time"

	"nasa/nalog"
)

var (
	ErrKeyRefresherInvalid  = errors.New("oauth: invalid key refresher")
	ErrKeyRefresherStarted  = errors.New("oauth: key refresher already started")
	ErrKeyRefresherStopped  = errors.New("oauth: key refresher stopped")
	ErrKeyRefresherNotReady = errors.New("oauth: key refresher not ready")
	ErrKeyRefresherAborted  = errors.New("oauth: key refresher task exited abnormally")
	ErrKeyRefresherClose    = errors.New("oauth: key refresher close failed")
	keyRefresherPlanFault   nalog.EventGate
)

type KeyRefresherOptions struct {
	Source          RemoteKeySourceOptions
	RefreshInterval time.Duration
	MaxAge          time.Duration
}

// KeyRefresher 独占一个固定来源和串行刷新任务，对外仅交付有期校验器与观察快照。
type KeyRefresher struct {
	state *keyRefresherState
}

type keyRefresherState struct {
	mu         sync.Mutex
	source     *remoteKeySourceState
	interval   time.Duration
	maxAge     time.Duration
	lifetime   context.Context
	cancel     context.CancelFunc
	registry   *freshKeyRegistryState
	started    bool
	starting   bool
	loop       bool
	closing    bool
	announcing bool
	announced  bool
	finalizing bool
	closed     bool
	closeErr   error
	successes  uint64
	failures   uint64
	fault      nalog.EventGate
	done       chan struct{}
}

type KeyRefresherSnapshot struct {
	OwnerID            uint64
	Starting           bool
	Running            bool
	Stopping           bool
	Closed             bool
	CloseFailed        bool
	SuccessfulReceipts uint64
	FailedReceipts     uint64
	Freshness          KeyFreshnessSnapshot
	Source             RemoteKeySourceSnapshot
}

// DefaultKeyRefresherOptions 业务作用：提供有界串行取钥与原取得证据期限的显式默认声明。
// 参数说明: 无。
// 返回：固定来源默认预算、30秒轮次间隔与1小时新鲜度，URL仍须由宿主填写，不执行首拉。
func DefaultKeyRefresherOptions() KeyRefresherOptions {
	return KeyRefresherOptions{
		Source:          DefaultRemoteKeySourceOptions(),
		RefreshInterval: 30 * time.Second,
		MaxAge:          time.Hour,
	}
}

// NewKeyRefresher 业务作用：冻结固定来源与串行刷新策略，独占其实际网络及后续有期信任责任。
// 参数说明：
// - options：正间隔与更大的正MaxAge，均最多365天；Source实际并发必须为1，不接受外部fetch回调。
// 返回：未启动owner；构造不联网，须Start首拉后才能取得Verifier，所有退出分支仍须Wait排干。
func NewKeyRefresher(options KeyRefresherOptions) (owner *KeyRefresher, err error) {
	defer func() {
		observeRefresherPlan(owner != nil && err == nil)
	}()
	if err := ValidateKeyRefresherOptions(options); err != nil {
		return nil, err
	}
	state := &keyRefresherState{
		interval: options.RefreshInterval,
		maxAge:   options.MaxAge,
		done:     make(chan struct{}),
	}
	source, err := NewRemoteKeySource(options.Source)
	if err != nil {
		return nil, ErrKeyRefresherInvalid
	}
	state.source = source.state
	state.lifetime, state.cancel = context.WithCancel(context.Background())
	remoteLogger.Info("key refresher prepared", "operation", "key_refresher_ready", "owner_id", state.source.id)
	return &KeyRefresher{state: state}, nil
}

// ValidateKeyRefresherOptions 业务作用：让应用装配在取得owner之前完整检查固定刷新及来源合同。
// 参数说明：
// - options：显式间隔、新鲜度与原固定来源，不能并发改写。
// 返回：声明完整时nil；不创建客户端、复制CA池、执行日志或启动任务，不证明远端可用。
func ValidateKeyRefresherOptions(options KeyRefresherOptions) error {
	if options.RefreshInterval <= 0 || options.RefreshInterval > MaxRemoteTimeout || options.MaxAge <= options.RefreshInterval || options.MaxAge > MaxRemoteTimeout || options.Source.MaxInFlight != 1 {
		return ErrKeyRefresherInvalid
	}
	if _, err := validateRemoteSourceOptions(options.Source, MaxJWKSBytes); err != nil {
		return ErrKeyRefresherInvalid
	}
	return nil
}

// Start 业务作用：单次首拉完整且仍新鲜的原响应，初始化信任域后才开放校验器并启动唯一串行循环。
// 参数说明：
// - ctx：首拉及启动观测预算，使用与Source较早期限，值不传入网络或长期任务。
// 返回：原同代首拉发布成功才nil；失败永久停止owner并启动实际清理，重复Start不能重绑或重启。
func (r *KeyRefresher) Start(ctx context.Context) (err error) {
	if r == nil || r.state == nil || ctx == nil {
		return ErrKeyRefresherInvalid
	}
	state := r.state
	state.mu.Lock()
	if state.closing || state.started {
		err := ErrKeyRefresherStarted
		if state.closing {
			err = ErrKeyRefresherStopped
		}
		state.mu.Unlock()
		return err
	}
	// 先登记唯一实际启动责任，后续context和日志回调不能让Wait跨过尚未退出的首拉。
	state.started, state.starting = true, true
	state.mu.Unlock()
	normal := false
	defer func() {
		defer state.finishStart()
		if !normal {
			err = ErrKeyRefresherAborted
			state.mu.Lock()
			if state.closeErr == nil {
				state.closeErr = ErrKeyRefresherAborted
			}
			state.mu.Unlock()
		}
		if err != nil {
			state.stop()
			state.mu.Lock()
			state.failures = remoteCount(state.failures)
			state.mu.Unlock()
			state.beginClose()
		}
	}()
	err = state.start(ctx)
	if err != nil {
		state.stop()
		remoteLogger.Warn("key refresher initial receipt rejected", "operation", "key_refresher_start_rejected", "owner_id", state.source.id)
	}
	normal = true
	return err
}

// start 业务作用：在已登记的唯一启动责任内绑定父预算与owner停止，取得完整首份资格后原子发布。
// 参数说明：
// - ctx：调用方首拉预算；仅读取其取消与期限，不将其值延续到长期任务。
// 返回：启动观测及完整资格仍有效且原owner未停止才成功；失败不开放校验器。
func (state *keyRefresherState) start(ctx context.Context) error {
	if ctx.Err() != nil {
		return remoteParentError(ctx)
	}
	deadline := time.Now().Add(state.source.timeout)
	if limit, exists := ctx.Deadline(); exists && limit.Before(deadline) {
		deadline = limit
	}
	parentDone := ctx.Done()
	startup, cancel := context.WithDeadline(context.Background(), deadline)
	bridgeDone := make(chan struct{})
	go func() {
		defer close(bridgeDone)
		select {
		case <-parentDone:
			cancel()
		case <-state.lifetime.Done():
			cancel()
		case <-startup.Done():
		}
	}()
	defer func() {
		cancel()
		<-bridgeDone
	}()
	source := RemoteKeySource{state: state.source}
	initial, err := source.Fetch(startup)
	if err != nil {
		return err
	}
	registry, err := NewFreshKeyRegistry(initial, state.maxAge)
	if err != nil {
		return err
	}
	remoteLogger.Info("key refresher initial receipt validated", "operation", "key_refresher_start", "owner_id", state.source.id)
	if err := remoteCallError(startup); err != nil {
		return err
	}
	// 原owner仍开放且原预算仍有效才能发布首拉，停止或迟到结果不能形成半完成的启动状态。
	state.mu.Lock()
	if state.closing {
		state.mu.Unlock()
		return ErrKeyRefresherStopped
	}
	if err := remoteCallError(startup); err != nil {
		state.mu.Unlock()
		return err
	}
	select {
	case <-parentDone:
		state.mu.Unlock()
		return context.Canceled
	default:
	}
	if _, err := registry.state.acquire(); err != nil {
		state.mu.Unlock()
		return err
	}
	// 首份完整资格先发布，再登记循环责任；停止与本次交付共用门禁，不会生成孤立后台任务。
	state.registry, state.loop = registry.state, true
	state.successes = remoteCount(state.successes)
	state.mu.Unlock()
	go state.run()
	return nil
}

// Verifier 业务作用：只在原owner首拉成功且未停止时交付原有期域校验器，不转交轮换或来源关闭权。
// 参数说明：
// - policy：原issuer、audience、单项RS256和token时间容差，不改变固定JWKS来源。
// 返回：每次实际验签执行原取得证据门禁的校验器；未就绪、陈旧或停止拒绝，不补建静态计划。
func (r *KeyRefresher) Verifier(policy TokenPolicy) (*Verifier, error) {
	if r == nil || r.state == nil {
		return nil, ErrKeyRefresherInvalid
	}
	state := r.state
	state.mu.Lock()
	registry, closing := state.registry, state.closing
	state.mu.Unlock()
	if closing {
		return nil, ErrKeyRefresherStopped
	}
	if registry == nil {
		return nil, ErrKeyRefresherNotReady
	}
	return (&FreshKeyRegistry{state: registry}).Verifier(policy)
}

// Snapshot 业务作用：观察原刷新任务与来源的实际责任，以及当前完整新鲜度帧，不授予未来业务资格。
// 参数说明: 无。
// 返回：任务账目、同帧Freshness与原Source独立快照；这些部分不承诺同一个全局原子时刻，零值拒绝。
func (r *KeyRefresher) Snapshot() (KeyRefresherSnapshot, error) {
	if r == nil || r.state == nil {
		return KeyRefresherSnapshot{}, ErrKeyRefresherInvalid
	}
	state := r.state
	state.mu.Lock()
	view := KeyRefresherSnapshot{
		OwnerID:            state.source.id,
		Starting:           state.starting,
		Running:            state.loop && !state.closing,
		Stopping:           state.closing,
		Closed:             state.closed,
		CloseFailed:        state.closeErr != nil,
		SuccessfulReceipts: state.successes,
		FailedReceipts:     state.failures,
	}
	registry := state.registry
	state.mu.Unlock()
	view.Source, _ = (&RemoteKeySource{state: state.source}).Snapshot()
	view.CloseFailed = view.CloseFailed || view.Source.CloseFailed
	if registry != nil {
		view.Freshness, _ = (&FreshKeyRegistry{state: registry}).Snapshot()
	}
	return view, nil
}
