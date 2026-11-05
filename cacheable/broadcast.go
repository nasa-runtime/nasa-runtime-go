package cacheable

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// invalidateChannel 是所有兼容节点共同使用的广播频道。
const invalidateChannel = "cacheable:invalidate"

var (
	ErrBroadcastBusy   = errors.New("global invalidation broadcast already owned")
	ErrBroadcastConfig = errors.New("invalid global invalidation broadcast configuration")
	ErrBroadcastClose  = errors.New("global invalidation broadcast close failed")
	broadcastGlobal    struct {
		sync.Mutex
		current *broadcastState
	}
)

// BroadcastConfig 为全局广播冻结发布和订阅两份独立容量及期限。
type BroadcastConfig struct {
	Publisher  InvalidationPublisherConfig
	Subscriber InvalidationSubscriberConfig
}

// BroadcastSnapshot 区分准备、连接观察、停止及真实排干，不代表远端缓存一致。
type BroadcastSnapshot struct {
	Preparing           bool
	Ready               bool
	Stopped             bool
	Drained             bool
	CloseFailed         bool
	RejectedUnavailable uint64
	Publisher           InvalidationPublisherSnapshot
	Subscriber          InvalidationSubscriberSnapshot
}

// BroadcastRuntime 独占一份全局广播及其 Redis 客户端；复制句柄共享同一关闭责任。
// 它只管理广播，不接管全局 L1 的加载、刷新或 CacheLayer 的客户端。
type BroadcastRuntime struct {
	state *broadcastState
}

type broadcastState struct {
	mu                  sync.Mutex
	client              *redis.Client
	connections         *invalidationConnections
	publisher           *InvalidationPublisher
	subscriber          *InvalidationSubscriber
	prepareCancel       context.CancelFunc
	prepared            chan struct{}
	done                chan struct{}
	shutdownOnce        sync.Once
	preparing           bool
	ready               bool
	stopped             bool
	drained             bool
	closeErr            error
	rejectedUnavailable uint64
}

// DefaultBroadcastConfig 业务作用：为全局入口组合有限发布与订阅配置。
// 参数说明: 无。
// 返回：与两个独立 owner 的默认容量和期限一致，不在此阶段建立连接。
func DefaultBroadcastConfig() BroadcastConfig {
	return BroadcastConfig{
		Publisher:  DefaultInvalidationPublisherConfig(),
		Subscriber: DefaultInvalidationSubscriberConfig(),
	}
}

// StartBroadcast 业务作用：独占全局广播槽位，确认真实订阅后开放有界发布，并返回资源 owner。
// 参数说明：
// - ctx：本次启动预算，不作为长期接收或已受理发布的寿命。
// - redisURL：专用单节点 Redis 地址；客户端禁用命令重试并启用 context I/O 期限。
// - config：冻结的发布与订阅配置，范围遵守两个独立 owner 的合同。
// 返回：成功后宿主持有可关闭句柄；已有 owner 时返回 ErrBroadcastBusy，失败先回收部分资源再允许重试，关闭失败则保留槽位。
func StartBroadcast(ctx context.Context, redisURL string, config BroadcastConfig) (runtime *BroadcastRuntime, err error) {
	if ctx == nil {
		return nil, ErrInvalidationContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, ErrBroadcastConfig
	}
	// 全局 owner 自己决定传输责任，URL 不能重新启用隐藏重放或取消 I/O 期限。
	options.MaxRetries = -1
	options.ContextTimeoutEnabled = true
	options.DialTimeout = config.Subscriber.ConnectTimeout
	options.ReadTimeout = config.Subscriber.SilenceTimeout
	options.WriteTimeout = config.Subscriber.ConnectTimeout
	prepare, cancel := context.WithCancel(ctx)
	s := &broadcastState{
		prepareCancel: cancel,
		prepared:      make(chan struct{}),
		done:          make(chan struct{}),
		preparing:     true,
	}
	broadcastGlobal.Lock()
	if broadcastGlobal.current != nil {
		broadcastGlobal.Unlock()
		cancel()
		return nil, ErrBroadcastBusy
	}
	// 准备中的槽位也可被关闭，避免停机忽略尚未确认的连接及其迟到结果。
	broadcastGlobal.current = s
	broadcastGlobal.Unlock()
	committed := false
	defer func() {
		cancel()
		s.mu.Lock()
		s.preparing = false
		close(s.prepared)
		s.mu.Unlock()
		if !committed {
			owner := &BroadcastRuntime{state: s}
			err = errors.Join(err, owner.Close(context.Background()))
		}
	}()
	client, connections := newInvalidationClient(options, 2)
	s.mu.Lock()
	s.client = client
	s.connections = connections
	s.mu.Unlock()
	publisher, err := NewInvalidationPublisher(client, config.Publisher)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.publisher = publisher
	s.mu.Unlock()
	subscriber, err := NewInvalidationSubscriber(prepare, client, config.Subscriber, invalidateGlobalLocal)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.subscriber = subscriber
	// 停止或启动预算耗尽优先于迟到成功；已建立资源仍由统一收尾持有。
	if s.stopped || prepare.Err() != nil {
		s.mu.Unlock()
		return nil, ErrInvalidationClosed
	}
	s.ready = true
	s.mu.Unlock()
	committed = true
	return &BroadcastRuntime{state: s}, nil
}

// InitBroadcast 业务作用：以默认容量安装全局广播，首次确认失败时明确返回错误。
// 参数说明：
// - redisURL：交给广播 owner 独占的连接地址。
// 返回：五秒启动预算内取得真实订阅确认才成功；重复装配拒绝，失败回收后可重新调用。
// 宿主通过 CloseBroadcast 收尾；需要实例句柄或自定义预算时使用 StartBroadcast。
func InitBroadcast(redisURL string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := StartBroadcast(ctx, redisURL, DefaultBroadcastConfig())
	return err
}

// invalidateGlobalLocal 业务作用：将已验证的广播应用于全局 L1，避免重新删 L2 或广播形成循环。
// 参数说明：
// - ctx：当前回调的原始期限。
// - message：精确 scene/key；不新增场景。
// 返回：已登记本地项删除后成功；期限耗尽不再进入删除，不提供旧 loader 回填屏障。
func invalidateGlobalLocal(ctx context.Context, message InvalidationMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	owner := currentCache()
	if owner == nil {
		return nil
	}
	return owner.ApplyInvalidation(ctx, message)
}

// TryPublish 业务作用：经本实例准入提交广播，旧句柄不能借用新实例的发布权。
// 参数说明：
// - message：待冻结的精确缓存身份。
// 返回：受理后取得可重复观察的票据；未就绪/停止或容量不足明确拒绝，不执行本地失效。
func (r *BroadcastRuntime) TryPublish(message InvalidationMessage) (*InvalidationTicket, error) {
	if r == nil || r.state == nil {
		return nil, ErrBroadcastConfig
	}
	s := r.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ready || s.stopped {
		s.rejectedUnavailable++
		return nil, ErrInvalidationClosed
	}
	return s.publisher.TryPublish(message)
}

// publishInvalidate 业务作用：让全局 Invalidate 使用当前 owner 的有限队列尽力通知其它节点。
// 参数说明：
// - scene：全局 L1 场景原文。
// - key：完整缓存 key 原文。
// 返回：无 owner 时仅保留本地失效；其它拒绝和发送结果由当前快照计数，不额外派生 goroutine。
func publishInvalidate(scene, key string) {
	broadcastGlobal.Lock()
	s := broadcastGlobal.current
	broadcastGlobal.Unlock()
	if s != nil {
		_, _ = (&BroadcastRuntime{state: s}).TryPublish(InvalidationMessage{
			Scene: scene,
			Key:   key,
		})
	}
}

// StopAdmission 业务作用：永久撤销本实例准入，取消准备与接收，并启动同一份持续排干。
// 参数说明: 无。
// 返回：不等待真实发送或回调；后续 Wait 负责观察，槽位直到资源收尾才可重新装配。
func (r *BroadcastRuntime) StopAdmission() {
	if r == nil || r.state == nil {
		return
	}
	s := r.state
	s.mu.Lock()
	s.stopped = true
	s.ready = false
	publisher, subscriber := s.publisher, s.subscriber
	s.mu.Unlock()
	s.prepareCancel()
	if publisher != nil {
		publisher.StopAdmission()
	}
	if subscriber != nil {
		subscriber.StopAdmission()
	}
	s.shutdownOnce.Do(func() {
		go s.shutdown()
	})
}

// shutdown 业务作用：等待准备移交及两个 owner 真实退出，最后关闭唯一拥有的 Redis 客户端。
// 参数说明: 无。
// 返回：保留关闭结果，仅关闭成功才释放原实例槽位；未知关闭不允许叠加新的全局资源。
func (s *broadcastState) shutdown() {
	<-s.prepared
	s.mu.Lock()
	publisher, subscriber, client, connections := s.publisher, s.subscriber, s.client, s.connections
	s.mu.Unlock()
	// 准备期间的停止可能早于 owner 创建；移交完成后再封闭所有迟到资源。
	if publisher != nil {
		publisher.StopAdmission()
	}
	if subscriber != nil {
		subscriber.StopAdmission()
	}
	var closeErr error
	if subscriber != nil {
		closeErr = errors.Join(closeErr, subscriber.Wait(context.Background()))
	}
	if publisher != nil {
		closeErr = errors.Join(closeErr, publisher.Wait(context.Background()))
	}
	// 连接仍被未确认发送或回调持有时不能提前关闭，否则会丢失实际责任的收尾证据。
	if client != nil {
		closeErr = errors.Join(closeErr, client.Close())
	}
	if connections != nil {
		closeErr = errors.Join(closeErr, connections.close())
	}
	if closeErr != nil {
		closeErr = errors.Join(ErrBroadcastClose, closeErr)
	}
	s.mu.Lock()
	s.closeErr = closeErr
	s.drained = true
	s.mu.Unlock()
	broadcastGlobal.Lock()
	// 关闭失败不能证明旧资源已退出，继续占住槽位，避免新旧实例叠加所有权。
	if closeErr == nil && broadcastGlobal.current == s {
		broadcastGlobal.current = nil
	}
	broadcastGlobal.Unlock()
	close(s.done)
}

// Wait 业务作用：重复观察本实例准备、订阅、发布及客户端的共同收尾。
// 参数说明：
// - ctx：本次等待预算，不取消后台排干。
// 返回：真实关闭完成后返回保留结果；超时返回 context 错误，旧句柄不会转向新实例。
func (r *BroadcastRuntime) Wait(ctx context.Context) error {
	if r == nil || r.state == nil {
		return ErrBroadcastConfig
	}
	if ctx == nil {
		return ErrInvalidationContext
	}
	select {
	case <-r.state.done:
	default:
		select {
		case <-r.state.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	return r.state.closeErr
}

// Close 业务作用：停止本实例并等待持续收尾，不撤销后来安装的其它实例。
// 参数说明：
// - ctx：本次观察预算。
// 返回：实际资源关闭成功后返回 nil；本次等待超时可以再次调用。
func (r *BroadcastRuntime) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidationContext
	}
	r.StopAdmission()
	return r.Wait(ctx)
}

// Snapshot 业务作用：汇总本实例的启动、有限容量、当前连接证据及关闭状态。
// 参数说明: 无。
// 返回：Ready 必须同时拥有开放准入和未过期订阅证据；分项取样不构成跨 owner 原子快照。
func (r *BroadcastRuntime) Snapshot() BroadcastSnapshot {
	if r == nil || r.state == nil {
		return BroadcastSnapshot{
			Stopped: true,
			Drained: true,
		}
	}
	s := r.state
	s.mu.Lock()
	snapshot := BroadcastSnapshot{
		Preparing:           s.preparing,
		Ready:               s.ready && !s.stopped,
		Stopped:             s.stopped,
		Drained:             s.drained,
		CloseFailed:         s.closeErr != nil,
		RejectedUnavailable: s.rejectedUnavailable,
	}
	publisher, subscriber := s.publisher, s.subscriber
	s.mu.Unlock()
	if publisher != nil {
		snapshot.Publisher = publisher.Snapshot()
	}
	if subscriber != nil {
		snapshot.Subscriber = subscriber.Snapshot()
	}
	snapshot.Ready = snapshot.Ready && snapshot.Subscriber.Subscribed
	return snapshot
}

// GlobalBroadcastSnapshot 业务作用：观察当前全局广播，包括尚未完成的准备或关闭。
// 参数说明: 无。
// 返回：存在当前 owner 时返回其快照与 true；无 owner 时返回零值与 false，不证明 L1 已清空。
func GlobalBroadcastSnapshot() (BroadcastSnapshot, bool) {
	broadcastGlobal.Lock()
	s := broadcastGlobal.current
	broadcastGlobal.Unlock()
	if s == nil {
		return BroadcastSnapshot{}, false
	}
	return (&BroadcastRuntime{state: s}).Snapshot(), true
}

// CloseBroadcast 业务作用：停止调用时观察到的全局广播，兼容只使用 InitBroadcast 的宿主。
// 参数说明：
// - ctx：本次等待预算。
// 返回：没有 owner 时成功；否则等待该实例真实关闭，超时不放弃责任，不关闭之后的实例。
func CloseBroadcast(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidationContext
	}
	broadcastGlobal.Lock()
	s := broadcastGlobal.current
	broadcastGlobal.Unlock()
	if s == nil {
		return nil
	}
	return (&BroadcastRuntime{state: s}).Close(ctx)
}
