package napp

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

const MaxConfigSubscribers = 4096

var ErrConfigStoreInvalid = errors.New("napp: invalid configuration store request")
var ErrConfigStoreClosed = errors.New("napp: configuration publication closed")
var ErrConfigVersionStale = errors.New("napp: configuration version has advanced")
var ErrConfigVersionExhausted = errors.New("napp: configuration version sequence exhausted")
var ErrConfigSubscriptionCapacity = errors.New("napp: configuration subscription capacity exceeded")
var ErrConfigSubscriptionExhausted = errors.New("napp: configuration subscription identity exhausted")

// ConfigStoreOptions 固定最新值订阅的容量，不从配置正文扩大。
type ConfigStoreOptions struct {
	// Subscribers 零值采用64，正值最多4096；关闭订阅后归还名额。
	Subscribers int
}

// ConfigStore 原子保存完整期望视图并串行创建订阅，使用后不可复制。
// 不读取来源或创建后台任务；Publish只交换视图，ApplyPrepared可借用宿主已准备目标完成同步安装。
type ConfigStore struct {
	current          atomic.Pointer[ConfigView]
	mu               sync.Mutex
	id               uint64
	limit            int
	closed           bool
	nextSubscription uint64
	subscribers      map[uint64]*ConfigSubscription
	faults           [2][8]nalog.EventGate
	applyFaults      [12]nalog.EventGate
}

// ConfigStoreReport 提供当前发布状态与有限订阅规模，不代表组件实际生效或所有调用已返回。
type ConfigStoreReport struct {
	OwnerID     uint64
	Version     uint64
	Subscribers int
	Closed      bool
}

// ConfigSubscription 保存最新视图与单槽提示，不保留逐版本历史，也不作为组件应用回执。
// 使用后不可复制；Close 释放名额，Done 结束后仍可读取最后一份完整视图。
type ConfigSubscription struct {
	store   *ConfigStore
	id      uint64
	current atomic.Pointer[ConfigView]
	wake    chan struct{}
	done    chan struct{}
}

// validStoredView 业务作用：只允许完整构造的快照及状态表进入发布槽。
// 参数说明：
// - view：只读候选视图，不重新验证宿主提供的安装事实。
// 返回：视图及快照均已初始化时为true，零值对象不取得发布资格。
func validStoredView(view *ConfigView) bool {
	return view != nil && view.snapshot != nil && view.snapshot.version != 0 && view.snapshot.resolution != nil && view.statuses != nil
}

// NewConfigStore 业务作用：以同一完整初值建立原子读取槽和固定容量订阅目录。
// 参数说明：
// - initial：宿主准备完成的视图，保留其正版本，不强制从1开始。
// - options：宿主固定订阅容量，零值为64，非法额度拒绝。
// 返回：独立发布实例，已绑定材料须仍可用且与配置同代；不安装组件、不发初始更新通知、不接管材料销毁或启动任务。
func NewConfigStore(initial *ConfigView, options ConfigStoreOptions) (*ConfigStore, error) {
	if !validStoredView(initial) || options.Subscribers < 0 || options.Subscribers > MaxConfigSubscribers {
		observeConfigStoreInvalid()
		return nil, ErrConfigStoreInvalid
	}
	// 初值的材料绑定不能已经失效，否则新读者一进入发布槽就会取得不可用的凭据代。
	if err := checkConfigSecretPublication(nil, initial.snapshot); err != nil {
		observeConfigStoreInvalid()
		return nil, err
	}
	if options.Subscribers == 0 {
		options.Subscribers = 64
	}
	store := &ConfigStore{
		id:          applicationSequence.Add(1),
		limit:       options.Subscribers,
		subscribers: make(map[uint64]*ConfigSubscription),
	}
	store.current.Store(initial)
	store.observeConfigStore(0, true, nil, 0)
	return store, nil
}

// Load 业务作用：一次原子读取完整配置视图，便于跨多个字段或等待固定同代值与状态。
// 参数说明: 无。
// 返回：不可变视图；nil 或未初始化实例返回nil，关闭后保留最后视图，不代表新发布仍可用。
func (s *ConfigStore) Load() *ConfigView {
	if s == nil {
		return nil
	}
	return s.current.Load()
}

// Publish 业务作用：复核期望版本后一次替换完整视图，再向有限订阅者发出合并提示。
// 参数说明：
// - ctx：进入同步发布之前的取消和期限；开始同步提交后不再中断。
// - expected：宿主准备候选时取得的当前版本，必须仍与发布槽一致。
// - next：完整新视图，版本必须恰为expected加1；宿主事先完成来源复验和所有适用的安装资格。
// 返回：成功时整份视图已可见；过期、关闭、无效、材料失效或绑定被遗漏时不发布，不执行资源安装、材料销毁或自动判断同值。
func (s *ConfigStore) Publish(ctx context.Context, expected uint64, next *ConfigView) (err error) {
	if s == nil {
		observeConfigStoreInvalid()
		return ErrConfigStoreInvalid
	}
	completed := false
	defer func() {
		s.observeConfigStore(0, completed, err, next.Snapshot().Version())
	}()
	if ctx == nil || s.Load() == nil || !validStoredView(next) || expected == 0 {
		return ErrConfigStoreInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if expected == math.MaxUint64 {
		return ErrConfigVersionExhausted
	}
	if next.snapshot.version != expected+1 {
		return ErrConfigStoreInvalid
	}
	// 同步提交不再受后来取消影响；控制锁内仅裁决资格、交换指针并发出非阻塞提示。
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrConfigStoreClosed
	}
	if s.current.Load().snapshot.version != expected {
		return ErrConfigVersionStale
	}
	// 与版本资格在同一门禁内复核材料，不能把已绑定的发布链隐式降为没有材料准备的视图。
	if err := checkConfigSecretPublication(s.current.Load().snapshot, next.snapshot); err != nil {
		return err
	}
	// 先公开完整读取槽再更新订阅；新订阅共用同一门禁，不会取得已经落后的初值。
	s.publishConfigLocked(next)
	completed = true
	return nil
}

// Subscribe 业务作用：在发布门禁内建立从当前完整视图开始的有界最新值订阅。
// 参数说明: 无。
// 返回：初始Load不落后于订阅创建时已提交的读取槽，Wake初始为空；关闭、容量或身份耗尽时无新订阅。
func (s *ConfigStore) Subscribe() (result *ConfigSubscription, err error) {
	if s == nil {
		observeConfigStoreInvalid()
		return nil, ErrConfigStoreInvalid
	}
	defer func() {
		id := uint64(0)
		if result != nil {
			id = result.id
		}
		s.observeConfigStore(1, result != nil, err, id)
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current.Load() == nil {
		return nil, ErrConfigStoreInvalid
	}
	if s.closed {
		return nil, ErrConfigStoreClosed
	}
	if len(s.subscribers) >= s.limit {
		return nil, ErrConfigSubscriptionCapacity
	}
	if s.nextSubscription == math.MaxUint64 {
		return nil, ErrConfigSubscriptionExhausted
	}
	s.nextSubscription++
	result = &ConfigSubscription{
		store: s,
		id:    s.nextSubscription,
		wake:  make(chan struct{}, 1),
		done:  make(chan struct{}),
	}
	result.current.Store(s.current.Load())
	s.subscribers[result.id] = result
	return result, nil
}

// Snapshot 业务作用：提供同一发布门禁下的版本、关闭与订阅容量状态。
// 参数说明: 无。
// 返回：独立安全报告，nil 或未初始化实例为零；不等待此前调用的同步日志结束。
func (s *ConfigStore) Snapshot() ConfigStoreReport {
	if s == nil {
		return ConfigStoreReport{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return ConfigStoreReport{
		OwnerID:     s.id,
		Version:     s.current.Load().Snapshot().Version(),
		Subscribers: len(s.subscribers),
		Closed:      s.closed,
	}
}

// Close 业务作用：关闭后续发布和订阅创建，并结束现有订阅通知资格。
// 参数说明: 无。
// 返回：无返回值；幂等关闭后旧视图仍可读，不等待其它调用已开始的日志，不代表应用资源已排干。
func (s *ConfigStore) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed || s.current.Load() == nil {
		s.mu.Unlock()
		return
	}
	// 先撤销发布资格并结束全部通知，再在锁外输出，避免日志延迟延长可写窗口。
	count := s.closeConfigLocked()
	s.mu.Unlock()
	applicationLogger.Info("configuration publication closed", "operation", "config_store_close", "owner_id", s.id, "subscriptions_closed", count)
}

// publishConfigLocked 业务作用：在已有发布资格内公开完整视图并合并订阅提示，保持安装与观察的先后顺序。
// 参数说明：
// - next：已经完成所有本次状态裁决的不可变视图。
// 返回：无返回值；调用方必须持有mu且已复核版本和关闭状态，本方法不执行I/O或用户回调。
func (s *ConfigStore) publishConfigLocked(next *ConfigView) {
	s.current.Store(next)
	for _, subscription := range s.subscribers {
		subscription.current.Store(next)
		select {
		case subscription.wake <- struct{}{}:
		default:
		}
	}
}

// closeConfigLocked 业务作用：在发布门禁内永久撤销发布和订阅资格，供显式关闭及异常安装保护共用。
// 参数说明: 无。
// 返回：本次结束的订阅数；调用方必须持有mu，重复调用不重复关闭通道，不回收业务资源。
func (s *ConfigStore) closeConfigLocked() int {
	s.closed = true
	count := len(s.subscribers)
	for _, subscription := range s.subscribers {
		close(subscription.done)
	}
	s.subscribers = nil
	return count
}

// Load 业务作用：取得本订阅最近完整视图，读取后可固定用于同一业务操作。
// 参数说明: 无。
// 返回：最新不可变视图，关闭后保留最后值；nil 或未初始化订阅为nil，不保证逐版本交付。
func (s *ConfigSubscription) Load() *ConfigView {
	if s == nil {
		return nil
	}
	return s.current.Load()
}

// Wake 业务作用：提供容量1的合并更新提示，避免慢消费者累积配置历史。
// 参数说明: 无。
// 返回：只读提示通道，初始为空且永不关闭；收到提示后重新Load，终止由Done或宿主context判断。
func (s *ConfigSubscription) Wake() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.wake
}

// Done 业务作用：让消费者观察本订阅已释放或发布实例已关闭。
// 参数说明: 无。
// 返回：结束时关闭的通道；nil 或未初始化订阅返回nil，关闭不表示消费者工作已经退出。
func (s *ConfigSubscription) Done() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.done
}

// Close 业务作用：释放本订阅的固定容量名额并停止接收后续视图。
// 参数说明: 无。
// 返回：幂等关闭后Done已关闭，最后视图仍可读；日志在目录锁外完成，不等待消费者正文。
func (s *ConfigSubscription) Close() {
	if s == nil || s.store == nil {
		return
	}
	owner := s.store
	owner.mu.Lock()
	if owner.subscribers[s.id] != s {
		owner.mu.Unlock()
		return
	}
	delete(owner.subscribers, s.id)
	close(s.done)
	owner.mu.Unlock()
	applicationLogger.Info("configuration subscription closed", "operation", "config_subscription_close", "owner_id", owner.id, "subscription_id", s.id)
}
