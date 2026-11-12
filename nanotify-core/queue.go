package nanotify_core

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
)

var ErrReceiverBusy = errors.New("nanotify-core: receiver is already in use")

type EnqueueOutcome uint8

const (
	EnqueueInvalid EnqueueOutcome = iota
	Enqueued
	EnqueueFull
	EnqueueStopping
	EnqueueIgnored
)

type DropReason uint8

const (
	DropQueueFull DropReason = iota
	DropStopping
	DropShutdownTimeout
)

// ProviderQueueSnapshot 的Enqueued按EventKind索引，Dropped按EventKind及DropReason索引。
// Deliveries按EventKind及DeliveryOutcome减一索引，Durations按DeliveryOutcome减一索引，Open是实际未退出动作。
type ProviderQueueSnapshot struct {
	ID         string
	Enqueued   [3]uint64
	Dropped    [3][3]uint64
	Open       uint64
	Deliveries [3][10]uint64
	Durations  [10]DeliveryDuration
}

type QueueSnapshot struct {
	Accepting bool
	Capacity  int
	Depth     int
	Providers []ProviderQueueSnapshot
	Saturated bool
}

// NotificationProducer 和旧路由共享不可恢复的生产门禁，不拥有消费者或业务客户端。
type NotificationProducer struct {
	state *queueState
}

// NotificationReceiver 的副本共享唯一接收资格；宿主必须显式排干或DiscardRemaining，不能依赖GC关闭。
type NotificationReceiver struct {
	state *queueState
}

type AlertRoute struct {
	state                     *queueState
	provider                  int
	requiresInitializedNotify bool
}

// Valid 业务作用：在政策装配时确认路由来自原固定队列目录，不以试投消息验证资格。
// 参数说明: 无。
// 返回：原私有队列和下标有效时true；已停止或尚未安装default仍是有效路由，不检查可接受状态或改变计数。
func (r AlertRoute) Valid() bool {
	return r.state != nil && r.provider >= 0 && r.provider < len(r.state.providers)
}

// Envelope 是已从等待深度移交给消费者的只读消息，不证明投递完成或下游受理。
type Envelope struct {
	provider     int
	providerID   string
	notification Notification
	delivery     *deliveryToken
}

type queuedNotification struct {
	provider     int
	notification Notification
}

type queueState struct {
	mu        sync.Mutex
	accepting bool
	ring      []queuedNotification
	head      int
	depth     int
	providers []ProviderQueueSnapshot
	saturated bool
	wake      chan struct{}
	receiving atomic.Bool
}

// NewNotificationQueue 业务作用：预分配固定目录及有界队列，不创建任务、网络客户端或通知实现。
// 参数说明：
// - providerIDs：1至32个唯一合法渠道标识，只复制有限ASCII名称，不保留原切片。
// - capacity：等待消费者领取的通知数量上限，1至65536，不是进程总字节预算。
// 返回：共享生产门禁和唯一接收资格的两个句柄；非法声明只返回固定字段路径，不发布部分队列。
func NewNotificationQueue(providerIDs []string, capacity int) (NotificationProducer, *NotificationReceiver, error) {
	if capacity < 1 || capacity > 65536 || len(providerIDs) == 0 || len(providerIDs) > 32 {
		return NotificationProducer{}, nil, &ConfigError{field: "queue"}
	}
	seen := make(map[string]struct{}, len(providerIDs))
	for _, id := range providerIDs {
		_, duplicate := seen[id]
		if !ValidProviderID(id) || duplicate {
			return NotificationProducer{}, nil, &ConfigError{field: "providers"}
		}
		seen[id] = struct{}{}
	}
	state := &queueState{
		accepting: true,
		ring:      make([]queuedNotification, capacity),
		providers: make([]ProviderQueueSnapshot, len(providerIDs)),
		wake:      make(chan struct{}, 1),
	}
	for index, id := range providerIDs {
		state.providers[index].ID = strings.Clone(id)
	}
	return NotificationProducer{state: state}, &NotificationReceiver{state: state}, nil
}

// ValidProviderID 业务作用：限制渠道路由与指标标签的名称范围，不把任意业务文本变成目录。
// 参数说明：
// - id：普通路由标识，不是渠道凭据。
// 返回：仅1至64字节ASCII、字母开头且其余为字母数字或下划线点连字符时true。
func ValidProviderID(id string) bool {
	if len(id) == 0 || len(id) > 64 || !(id[0] >= 'a' && id[0] <= 'z' || id[0] >= 'A' && id[0] <= 'Z') {
		return false
	}
	for _, character := range []byte(id) {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || character == '_' || character == '.' || character == '-') {
			return false
		}
	}
	return true
}

// Route 业务作用：在装配期把名称解析为固定目录下标，热路径不再解析名称或调用业务实现。
// 参数说明：
// - providerID：冻结目录中已声明的精确名称，包括不带进程安装门禁的原始default路由。
// 返回：已绑定原队列的只读路由，未知名称或零值生产端为false，不动态扩充目录。
func (p NotificationProducer) Route(providerID string) (AlertRoute, bool) {
	if p.state != nil {
		for index := range p.state.providers {
			if p.state.providers[index].ID == providerID {
				return AlertRoute{
					state:    p.state,
					provider: index,
				}, true
			}
		}
	}
	return AlertRoute{}, false
}

// DefaultRoute 业务作用：取得进程可选通知路由，未安装时忽略而不暂存旧事件供以后补发。
// 参数说明: 无。
// 返回：目录含default时的路由，不要求已安装实现；实际每次TrySend读取进程安装事实。
func (p NotificationProducer) DefaultRoute() (AlertRoute, bool) {
	route, ok := p.Route(DefaultProviderID)
	route.requiresInitializedNotify = true
	return route, ok
}

// TrySend 业务作用：仅尝试移交有界消息，容量不足drop-new，不让消费者或渠道延迟进入SQL生产路径。
// 参数说明：
// - notification：规则已命中且已经构造的只读消息，不接受零值。
// 返回：入队、容量满、停止、默认实现未安装时忽略或非法句柄；只使用短控制锁和固定计数，不等消费者、不写日志、不执行回调。
func (r AlertRoute) TrySend(notification Notification) EnqueueOutcome {
	state := r.state
	if state == nil || notification.state == nil {
		return EnqueueInvalid
	}
	if r.requiresInitializedNotify && Get() == nil {
		return EnqueueIgnored
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	slot := &state.providers[r.provider]
	event := notification.state.fields.Event
	// 关闭与入队在同一控制锁内裁决；所有旧路由立即失去接受权，不存在已预留后绕过停止的消息。
	if !state.accepting {
		state.increment(&slot.Dropped[event][DropStopping])
		return EnqueueStopping
	}
	if state.depth == len(state.ring) {
		state.increment(&slot.Dropped[event][DropQueueFull])
		return EnqueueFull
	}
	index := (state.head + state.depth) % len(state.ring)
	state.ring[index] = queuedNotification{
		provider:     r.provider,
		notification: notification,
	}
	state.depth++
	state.increment(&slot.Enqueued[event])
	state.signal()
	return Enqueued
}

// Close 业务作用：永久撤销原队列所有生产路由的接受权，保留现有消息供宿主有限排干。
// 参数说明: 无。
// 返回：幂等，不等待消费者、在途投递或日志，不取得业务客户端关闭权；零值无副作用。
func (p NotificationProducer) Close() {
	if p.state != nil {
		p.state.mu.Lock()
		p.state.accepting = false
		p.state.signal()
		p.state.mu.Unlock()
	}
}

// Snapshot 业务作用：交付固定目录下的等待深度、接受丢弃和完整投递观察事实，供宿主诊断且不执行I/O。
// 参数说明: 无。
// 返回：同次控制锁内完整副本，零值拒绝；已领取消息不再属于Depth，统计饱和时Saturated保持true。
func (p NotificationProducer) Snapshot() (QueueSnapshot, error) {
	state := p.state
	if state == nil {
		return QueueSnapshot{}, ErrInvalid
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return QueueSnapshot{
		Accepting: state.accepting,
		Capacity:  len(state.ring),
		Depth:     state.depth,
		Providers: append([]ProviderQueueSnapshot(nil), state.providers...),
		Saturated: state.saturated,
	}, nil
}

// Receive 业务作用：由唯一消费者协作等待并领取一条已接受消息，不把领取当成投递完成。
// 参数说明：
// - ctx：本次接收的等待预算，取消只结束等待，不丢弃队列或撤销生产资格。
// 返回：消息及true；关闭且排空为零消息及false；nil、取消或并发接收返回稳定错误，不调用业务渠道。
func (r *NotificationReceiver) Receive(ctx context.Context) (Envelope, bool, error) {
	if r == nil || r.state == nil || ctx == nil {
		return Envelope{}, false, ErrInvalid
	}
	state := r.state
	if !state.receiving.CompareAndSwap(false, true) {
		return Envelope{}, false, ErrReceiverBusy
	}
	defer state.receiving.Store(false)
	for {
		if err := ctx.Err(); err != nil {
			return Envelope{}, false, err
		}
		state.mu.Lock()
		if state.depth != 0 {
			message := state.take()
			state.mu.Unlock()
			return message, true, nil
		}
		closed := !state.accepting
		state.mu.Unlock()
		if closed {
			return Envelope{}, false, nil
		}
		select {
		case <-ctx.Done():
			return Envelope{}, false, ctx.Err()
		case <-state.wake:
		}
	}
}

// TryReceive 业务作用：由唯一消费者立即检查待领消息，不等待生产或触发渠道调用。
// 参数说明: 无。
// 返回：消息及true，空队列为false；零值或其它接收仍在执行时拒绝，不修改既有消息。
func (r *NotificationReceiver) TryReceive() (Envelope, bool, error) {
	if r == nil || r.state == nil {
		return Envelope{}, false, ErrInvalid
	}
	state := r.state
	if !state.receiving.CompareAndSwap(false, true) {
		return Envelope{}, false, ErrReceiverBusy
	}
	defer state.receiving.Store(false)
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.depth == 0 {
		return Envelope{}, false, nil
	}
	return state.take(), true, nil
}

// Close 业务作用：让接收端永久撤销全部生产权并唤醒空队列等待，保留已经接受的消息。
// 参数说明: 无。
// 返回：幂等且可与正在等待的Receive并发，不宣称在途投递已结束；零值无副作用。
func (r *NotificationReceiver) Close() {
	if r != nil {
		NotificationProducer{state: r.state}.Close()
	}
}

// DiscardRemaining 业务作用：在宿主排干预算耗尽或异常退出时关闭生产并清除尚未领取的消息。
// 参数说明: 无。
// 返回：本次清除数量，各事件记shutdown_timeout且归还深度；零值或接收仍未退出时拒绝，已领取的消息责任仍属于消费者。
func (r *NotificationReceiver) DiscardRemaining() (int, error) {
	if r == nil || r.state == nil {
		return 0, ErrInvalid
	}
	state := r.state
	if !state.receiving.CompareAndSwap(false, true) {
		return 0, ErrReceiverBusy
	}
	defer state.receiving.Store(false)
	state.mu.Lock()
	defer state.mu.Unlock()
	// 先永久收口再释放消息引用，旧路由不能在清理期间填回队列或绕过关闭。
	state.accepting = false
	count := state.depth
	for state.depth != 0 {
		message := state.popQueued()
		state.increment(&state.providers[message.provider].Dropped[message.notification.state.fields.Event][DropShutdownTimeout])
	}
	state.signal()
	return count, nil
}

// ProviderID 业务作用：交付消息入队时冻结的渠道身份，不依赖之后的目录或外部可变名称。
// 参数说明: 无。
// 返回：原目录ASCII名称，零值消息拒绝，不自动取得通知实现。
func (e Envelope) ProviderID() (string, error) {
	if e.notification.state == nil {
		return "", ErrInvalid
	}
	return e.providerID, nil
}

// Message 业务作用：交付已领取的不可变通知值，原队列不再保留其等待责任。
// 参数说明: 无。
// 返回：有界消息，零值Envelope拒绝；消费者必须自行等待真正投递退出。
func (e Envelope) Message() (Notification, error) {
	if e.notification.state == nil {
		return Notification{}, ErrInvalid
	}
	return e.notification, nil
}

// signal 业务作用：合并生产与关闭唤醒，不创建任务或等待消费者读取。
// 参数说明: 无。
// 返回：最多保留一个唤醒令牌，队列真实状态始终在原控制锁内复验。
func (s *queueState) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// take 业务作用：在持有原控制锁时把队头唯一等待责任移交消费者，并及时释放环形槽引用。
// 参数说明: 无。
// 返回：原消息及冻结渠道，不调用用户代码；调用前必须确认非空。
func (s *queueState) take() Envelope {
	message := s.popQueued()
	return Envelope{
		provider:     message.provider,
		providerID:   s.providers[message.provider].ID,
		notification: message.notification,
		delivery: &deliveryToken{
			queue:    s,
			provider: message.provider,
			event:    message.notification.state.fields.Event,
		},
	}
}

// popQueued 业务作用：在原控制锁内清除队头引用并归还等待深度，清理未投递消息时无需生成投递令牌。
// 参数说明: 无。
// 返回：非空队头原值，不执行回调；调用方须持原控制锁并确认非空。
func (s *queueState) popQueued() queuedNotification {
	message := s.ring[s.head]
	s.ring[s.head] = queuedNotification{}
	s.head = (s.head + 1) % len(s.ring)
	s.depth--
	return message
}

// increment 业务作用：在原控制锁内保持长期接受及丢弃计数单调，不因溢出返回较小值。
// 参数说明：
// - counter：原队列预分配的固定统计单元。
// 返回：计数加一，饱和时保持最大值并发布Saturated事实。
func (s *queueState) increment(counter *uint64) {
	if *counter == ^uint64(0) {
		s.saturated = true
		return
	}
	*counter++
}

// String 业务作用：交付固定入队结果名称，不允许任意文本扩张结果域。
// 参数说明: 无。
// 返回：enqueued、full、stopping、ignored或invalid，未知值保守为invalid。
func (o EnqueueOutcome) String() string {
	switch o {
	case Enqueued:
		return "enqueued"
	case EnqueueFull:
		return "full"
	case EnqueueStopping:
		return "stopping"
	case EnqueueIgnored:
		return "ignored"
	default:
		return "invalid"
	}
}

// String 业务作用：为队列丢弃提供三个固定指标与诊断标签。
// 参数说明: 无。
// 返回：queue_full、stopping、shutdown_timeout，未知值为invalid。
func (r DropReason) String() string {
	switch r {
	case DropQueueFull:
		return "queue_full"
	case DropStopping:
		return "stopping"
	case DropShutdownTimeout:
		return "shutdown_timeout"
	default:
		return "invalid"
	}
}
