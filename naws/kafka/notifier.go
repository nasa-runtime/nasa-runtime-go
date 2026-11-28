package kafka

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"nasa/nafka"
	"nasa/naws"
	proto "nasa/naws-proto"
)

// ControlEvent 是 Kafka 控制主题使用的固定线协议事件。
const ControlEvent = "NAWS_CONTROL"

// KafkaControlConfig 声明本节点使用的控制主题、生产通道和消费组。
type KafkaControlConfig struct {
	Topic        string
	Lane         string
	LocalNode    string
	Group        string
	ReadyTimeout time.Duration
}

// KafkaNotifier 通过固定 Kafka 控制通道实现长连接节点间通知。
type KafkaNotifier struct {
	source *nafka.Source
	lane   *nafka.ProducerLane
	config KafkaControlConfig
	route  nafka.ConsumerRoute
	done   chan struct{}

	mu        sync.Mutex
	started   bool
	open      bool
	stopping  bool
	ctx       context.Context
	cancel    context.CancelFunc
	onMessage naws.OnMessageFunc
	owner     *nafka.ConsumerGroup
}

type controlStartup struct {
	ctx           context.Context
	maxBytes      int
	minPartitions int
	deadLetter    *nafka.DeadLetterConfig
	onExit        func(error)
}

var _ naws.Notifier = (*KafkaNotifier)(nil)

// NewKafkaNotifier 业务作用：为集群控制事件固定源、主题、生产通道与本节点消费组。
// 参数说明：
// - source：宿主拥有的 Kafka 来源，包含控制主题与独立控制生产通道。
// - config：控制主题、通道、节点和就绪时限。空组名使用 naws-control- 加节点名。
// 返回：可启动一次的控制通知器。配置非法或通道缺失时拒绝，构造时不加入消费组。
func NewKafkaNotifier(source *nafka.Source, config KafkaControlConfig) (*KafkaNotifier, error) {
	if source == nil || !validHeaderValue(config.LocalNode) || strings.TrimSpace(config.LocalNode) == "" ||
		config.Lane == "" || config.ReadyTimeout < 0 {
		return nil, nafka.ErrConfig
	}
	if config.Group == "" {
		config.Group = "naws-control-" + config.LocalNode
	}
	if config.ReadyTimeout == 0 {
		config.ReadyTimeout = 30 * time.Second
	}
	if err := nafka.ValidateConsumerGroup(config.Group); err != nil {
		return nil, err
	}
	lane, err := source.Lane(config.Lane)
	if err != nil {
		return nil, err
	}
	notifier := &KafkaNotifier{
		source: source,
		lane:   lane,
		config: config,
		done:   make(chan struct{}),
	}
	route, err := nafka.NewPassthroughConsumerRoute(config.Topic, ControlEvent, notifier.deliverControl)
	if err != nil {
		return nil, err
	}
	notifier.route = route
	return notifier, nil
}

// Start 业务作用：接管唯一控制消费组，确认真实分配后才开放控制发布。
// 参数说明：
// - parent：集群控制任务的生命周期。
// - onMessage：同步接收已核对信封的控制回调。
// 返回：实际控制主题已分配时成功。无效配置、重复启动或无法分配时返回明确启动错误。
func (n *KafkaNotifier) Start(parent context.Context, onMessage naws.OnMessageFunc) error {
	return n.start(parent, onMessage, nil)
}

// start 业务作用：登记控制回调和唯一消费责任，支持作为独立通知器或受管运行体的控制面启动。
// 参数说明：
// - parent：控制面任务的生命周期。
// - onMessage：验证通过的控制字节的同步回调。
// - managed：受管运行体的共享启动期限、分配范围与消费额度；独立模式为空。
// 返回：原控制组满足准备条件时成功，无法取得或原生命周期停止时失败。
func (n *KafkaNotifier) start(parent context.Context, onMessage naws.OnMessageFunc, managed *controlStartup) error {
	if n == nil || n.source == nil || parent == nil || onMessage == nil {
		return &naws.StartError{
			Kind: naws.StartNotReady,
			Msg:  "invalid Kafka control notifier",
		}
	}
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return &naws.StartError{Kind: naws.StartAlreadyStarted}
	}
	if n.stopping || parent.Err() != nil {
		n.mu.Unlock()
		return &naws.StartError{
			Kind: naws.StartNotReady,
			Msg:  "Kafka control notifier is stopped",
		}
	}
	// 先登记生命周期和唯一回调，再让物理消费组获得准入，避免重复启动或半装配投递。
	n.started = true
	n.ctx, n.cancel = context.WithCancel(parent)
	n.onMessage = onMessage
	n.mu.Unlock()
	ready := make(chan error, 1)
	go n.runControl(ready, managed)
	return <-ready
}

// runControl 业务作用：持有真实控制消费组及其关闭责任，以启动结果交付已核实的分配。
// 参数说明：
// - ready：报告一次明确启动结果的独立通道。
// - managed：共享期限和控制组的受管要求，独立通知器使用自身默认范围。
// 返回：无返回值。停止准入后等待原消费组与已经接管的控制发送退出。
func (n *KafkaNotifier) runControl(ready chan<- error, managed *controlStartup) {
	var owner *nafka.ConsumerGroup
	defer func() {
		n.Shutdown()
		if owner != nil {
			_ = owner.Close(context.Background())
		}
		// 在停止接受新发布之后等待该物理控制通道的实际投递责任结束。
		_ = n.lane.Flush(context.Background())
		close(n.done)
	}()
	config := nafka.ConsumerConfig{
		Group:         n.config.Group,
		Topics:        []string{n.config.Topic},
		Start:         nafka.ConsumerLatest,
		Routes:        []nafka.ConsumerRoute{n.route},
		InvalidRecord: nafka.ConsumerRecordSkip,
		Unmatched:     nafka.ConsumerRecordSkip,
		Tombstones:    nafka.ConsumerTombstoneSkip,
	}
	requirement := nafka.ConsumerReadyRequirement{Topics: []string{n.config.Topic}}
	parent, timeout := n.ctx, n.config.ReadyTimeout
	if managed != nil {
		config.MaxBytes = managed.maxBytes
		config.DeadLetter = managed.deadLetter
		if managed.deadLetter != nil {
			config.InvalidRecord = nafka.ConsumerRecordDeadLetter
		}
		requirement = nafka.ConsumerReadyRequirement{MinPartitions: managed.minPartitions}
		parent = managed.ctx
	}
	var err error
	if n.ctx.Err() == nil {
		owner, err = n.source.StartConsumer(config)
		if err == nil {
			startup, cancel := context.WithTimeout(parent, timeout)
			_, err = owner.WaitReady(startup, requirement)
			if err == nil {
				err = startup.Err()
			}
			cancel()
		}
	}
	n.mu.Lock()
	n.owner = owner
	// 发布准入要同时满足实际分配和当前生命周期，关闭中的通知器不能靠迟到分配重新开放。
	n.open = owner != nil && err == nil && !n.stopping && n.ctx.Err() == nil
	open := n.open
	n.mu.Unlock()
	if !open {
		if managed != nil && err != nil {
			ready <- err
			return
		}
		ready <- &naws.StartError{
			Kind: naws.StartNotReady,
			Msg:  "Kafka control group did not become ready",
		}
		return
	}
	ready <- nil
	err = consumeSocketGroup(n.ctx, owner)
	if managed != nil {
		managed.onExit(err)
	}
}

// consumeSocketGroup 业务作用：在受管消费循环中串行交付原记录并确认实际安全位点。
// 参数说明：
// - ctx：组运行任务的生命周期。
// - owner：取得实际主题分配的唯一消费组。
// 返回：正常取消或原组无法继续安全持有交付责任的原因。分区保护保留原位点并允许其他分区推进。
func consumeSocketGroup(ctx context.Context, owner *nafka.ConsumerGroup) error {
	for ctx.Err() == nil {
		record, err := owner.DispatchNext(ctx)
		if errors.Is(err, nafka.ErrConsumerAssignment) || errors.Is(err, nafka.ErrConsumerHalted) ||
			errors.Is(err, nafka.ErrConsumerDeadLetterRequired) {
			continue
		}
		if err != nil && !errors.Is(err, nafka.ErrConsumerSkipped) && !errors.Is(err, nafka.ErrConsumerDeadLettered) {
			return err
		}
		// 只有业务返回、明确跳过或实际死信回执给出可确认事实，才提交原组位点。
		receipt, err := owner.Commit(ctx, record.ConsumerPartition)
		if err == nil {
			_, err = receipt.Wait(ctx)
		}
		if err != nil && !errors.Is(err, nafka.ErrConsumerAssignment) && !errors.Is(err, nafka.ErrNoCommitProgress) {
			return err
		}
	}
	return ctx.Err()
}

// deliverControl 业务作用：校验控制信封的原始字节并同步交给本节点目录入口。
// 参数说明：
// - ctx：原 Kafka 分配与本次派发共用的范围。
// - record：仍由原组占有的 Kafka 控制记录。
// 返回：有效且仍获准的信封进入同步回调。无效输入按控制组配置安全跳过。
func (n *KafkaNotifier) deliverControl(ctx context.Context, record nafka.ConsumerRecord) error {
	if !validControlPayload(record.Value) {
		return nafka.ErrPassthroughInvalid
	}
	// 按原分配的取消范围限制控制回调，撤权后的原文不能刷新本地目录。
	if err := ctx.Err(); err != nil {
		return err
	}
	n.onMessage(record.Value)
	return nil
}

// validControlPayload 业务作用：保护控制主题及通道只承载可解析的节点状态信封。
// 参数说明：
// - payload：从生产调用或实际 Kafka 记录取得的原始信封。
// 返回：正文存在且解析为无业务消息的 BITPACK_TLV ClusterEvent 时为 true。
func validControlPayload(payload []byte) bool {
	var decoded proto.ClusterEvent
	return payload != nil && decoded.Decode(proto.BitpackTlv, payload) == nil && decoded.MessageBytes == nil
}

// Publish 业务作用：将集群控制信封交给本节点固定 Kafka 通道。
// 参数说明：
// - payload：格式已由上层选定的 ClusterEvent 原始字节。
// 返回：本地接管时为 PublishQueued，通道额度不足为 PublishFull，关闭或拒绝为 PublishClosed。
func (n *KafkaNotifier) Publish(payload []byte) naws.PublishOutcome {
	_, err := n.submitControl(context.Background(), payload)
	switch {
	case err == nil:
		return naws.PublishQueued
	case errors.Is(err, nafka.ErrCapacity):
		return naws.PublishFull
	default:
		return naws.PublishClosed
	}
}

// PublishConfirmed 业务作用：发布一条固定控制信封并等待 Kafka 的实际投递回执。
// 参数说明：
// - ctx：本次准入和等待回执的范围。
// - payload：已编码的 ClusterEvent 正文。
// 返回：真实 Kafka 投递分区和位点或错误。已接管后取消等待不会撤销记录。
func (n *KafkaNotifier) PublishConfirmed(ctx context.Context, payload []byte) (nafka.Delivery, error) {
	receipt, err := n.submitControl(ctx, payload)
	if err != nil {
		return nafka.Delivery{}, err
	}
	return receipt.Wait(ctx)
}

// submitControl 业务作用：在关闭门禁内接管固定事件、节点 key 和原始控制正文。
// 参数说明：
// - ctx：本次生产准入的取消范围。
// - payload：当前调用仍可读取的原始控制信封。
// 返回：已接管时交付实际生产收据。未就绪、停止或无正文时拒绝。
func (n *KafkaNotifier) submitControl(ctx context.Context, payload []byte) (*nafka.Receipt, error) {
	if n == nil {
		return nil, nafka.ErrClosed
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.open || n.ctx.Err() != nil {
		return nil, nafka.ErrClosed
	}
	// 这个通知器只承担控制传输，旧的通用集群发送入口也不能把业务帧写进控制通道。
	if !validControlPayload(payload) {
		return nil, nafka.ErrRecord
	}
	// 生命周期锁把发布接管与冻结停机等待分开，关闭后的新发布不能进入控制 lane。
	return n.lane.Submit(ctx, nafka.Record{
		Topic: n.config.Topic,
		Event: ControlEvent,
		Key:   []byte(n.config.LocalNode),
		Value: payload,
	})
}

// Shutdown 业务作用：撤销新控制发布并取消原消费和启动等待。
// 参数说明: 无。
// 返回：无返回值。实际会话、回调和在途投递由 Wait 观察完成。
func (n *KafkaNotifier) Shutdown() {
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopping = true
	n.open = false
	// 先关发布门禁再打断消费等待，已经接管的控制消息仍由原 lane 完成。
	if n.cancel != nil {
		n.cancel()
	}
}

// Wait 业务作用：等待当前控制组和物理生产通道的既有责任实际退出。
// 参数说明: 无。
// 返回：无返回值。未启动则立即返回，已经启动则等待本次会话实际关闭。
func (n *KafkaNotifier) Wait() {
	if n == nil {
		return
	}
	n.mu.Lock()
	started := n.started
	n.mu.Unlock()
	if started {
		<-n.done
	}
}
