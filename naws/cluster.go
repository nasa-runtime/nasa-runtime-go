// ============================================================================
// ws/cluster.go —— 集群:跨节点 fan-out + 防回环。对照 Rust ws/src/cluster.rs。
//
// 分层:Notifier(transport 接缝,可换 Mock/Redis/Kafka)+ Cluster(transport 无关编排)。
// 数据流:本地 Sender.Send/Relay → Cluster.Publish(包 ClusterEvent)→ Notifier 广播 →
//   对端 Cluster.onReceived(防回环 + 目标过滤)→ Sender.SendLocal(本地分发)。
// 防回环:ClusterEvent.SourceNode == 本节点 → 丢弃(广播会把自己发的也读回来)。
//
// 【Rust→Go 映射】
//   - Arc<dyn Notifier> → Go interface Notifier(无 Arc;实现持有自身状态)。
//   - 闭包注入(on_local / presence provider / group_change hook)→ 函数字段。
//   - CancellationToken → context.Context(Done() close 后 level-triggered,永久可读)。
//   - TaskTracker.wait() → sync.WaitGroup + context.WithDeadline 限时 join。
//   - Weak<Cluster> 防 Arc 环 → Go 裸指针,GC 自动回收,无需 Weak。
//   - incarnation 围栏按**数值**比较:接收端用字符串数值比较(compareIncarnation,不经 uint64;
//     对照 Rust parse::<u128>()——20 位定宽零填充最大值 ~1e20 会溢出 uint64),注入端 from_epoch 用
//     定宽 20 位零填充使字典序==数值序(见 IncarnationFromEpoch)。
// ============================================================================

package naws

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nasa/naws-proto"
)

// OnMessageFunc 收到一条对端 payload 时的回调(Notifier 在接收 goroutine 调)。
// 对照 Rust type OnMessage = Arc<dyn Fn(Bytes)>。
type OnMessageFunc func(payload []byte)

// StartErrorKind 集群启动失败类别。对照 Rust enum StartError。
type StartErrorKind uint8

const (
	// StartNotReady 在期限内未就绪(连不上 / 认证失败 / 取消)。
	StartNotReady StartErrorKind = iota
	// StartAlreadyStarted 同一 notifier 重复 start。
	StartAlreadyStarted
)

// StartError 集群启动失败(ready 必须能表达失败,不"假就绪")。对照 Rust StartError。
type StartError struct {
	Kind StartErrorKind
	Msg  string
}

func (e *StartError) Error() string {
	switch e.Kind {
	case StartAlreadyStarted:
		return "ws cluster: notifier already started"
	default:
		return "ws cluster: not ready: " + e.Msg
	}
}

// PublishOutcome 跨节点发布结果(publish 不吞结果,可观测)。对照 Rust enum PublishOutcome。
type PublishOutcome uint8

const (
	// PublishQueued 已入发布队列(at-most-once:入队后仍可能因重连窗口/XADD 失败丢)。
	PublishQueued PublishOutcome = iota
	// PublishFull 发布队列已满,丢弃。
	PublishFull
	// PublishClosed transport 已关闭。
	PublishClosed
)

// Notifier 跨节点 transport 抽象(单一 transport,不混用)。换 Redis/Kafka/Peer-TCP 只换它。
// 对照 Rust trait Notifier。
//
// 【Rust async trait → Go】Rust 的 start 返回 ReadyFuture(await 到就绪);Go 用同步签名
// Start(ctx, onMessage) error:实现内部自起后台 goroutine,在 reader 定好起始游标(或失败)
// 后**才返回**——返回即"就绪/失败"语义,等价于 Rust 的 await ready。
type Notifier interface {
	// Start 启动收发;reader 连上并确定起始游标后返回 nil(就绪),失败返回 *StartError。
	// 实现须监听 ctx.Done() 做 shutdown(等价于 Rust CancellationToken)。
	Start(ctx context.Context, onMessage OnMessageFunc) error
	// Publish 发布一条 payload(ClusterEvent 编码后的字节),返回入队结果。
	Publish(payload []byte) PublishOutcome
	// Shutdown 停收发。
	Shutdown()
	// Wait 阻塞等所有后台任务退出(graceful join);调用方用 ctx/deadline 限时。
	// 无后台任务的实现立即返回。
	Wait()
}

// DefaultNodeTTL 默认节点存活 TTL:超过这段时间没"听到"某节点即判为下线。对照 Rust DEFAULT_NODE_TTL。
const DefaultNodeTTL = 30 * time.Second

const defaultClusterReadyTimeout = 5 * time.Second

// presence 类型(message_bytes=nil 时复用 ClusterEvent.MessageMode 字段表达):
//
//	FULL=全量快照(周期对账整体替换该节点群集合);ADD/DEL=增量(群 0↔1 跃迁即时广播)。
const (
	presenceFull int8 = 0
	presenceAdd  int8 = 1
	presenceDel  int8 = 2
)

// PresenceProviderFunc 本节点全量 presence 快照提供者:返回 (版本, 本地群集合),二者天然一致
// (SessionRegistry.PresenceSnapshot 同锁内读一次)。对照 Rust PresenceProvider。
type PresenceProviderFunc func() (int64, []string)

// ClusterStats 集群规模只读快照(node/alive/tombstone 同一时刻、口径一致)。对照 Rust ClusterStats。
type ClusterStats struct {
	NodeCount       int    // 节点条目总数(含 tombstone)
	AliveCount      int    // 当前存活(TTL 内)的对端节点数
	TombstoneCount  int    // 过期但为 fencing 保留 incarnation 的 tombstone 数;部署须监控其增长
	PublishDropped  uint64 // 数据事件 publish 被 transport 拒(Full/Closed)的累计数
	PresenceDropped uint64 // presence publish 被拒的累计数(周期 FULL 自愈,但应可观测)
	DataFull        uint64 // 专用数据通道拒绝超额发布的累计数。
	DataClosed      uint64 // 专用数据通道未就绪或关闭时拒绝的累计数。
	DataRejected    uint64 // 专用数据通道因路由或载荷不合规拒绝的累计数。
}

// Cluster 集群编排器。transport 无关:包/解 ClusterEvent + 防回环 + 目标过滤 + 本地分发 + 节点存活。
// 对照 Rust struct Cluster。
type Cluster struct {
	localNode string
	notifier  Notifier

	// onLocal 收到对端消息后的本地分发(= Sender.SendLocal,不再二次 publish,防 ping-pong)。
	onLocal func(msg *naws_proto.Message, mode naws_proto.Mode)

	nodes *NodeRegistry

	presenceMu sync.Mutex
	presence   PresenceProviderFunc // 本节点全量 presence 快照提供者;未注入则广播空快照

	// incarnation 本进程 boot id(数值围栏 token):同 node_id 重启会变(更大)→ 接收端重置旧目录。
	incarnation       uint64
	incarnationString string // 定宽 20 位零填充字符串形式(随事件下发)

	// shutdown 关闭标志(标志兜底);cancel 取消周期任务(立即退出,不必等满 tick)。
	shutdown atomic.Bool
	cancel   context.CancelFunc
	ctx      context.Context

	// wg 集群自有后台任务(presence)的 WaitGroup;graceful 时 Wait 真正 join。
	wg sync.WaitGroup

	publishDropped  atomic.Uint64
	presenceDropped atomic.Uint64
	dataPublisher   atomic.Pointer[clusterDataBinding]
	dataFull        atomic.Uint64
	dataClosed      atomic.Uint64
	dataRejected    atomic.Uint64
}

// NewCluster 用**已校验的** Incarnation 构造。对照 Rust Cluster::with_incarnation。
// onLocal = 收到对端事件后的本地分发(通常 = sender.SendLocal)。
func NewCluster(
	localNode string,
	notifier Notifier,
	onLocal func(msg *naws_proto.Message, mode naws_proto.Mode),
	incarnation Incarnation,
) *Cluster {
	ctx, cancel := context.WithCancel(context.Background())
	return &Cluster{
		localNode:         localNode,
		notifier:          notifier,
		onLocal:           onLocal,
		nodes:             NewNodeRegistry(DefaultNodeTTL),
		incarnation:       incarnation.value,
		incarnationString: incarnation.s,
		cancel:            cancel,
		ctx:               ctx,
	}
}

// SetPresenceProvider 注入全量 presence 快照提供者(框架装配时从 SessionRegistry.PresenceSnapshot 取)。
func (c *Cluster) SetPresenceProvider(f PresenceProviderFunc) {
	c.presenceMu.Lock()
	c.presence = f
	c.presenceMu.Unlock()
}

// LocalNode 本节点 ID。
func (c *Cluster) LocalNode() string { return c.localNode }

// Nodes 对端节点存活表(可观测 / 精确路由前置)。
func (c *Cluster) Nodes() *NodeRegistry { return c.nodes }

// Stats 业务作用：读取节点目录及各集群通道的准入结论。
// 参数说明: 无。
// 返回：同一目录观测的节点规模及各通道当前累计拒绝数。
func (c *Cluster) Stats() ClusterStats {
	nc, ac, tc := c.nodes.stats(nowMillis())
	return ClusterStats{
		NodeCount:       nc,
		AliveCount:      ac,
		TombstoneCount:  tc,
		PublishDropped:  c.publishDropped.Load(),
		PresenceDropped: c.presenceDropped.Load(),
		DataFull:        c.dataFull.Load(),
		DataClosed:      c.dataClosed.Load(),
		DataRejected:    c.dataRejected.Load(),
	}
}

// Start 业务作用：在默认期限内确认控制通知器的真实接收入口已经就绪。
// 参数说明: 无。
// 返回：通知器报告就绪时成功。超时、通知器拒绝或已关闭时由调用方处理失败。
func (c *Cluster) Start() error {
	return c.start(context.Background(), defaultClusterReadyTimeout)
}

// start 业务作用：将控制接收入口的准备纳入宿主绑定操作的取消范围。
// 参数说明：
// - ctx：仅约束本轮集群准备的时间范围，成功后通知器继续遵守集群自身生命周期。
// - timeout：通知器准备的单次最长等待时间。
// 返回：宿主仍拥有准备权且真实就绪时成功。宿主撤销时，由绑定流程关闭本次集群资源。
func (c *Cluster) start(ctx context.Context, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.ctx.Err() != nil {
		return &StartError{
			Kind: StartNotReady,
			Msg:  "notifier is stopped",
		}
	}
	startCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.notifier.Start(c.ctx, c.onReceived)
	}()
	select {
	case err := <-done:
		return err
	case <-c.ctx.Done():
		return &StartError{
			Kind: StartNotReady,
			Msg:  "notifier is stopped",
		}
	case <-startCtx.Done():
		if err := ctx.Err(); err != nil {
			return err
		}
		return &StartError{
			Kind: StartNotReady,
			Msg:  "notifier not ready within " + timeout.String(),
		}
	}
}

// Shutdown 停周期 presence + 转发给 notifier 停其收发。对照 Rust shutdown。
func (c *Cluster) Shutdown() {
	c.shutdown.Store(true) // 停周期 presence(标志兜底)
	c.cancel()             // presence 任务立即退出(不必等满一个 tick)
	c.notifier.Shutdown()  // 停 notifier 收发(RedisNotifier 等)
}

// ShutdownJoin graceful:cancel 后在**绝对截止点 deadline** 前 join 集群自有任务(presence)
// + notifier 后台任务。共用同一截止点(不各给一份完整 deadline)。返回是否全部退出。
// 对照 Rust shutdown_join。
func (c *Cluster) ShutdownJoin(deadline time.Time) bool {
	c.Shutdown()
	ok := waitGroupDeadline(&c.wg, deadline)
	// notifier 后台任务(Redis reader/publisher)共用同一截止点 join。
	notifierDone := make(chan struct{})
	go func() { c.notifier.Wait(); close(notifierDone) }()
	select {
	case <-notifierDone:
	case <-time.After(time.Until(deadline)):
		ok = false
	}
	return ok
}

// waitGroupDeadline 等 wg 在 deadline 前归零;到点未归零返回 false。
func waitGroupDeadline(wg *sync.WaitGroup, deadline time.Time) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(time.Until(deadline)):
		return false
	}
}

// Publish 本地 Sender.Send/Relay 调:把一条 Message 跨节点投递——**一律广播**,由接收端按
// 本地 by_group/uid 过滤(SendLocal)。不做"查群目录→只发匹配节点"的精确群播(presence 是
// at-most-once,目录可能不完整,精确路由会漏投)。对照 Rust publish。
func (c *Cluster) Publish(msg *naws_proto.Message, mode naws_proto.Mode) {
	c.publishInner(msg, mode, nil)
}

// PublishTo 业务作用：将跨节点投递限定为调用方明确给出的逻辑节点。
// 参数说明：
// - nodes：明确指定的逻辑节点列表。
// - msg：宿主授权的跨节点业务消息。
// - mode：对端使用的编码模式。
// 返回：无返回值。没有目标节点、含空节点或已停止时不会退化成广播。
func (c *Cluster) PublishTo(nodes []string, msg *naws_proto.Message, mode naws_proto.Mode) {
	if len(nodes) == 0 {
		return
	}
	for _, node := range nodes {
		if node == "" {
			// 空身份不能让接收端把显式目标集合解释为广播。
			return
		}
	}
	c.publishInner(msg, mode, nodes)
}

// publishInner 业务作用：在集群关闭门禁内为业务消息选择唯一跨节点通道。
// 参数说明：
// - msg：上层已经授权的业务消息。
// - mode：对端写入长连接使用的编码模式。
// - targetNodes：可选的明确逻辑节点。
// 返回：无返回值。专用数据通道存在时由其独立执行业务发布。
func (c *Cluster) publishInner(msg *naws_proto.Message, mode naws_proto.Mode, targetNodes []string) {
	if c.shutdown.Load() || msg == nil {
		return
	}
	// 专用通道接管全部业务发布，任何拒绝都不能经控制通知器产生另一条记录。
	if binding := c.dataPublisher.Load(); binding != nil {
		c.publishData(binding.publisher, msg, mode, targetNodes)
		return
	}
	messageBytes, err := msg.Encode(mode)
	if err != nil {
		return
	}
	var envelopeTargets []*string
	if targetNodes != nil {
		envelopeTargets = make([]*string, 0, len(targetNodes))
		for _, node := range targetNodes {
			envelopeTargets = append(envelopeTargets, &node)
		}
	}
	src := c.localNode
	inc := c.incarnationString
	ev := &naws_proto.ClusterEvent{
		SourceNode:        &src,
		Timestamp:         nowMillis(),
		MessageMode:       int8(mode.Ordinal()),
		MessageBytes:      messageBytes,
		TargetNodes:       envelopeTargets,
		SourceIncarnation: &inc,
	}
	bytes, err := ev.Encode(naws_proto.BitpackTlv)
	if err != nil {
		return
	}
	if c.notifier.Publish(bytes) != PublishQueued {
		c.publishDropped.Add(1)
	}
}

// PublishPresence 全量 presence(周期对账):广播本节点当前全部本地群 + 该快照的一致版本。
// 对照 Rust publish_presence。
func (c *Cluster) PublishPresence() {
	c.presenceMu.Lock()
	f := c.presence
	c.presenceMu.Unlock()
	var (
		version int64
		groups  []string
	)
	if f != nil {
		version, groups = f() // 一次调用即得一致快照(有界,不被高 churn 饿死)
	}
	c.publishPresenceEvent(presenceFull, groups, version)
}

// PublishPresenceDelta 增量 presence(群 0↔1 跃迁即时广播):present → ADD,否则 DEL,单群单版本。
// 由 SessionRegistry 的 group_change hook 在跃迁处调用。对照 Rust publish_presence_delta。
func (c *Cluster) PublishPresenceDelta(group string, present bool, version int64) {
	kind := presenceDel
	if present {
		kind = presenceAdd
	}
	c.publishPresenceEvent(kind, []string{group}, version)
}

// publishPresenceEvent 组装并广播一条 presence(message_bytes=nil;message_mode=kind;
// target_nodes=群名;timestamp 复用为**该事件版本**:接收端据此做 LWW 去旧)。对照 Rust publish_presence_event。
func (c *Cluster) publishPresenceEvent(kind int8, groups []string, version int64) {
	var targetNodes []*string
	if len(groups) > 0 {
		targetNodes = make([]*string, 0, len(groups))
		for i := range groups {
			g := groups[i]
			targetNodes = append(targetNodes, &g)
		}
	}
	src := c.localNode
	inc := c.incarnationString
	ev := &naws_proto.ClusterEvent{
		SourceNode:        &src,
		Timestamp:         version, // presence:事件版本,非时间戳
		MessageMode:       kind,    // presence:复用为类型(FULL/ADD/DEL)
		MessageBytes:      nil,
		TargetNodes:       targetNodes,
		SourceIncarnation: &inc,
	}
	bytes, err := ev.Encode(naws_proto.BitpackTlv)
	if err != nil {
		return
	}
	if c.notifier.Publish(bytes) != PublishQueued {
		c.presenceDropped.Add(1) // 周期 FULL 自愈,但可观测
	}
}

// StartPresence 启动周期全量 presence 对账 + 过期节点清理(用 goroutine + Ticker + ctx)。
// 对照 Rust start_presence。
func (c *Cluster) StartPresence(interval time.Duration) {
	if interval <= 0 {
		interval = DefaultNodeTTL / 3
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if c.shutdown.Load() {
				return
			}
			// graceful:cancel 优先,立即退出不等满一拍(对齐 Rust biased select)。
			select {
			case <-c.ctx.Done():
				return
			case <-ticker.C:
				c.PublishPresence()
				c.nodes.prune(nowMillis())
			}
		}
	}()
}

// onReceived 业务作用：在解码集群控制或数据记录后核对来源代际并限制本地影响范围。
// 参数说明：
// - bytes：集群传输返回的有序事件正文。
// 返回：无返回值。有效的控制事件可更新目录，有效的数据事件经目标筛选后交给本地发送器。
func (c *Cluster) onReceived(bytes []byte) {
	defer func() {
		if r := recover(); r != nil {
			_ = r // 隔离单条记录的处理失败，保持接收循环继续运行。
		}
	}()

	ev := &naws_proto.ClusterEvent{}
	if err := ev.Decode(naws_proto.BitpackTlv, bytes); err != nil {
		return
	}
	// 防回环:自己发的丢弃。
	if ev.SourceNode != nil && *ev.SourceNode == c.localNode {
		return
	}
	if ev.SourceNode == nil || *ev.SourceNode == "" {
		return
	}
	src := *ev.SourceNode

	// 集群信封的代际使用最多 20 位 ASCII 十进制。任意宽度的值可能抬高共享围栏并阻断正常实例。
	inc := strPtr(ev.SourceIncarnation)
	if len(inc) > 20 || !validIncarnation(inc) {
		return
	}

	nowLocal := nowMillis()
	// presence(message_bytes=nil):message_mode 为 presence 类型,target_nodes 为群名。
	if ev.MessageBytes == nil {
		groups := make(map[string]struct{})
		for _, g := range ev.TargetNodes {
			if g != nil && *g != "" {
				groups[*g] = struct{}{}
			}
		}
		ver := ev.Timestamp // presence 的 timestamp = 事件版本
		switch ev.MessageMode {
		case presenceFull:
			c.nodes.applyFull(src, groups, inc, ver, nowLocal)
		case presenceAdd:
			for g := range groups {
				c.nodes.applyDelta(src, g, true, inc, ver, nowLocal)
			}
		case presenceDel:
			for g := range groups {
				c.nodes.applyDelta(src, g, false, inc, ver, nowLocal)
			}
		default:
			// 未知 presence 类型:拒绝,绝不当 FULL 替换目录。
		}
		return
	}

	// 数据事件:**先 incarnation 围栏**(旧实例迟到数据不得续命、不得投递),通过才刷新存活 + 分发。
	if !c.nodes.touchFenced(src, inc, nowLocal) {
		return
	}
	// 目标过滤:target_nodes 非空且不含本节点 → 丢(广播时 nil,全收)。
	if len(ev.TargetNodes) > 0 {
		any := false
		hit := false
		for _, t := range ev.TargetNodes {
			if t != nil && *t != "" {
				any = true
				if *t == c.localNode {
					hit = true
				}
			}
		}
		if any && !hit {
			return
		}
	}
	// 用 ClusterEvent 携带的 mode 解内层 Message(不猜 BITPACK)。
	mode, ok := naws_proto.ModeFromOrdinal(uint8(ev.MessageMode))
	if !ok {
		return
	}
	msg := &naws_proto.Message{}
	if err := msg.Decode(mode, ev.MessageBytes); err != nil {
		return
	}
	if c.onLocal != nil {
		c.onLocal(msg, mode)
	}
}

// strPtr *string → 字符串(nil → "")。
func strPtr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// nowMillis 当前 epoch 毫秒(本机时钟)。对照 Rust now_millis。
func nowMillis() int64 { return time.Now().UnixMilli() }

// ════════════════════════════════════════════════════════════════════════════
// Incarnation —— 已校验的 fencing token。对照 Rust struct Incarnation。
//
// 保证非空、纯 ASCII 十进制、正整数。接收端按**数值**比较(更大=更新)。同 node_id 必须用
// 同一定宽方案——IncarnationFromEpoch 恒 20 位零填充,使字典序==数值序。
// 【u128 越界修复·对照 Rust parse::<u128>()】**接收端比较路径用字符串数值比较(compareIncarnation),
// 不经 uint64**:20 位定宽零填充的最大值 ~1e20 已超过 uint64 上限 ~1.8e19,旧"uint64 绰绰有余"的
// 说法是错的——会对落入 (1.8e19,1e20) 的合法对端 incarnation 误判非法、拒收其全部事件。
// 本地构造(IncarnationFromEpoch:epoch 来自 int64,≤19 位;ParseIncarnation)仍保留 uint64 value
// 字段供需要数值处使用(epoch ms 约 13 位,不溢出);**数值大小一律走 compareIncarnation**。
// ════════════════════════════════════════════════════════════════════════════

// Incarnation 已校验的 incarnation fencing token。
type Incarnation struct {
	s     string // 定宽 20 位零填充(随事件下发)
	value uint64 // 数值(围栏按它比较)
}

// IncarnationFromEpoch 从持久单调 epoch(如 Redis INCR)构造定宽(20 位零填充)token。
// epoch 须 > 0。对照 Rust Incarnation::from_epoch。
func IncarnationFromEpoch(epoch int64) (Incarnation, error) {
	if epoch <= 0 {
		return Incarnation{}, fmt.Errorf("ws: incarnation must be a positive integer")
	}
	// 定宽 20 位零填充:使字符串字典序 == 数值序(对照 Rust format!("{epoch:020}"))。
	return Incarnation{s: fmt.Sprintf("%020d", epoch), value: uint64(epoch)}, nil
}

// ParseIncarnation 从已有字符串再水合:必须非空、全 ASCII 数字、表示正整数、且 ≤ uint64。
// 对照 Rust Incarnation::parse。
func ParseIncarnation(s string) (Incarnation, error) {
	v, ok := parseIncarnationValue(s)
	if !ok {
		return Incarnation{}, fmt.Errorf("ws: incarnation must be non-empty positive ASCII decimal")
	}
	return Incarnation{s: s, value: v}, nil
}

// String 返回字符串形式(随事件下发的定宽/原始值)。
func (i Incarnation) String() string { return i.s }

// parseIncarnationValue 解析 incarnation 字符串为 uint64 数值(供本地构造的 value 字段 / 不需要超大范围处)。
// 要求:非空、全 ASCII 十进制、数值 > 0、不溢出 uint64。否则 (0, false)。
// 【注意】接收端围栏比较**不再经此函数**(改用 validIncarnation + compareIncarnation,避免 uint64 越界);
// 此处保留供 ParseIncarnation 校验与本地数值用途。对照 Rust parse_value(但 Rust 那条是 u128)。
func parseIncarnationValue(s string) (uint64, bool) {
	if s == "" {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v == 0 {
		return 0, false
	}
	return v, true
}

// validIncarnation 校验 incarnation 字符串是否为**正整数**的 ASCII 十进制(非空 + 全数字 + 非全零)。
// 【u128 越界修复】**不经 uint64**(不调 ParseUint),故对任意位宽(含 > uint64)的合法值都接受;
// 等价于 Rust parse_value 的"非空 + 全 ASCII 数字 + > 0"判定,只是上界放到任意位宽(由 compareIncarnation
// 正确处理)。接收端据此决定是否拒绝该对端事件。
func validIncarnation(s string) bool {
	if s == "" {
		return false
	}
	allZero := true
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false // 非 ASCII 数字
		}
		if s[i] != '0' {
			allZero = false
		}
	}
	return !allZero // 全零(如 "0"/"000...")= 非正整数,拒绝(对齐 Rust v > 0)
}

// compareIncarnation 比较两个 ASCII 十进制 incarnation 字符串的**数值大小**,返回 -1/0/1。
// 【u128 越界修复·替代经 uint64 的比较】调用方已保证 a/b 非空且全 ASCII 数字(validIncarnation)。
// 先去前导零(规整数值表示)→ 比有效长度(短者数值小)→ 等长则按字典序(等长十进制串字典序==数值序)。
// 对任意位宽都正确且永不溢出;同 20 位定宽零填充时结果与原数值比较完全一致。
func compareIncarnation(a, b string) int {
	a = trimLeadingZeros(a)
	b = trimLeadingZeros(b)
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	return strings.Compare(a, b) // 等长十进制串:字典序 == 数值序
}

// trimLeadingZeros 去掉前导 '0'(全零则留一个 "0"),用于 compareIncarnation 规整数值表示。
func trimLeadingZeros(s string) string {
	i := 0
	for i < len(s)-1 && s[i] == '0' {
		i++
	}
	return s[i:]
}

// ════════════════════════════════════════════════════════════════════════════
// NodeRegistry —— 集群节点存活表 + 群成员目录。对照 Rust struct NodeRegistry。
// node_id → (last_seen ms, 拥有本地成员的 group 集合)。存活 = (now - last_seen) ≤ ttl。
// 数据事件刷新 last_seen;presence 刷新 last_seen + groups。时间用显式 at 传入,避免时钟耦合。
// ════════════════════════════════════════════════════════════════════════════

// groupSlot 单个群在某节点的 presence 槽:per-(node,group) LWW 的最小单元。对照 Rust GroupSlot。
type groupSlot struct {
	version int64 // 最近一次令该群状态变化的事件版本(FULL 快照版本 / delta 跃迁号)
	present bool  // 该群当前在/不在:false 为 tombstone
}

// nodeInfo 单节点状态。对照 Rust NodeInfo。
type nodeInfo struct {
	lastSeenLocal int64 // 本机接收时间(ms):仅用于存活 TTL(避免远端时钟漂移)
	// 【u128 越界修复·对照 Rust NodeInfo.incarnation: Option<u128>】远端 incarnation 以**字符串**形态
	// 保存并按数值大小比较(compareIncarnation:去前导零→比长度→等长比字典序),不经 uint64——因 20 位
	// 定宽零填充的最大值 ~1e20 超过 uint64 上限 ~1.8e19,原 uint64 比较路径会对 (1.8e19,1e20) 的对端
	// incarnation 误判非法并拒收其全部事件。字符串数值比较对任意位宽都正确,且无溢出。
	incarnation   string               // 远端 incarnation 字符串(已校验为正 ASCII 十进制);"" = 尚未知
	incarnationOK bool                 // incarnation 是否已设置(区分 "")
	fullWatermark int64                // 最近成功应用的 FULL 版本(全量基线水位)
	groups        map[string]groupSlot // 每群独立 (version, present)
	expired       bool                 // 是否已被 prune 标记为过期 tombstone
}

func freshNodeInfo(nowLocal int64) *nodeInfo {
	return &nodeInfo{
		lastSeenLocal: nowLocal,
		fullWatermark: minInt64,
		groups:        make(map[string]groupSlot),
	}
}

const minInt64 = int64(-1 << 63)

// fence incarnation 围栏(有序 fencing token):
//   - 更大 → 对端重启了新实例:重置目录与水位,返回 true;
//   - 相同 → 同实例,放行(版本去旧交给 per-group / 水位);
//   - 更旧 → 迟到的旧实例消息,拒绝(不让目录回切)。
//
// 对照 Rust NodeInfo::fence。返回 true 表示该事件应继续按版本规则应用。
// 【u128 越界修复】incarnation 改为字符串,按 compareIncarnation 做**数值大小**比较(不经 uint64)。
func (n *nodeInfo) fence(incarnation string) bool {
	if !n.incarnationOK {
		n.resetTo(incarnation)
		return true
	}
	switch cmp := compareIncarnation(incarnation, n.incarnation); {
	case cmp == 0:
		return true
	case cmp > 0:
		n.resetTo(incarnation)
		return true
	default:
		return false // 更旧 incarnation → 迟到的旧实例,拒绝
	}
}

// resetTo 切到新 incarnation:清空群槽,水位归 MIN(新实例 presence_seq 从 0 起,不被旧高水位拒)。
func (n *nodeInfo) resetTo(incarnation string) {
	n.incarnation = incarnation
	n.incarnationOK = true
	n.fullWatermark = minInt64
	n.groups = make(map[string]groupSlot)
}

// applyFull 应用一条全量快照 @version:快照内群置 present、缺席群下沉 tombstone(均不回退更新的
// delta),推进水位并回收 ≤水位 的 tombstone。对照 Rust NodeInfo::apply_full。
func (n *nodeInfo) applyFull(snapshot map[string]struct{}, version int64) {
	if version < n.fullWatermark {
		return // 比已应用的全量更旧 → 忽略
	}
	// 快照内的群:置 present@version(不回退版本更高的 delta)。
	for g := range snapshot {
		slot, exists := n.groups[g]
		if !exists {
			slot = groupSlot{version: minInt64, present: false}
		}
		if version >= slot.version {
			slot.version = version
			slot.present = true
			n.groups[g] = slot
		}
	}
	// 缺席群:若槽不比 version 新 → tombstone@version(随后被水位回收)。
	for g, slot := range n.groups {
		if _, in := snapshot[g]; !in && version >= slot.version {
			slot.version = version
			slot.present = false
			n.groups[g] = slot
		}
	}
	if version > n.fullWatermark {
		n.fullWatermark = version
	}
	// 回收 version ≤ 水位 的 tombstone(被本次全量基线覆盖);version > 水位 的 DEL delta 保留。
	wm := n.fullWatermark
	for g, slot := range n.groups {
		if !slot.present && slot.version <= wm {
			delete(n.groups, g)
		}
	}
}

// applyDelta 应用一条单群 delta @version:水位门控(陈旧增量拒)+ per-group LWW。对照 Rust apply_delta。
func (n *nodeInfo) applyDelta(group string, present bool, version int64) {
	if version <= n.fullWatermark {
		return // 早于上次全量基线 → 陈旧增量,拒(防 tombstone 被陈旧 ADD 复活)
	}
	slot, exists := n.groups[group]
	if !exists {
		slot = groupSlot{version: minInt64, present: false}
	}
	if version > slot.version {
		slot.version = version
		slot.present = present
		n.groups[group] = slot
	}
}

// hasGroup 该节点当前是否拥有 group 的本地成员(present 槽)。
func (n *nodeInfo) hasGroup(group string) bool {
	s, ok := n.groups[group]
	return ok && s.present
}

// NodeRegistry 集群节点存活表 + 群成员目录。对照 Rust struct NodeRegistry。
type NodeRegistry struct {
	ttlMillis int64
	mu        sync.Mutex
	nodes     map[string]*nodeInfo
}

// NewNodeRegistry 构造。对照 Rust NodeRegistry::new。
func NewNodeRegistry(ttl time.Duration) *NodeRegistry {
	return &NodeRegistry{
		ttlMillis: ttl.Milliseconds(),
		nodes:     make(map[string]*nodeInfo),
	}
}

// touchFenced 数据事件:**先 incarnation 围栏再刷新存活**(用本机时间),不动 groups。
// incarnation 必须非空(调用方已强制)。返回是否接受(被拒=旧实例迟到数据,应丢弃、不分发)。
// 对照 Rust touch_fenced。
func (r *NodeRegistry) touchFenced(node string, incarnation string, nowLocal int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.entry(node, nowLocal)
	if info.fence(incarnation) {
		info.lastSeenLocal = nowLocal
		info.expired = false // 收到新事件 → 复活(不再是 tombstone)
		return true
	}
	return false // 更旧 incarnation → 拒绝(不续命、不分发)
}

// applyFull 全量 presence:**先围栏再刷新存活**,围栏通过后按 (node,group) LWW 对齐快照。
// 对照 Rust NodeRegistry::apply_full。
func (r *NodeRegistry) applyFull(node string, groups map[string]struct{}, incarnation string, version, nowLocal int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.entry(node, nowLocal)
	if info.fence(incarnation) {
		info.lastSeenLocal = nowLocal
		info.expired = false
		info.applyFull(groups, version)
	}
}

// applyDelta 增量 presence(单群):先围栏再刷新存活,围栏通过后按水位门控 + per-group LWW。
// 对照 Rust NodeRegistry::apply_delta。
func (r *NodeRegistry) applyDelta(node, group string, present bool, incarnation string, version, nowLocal int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	info := r.entry(node, nowLocal)
	if info.fence(incarnation) {
		info.lastSeenLocal = nowLocal
		info.expired = false
		info.applyDelta(group, present, version)
	}
}

// entry 取(或新建)节点条目(须持锁)。
func (r *NodeRegistry) entry(node string, nowLocal int64) *nodeInfo {
	info, ok := r.nodes[node]
	if !ok {
		info = freshNodeInfo(nowLocal)
		r.nodes[node] = info
	}
	return info
}

// AliveNodes now 时刻仍存活的节点列表(按本机时钟判 TTL)。对照 Rust alive_nodes。
func (r *NodeRegistry) AliveNodes(nowLocal int64) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.nodes))
	for k, i := range r.nodes {
		if nowLocal-i.lastSeenLocal <= r.ttlMillis {
			out = append(out, k)
		}
	}
	return out
}

// IsAlive 某节点是否存活。对照 Rust is_alive。
func (r *NodeRegistry) IsAlive(node string, nowLocal int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	i, ok := r.nodes[node]
	return ok && nowLocal-i.lastSeenLocal <= r.ttlMillis
}

// NodesForGroup now 时刻"拥有该 group 本地成员"的存活节点(精确群播目标集)。对照 Rust nodes_for_group。
func (r *NodeRegistry) NodesForGroup(group string, nowLocal int64) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0)
	for k, i := range r.nodes {
		if nowLocal-i.lastSeenLocal <= r.ttlMillis && i.hasGroup(group) {
			out = append(out, k)
		}
	}
	return out
}

// stats (节点总数, 存活数, tombstone 数) 单锁内一次算出。对照 Rust stats。
func (r *NodeRegistry) stats(nowLocal int64) (int, int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	nodeCount := len(r.nodes)
	alive := 0
	for _, i := range r.nodes {
		if nowLocal-i.lastSeenLocal <= r.ttlMillis {
			alive++
		}
	}
	return nodeCount, alive, nodeCount - alive
}

// prune 处理已过期的节点;返回**本次新过期**的节点数。过期节点降级为永久 tombstone:首次过期才
// 计数 + 清群目录 + 抬水位(挡更旧 incarnation 回切 + 同 incarnation 的旧 FULL/delta 复活)。
// **incarnation 围栏永不按时间回收**(否则暂停/分区数小时后恢复的旧实例会被当全新节点接管)。
// 对照 Rust prune。
func (r *NodeRegistry) prune(nowLocal int64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	newlyExpired := 0
	for _, info := range r.nodes {
		if nowLocal-info.lastSeenLocal <= r.ttlMillis {
			info.expired = false // 仍存活(兜底复位)
			continue
		}
		if !info.expired {
			info.expired = true
			newlyExpired++
			// 抬高水位到已见最大版本,再清目录(顺序不可换)。
			retired := info.fullWatermark
			for _, s := range info.groups {
				if s.version > retired {
					retired = s.version
				}
			}
			info.fullWatermark = retired
			info.groups = make(map[string]groupSlot)
		}
		// 永久保留 incarnation + 水位 tombstone(不删条目)。
	}
	return newlyExpired
}
