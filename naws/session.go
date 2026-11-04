// ============================================================================
// ws/session.go —— 连接状态对象 + 出站队列(背压接口)+ 生命周期相位机。
// 对照 Rust ws/src/session.rs(§2.3 内部可变性 / §11.3 背压 / §11.6 索引)。
//
// 【地道 Go vs Rust 三处关键差异】
//  1. GC 免破环:Rust 用 Arc<Session> 流转、Weak<SessionRegistry> 防 Arc 环;Go 直接用
//     *Session / *SessionRegistry 裸指针,GC 自动回收,无需 Arc/Weak,registry↔session
//     互指也不会泄漏。
//  2. Outbox 用 sync.Cond 而非 Rust 的 tokio Notify:Notify 必须"先登记 notified() 再查队列"
//     防丢唤醒;Go 的 Cond.Wait() 原子地"释放锁+挂起",被 Signal 唤醒后重新持锁返回,只要
//     遵循标准 `for !cond { Wait() }` 循环就天然无丢唤醒——不照抄 Notify 的"先登记后查"。
//  3. defer+recover 替代 RAII Drop / catch_unwind:回调 panic 隔离用 defer recover(本文件
//     的相位转换不跑业务回调,回调隔离在 endpoint/server 轮次)。
// ============================================================================

package naws

import (
	"sync"
	"sync/atomic"

	"nasa/naws-proto"
)

// ── Transport / Protocol / 背压策略 / 发送结果 / 群跃迁 ──────────────────────

// Transport 连接传输层。对照 Rust enum Transport。
type Transport uint8

const (
	TransportTCP Transport = iota
	TransportWS
)

// Protocol 连接所用 wire 协议:NASA 原生二进制帧 / socket.io 文本包。
// fan-out 时按它决定给该会话发二进制帧还是 socket.io 文本(§11.2)。对照 Rust enum Protocol。
type Protocol uint8

const (
	ProtocolNasa Protocol = iota
	ProtocolSocketIo
)

// BackpressurePolicy 出站背压策略(§11.3)。队列满时如何取舍**业务帧**;控制帧不受此限。
// 不提供 Block 策略:fan-out 是单生产者顺序遍历 N 个 Outbox,阻塞会让一个慢接收端拖垮所有
// 接收端(队头阻塞)。对照 Rust enum BackpressurePolicy。
type BackpressurePolicy uint8

const (
	// DropNew 队列满:丢弃新到的业务帧(默认,保留较旧帧连续性)。
	DropNew BackpressurePolicy = iota
	// DropOldest 队列满:淘汰队首最旧未发帧给新帧腾位(行情快照:最新优先)。
	DropOldest
)

// SendOutcome 出站发送结果(§11.3:send 不能忽略返回)。对照 Rust enum SendOutcome。
type SendOutcome uint8

const (
	// Queued 已入队。
	Queued SendOutcome = iota
	// Dropped 队列满,按策略丢弃了某一帧。
	Dropped
	// Closed 连接已关闭。
	Closed
)

// GroupDelta 本节点某 group 本地成员数的跨 0/1 边界事件(集群增量 presence 用)。
// 对照 Rust enum GroupDelta。
type GroupDelta uint8

const (
	// GroupGained 本节点首次拥有该群成员(0→1)。
	GroupGained GroupDelta = iota
	// GroupLost 本节点最后一个该群成员离开(1→0)。
	GroupLost
)

// ── 生命周期相位 ────────────────────────────────────────────────────────────

// 生命周期阶段:保证 onConnect/onDisconnect 对同一会话**严格串行**且 onDisconnect exactly-once。
// 所有转换在 lifecycle 锁内完成(回调本身在锁外执行)。对照 Rust mod phase。
//
//	Pending → Connecting → Active → Closed
//	              └→ ClosingDuringConnect → Closed
const (
	phasePending           uint32 = 0 // 初始(未开始 onConnect)。
	phaseConnecting        uint32 = 1 // onConnect 正在执行(尚未返回)。
	phaseActive            uint32 = 2 // onConnect 已完成,会话正常活跃。
	phaseClosingDuringConn uint32 = 3 // onConnect 执行期间被外部下线:onDisconnect 延迟到 finishConnect 触发。
	phaseClosed            uint32 = 4 // 终态。
)

// 控制帧队列的(条数, 字节)上限。控制帧极少且小;溢出意味对端已不读(连接实为死),
// 此时淘汰队首旧控制帧(保留较新的 CLOSE 等)并计数,避免无界堆积形成 DoS。对照 Rust CONTROL_CAP。
const (
	controlCap     = 1024
	controlByteCap = 8 * 1024 * 1024
)

// ── Outbox:自管双队列 + sync.Cond 背压 ─────────────────────────────────────

// Outbox 每连接出站队列。自管双队列(非 channel):
//   - control 优先且不被业务淘汰;business 条数+字节双限 + DropNew/DropOldest;
//   - 暴露丢弃指标(§11.3)。
//
// 【为什么用 Cond 而非 Rust Notify】见文件头注释②。Recv 走标准
// `for 队列空 && !closed { cond.Wait() }`,Send* 改完队列后 cond.Signal()。Cond.Wait 原子
// 释放锁并挂起,杜绝"查空→漏唤醒→永久挂起"——无需 Notify 的"先登记 notified() 再查"那套。
//
// 【与 Rust 的 senders 引用计数差异】Rust 用 Arc senders 计数 + Drop 触发 close;Go 没有确定性
// 析构,改为**显式 Close()**(由 cleanup / writer 收尾调用)。多个生产者持同一 *Outbox 指针即可,
// 不需要克隆计数(GC 管理)。
type Outbox struct {
	mu   sync.Mutex
	cond *sync.Cond

	control       [][]byte
	controlBytes  int
	business      [][]byte
	businessBytes int

	cap     int // business 条数上限
	byteCap int // business 字节上限(防小帧多条 / 大帧少条两类积压)
	policy  BackpressurePolicy

	closed  bool
	dropped uint64 // 因背压丢弃(业务被丢 + 控制溢出淘汰);Cond 保护下读写,另设原子读取器
}

// newOutbox 构造。cap=business 条数上限;byteCap=business 字节上限;policy=满时取舍。
func newOutbox(capN, byteCap int, policy BackpressurePolicy) *Outbox {
	o := &Outbox{
		cap:     max(capN, 1),
		byteCap: max(byteCap, 1),
		policy:  policy,
	}
	o.cond = sync.NewCond(&o.mu)
	return o
}

// businessOver 判断业务队列是否已超 条数/字节 上限(须持锁调用)。
func (o *Outbox) businessOver(extra int) bool {
	return len(o.business) >= o.cap || o.businessBytes+extra > o.byteCap
}

// SendBusiness 业务帧:超 条数/字节 上限则按策略取舍(DropNew 丢新 / DropOldest 淘汰队首)。
// **不会**淘汰控制帧(两队列分离)。对照 Rust Outbox::send_business。
func (o *Outbox) SendBusiness(frame []byte) SendOutcome {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return Closed
	}
	n := len(frame)
	if o.businessOver(n) {
		switch o.policy {
		case DropNew:
			o.dropped++
			return Dropped
		case DropOldest:
			// 淘汰队首业务帧直到放得下;若单帧本身超字节上限则放弃新帧。
			for o.businessOver(n) {
				if len(o.business) == 0 {
					o.dropped++
					return Dropped // 单帧 > byteCap,放不下
				}
				old := o.business[0]
				o.business[0] = nil // 释放底层引用,助 GC
				o.business = o.business[1:]
				o.businessBytes -= len(old)
				o.dropped++
			}
		}
	}
	o.businessBytes += n
	o.business = append(o.business, frame)
	o.cond.Signal() // 唤醒可能在 Recv 中挂起的 writer
	return Queued
}

// SendControl 控制帧(AUTH_RESP/PONG/CLOSE):进**优先**队列、writer 先发;独立(大)上限保证
// 正常情况不丢,溢出(对端不读)时淘汰队首旧控制帧防 DoS。对照 Rust Outbox::send_control。
func (o *Outbox) SendControl(frame []byte) SendOutcome {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return Closed
	}
	n := len(frame)
	for len(o.control) >= controlCap || o.controlBytes+n > controlByteCap {
		if len(o.control) == 0 {
			return Dropped // 单帧 > 控制上限
		}
		old := o.control[0]
		o.control[0] = nil
		o.control = o.control[1:]
		o.controlBytes -= len(old)
		o.dropped++
	}
	o.controlBytes += n
	o.control = append(o.control, frame)
	o.cond.Signal()
	return Queued
}

// Recv 取下一帧:**控制帧优先**,其次业务帧;两者皆空且未关闭则挂起。
// 已 Close 且队列排空后返回 (nil, false)。对照 Rust OutboxReceiver::recv。
//
// 【Cond 标准模式】持锁后 `for 两队列皆空 && !closed { cond.Wait() }`:Wait 原子释放锁挂起,
// 被 Signal 唤醒后重新持锁、循环重判条件(防虚假唤醒)。返回前在锁内取帧,绝不丢唤醒。
func (o *Outbox) Recv() ([]byte, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for {
		if len(o.control) > 0 {
			f := o.control[0]
			o.control[0] = nil
			o.control = o.control[1:]
			o.controlBytes -= len(f)
			return f, true
		}
		if len(o.business) > 0 {
			f := o.business[0]
			o.business[0] = nil
			o.business = o.business[1:]
			o.businessBytes -= len(f)
			return f, true
		}
		if o.closed {
			return nil, false // 排空 + 已关闭 → 结束
		}
		o.cond.Wait()
	}
}

// Close 主动关闭:置 closed + 唤醒所有挂起的 Recv 让其收尾(writer 把已入队帧含 CLOSE 排空后
// Recv 返回 false 退出)。对照 Rust Outbox::close。用 Broadcast 确保多 writer 场景全部唤醒。
func (o *Outbox) Close() {
	o.mu.Lock()
	o.closed = true
	o.cond.Broadcast()
	o.mu.Unlock()
}

// Dropped 累计因背压丢弃的帧数(业务被丢 + 控制溢出淘汰;可观测)。
func (o *Outbox) Dropped() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.dropped
}

// ── Session:连接会话(纯状态) ─────────────────────────────────────────────

// boundEndpoint 会话在**鉴权时绑定**的 endpoint 快照(审查 R25 P1):onConnect/onDisconnect 与
// EVENT 分派始终用它,绝不在断连时按 path 重新解析当前 endpoint——保证 hook 成对、旧会话不执行
// 新 endpoint 代码。
type boundEndpoint struct {
	generation uint64
	endpoint   *Endpoint
}

// Session 连接会话(纯状态)。全程以 *Session 流转(GC 管理,无需 Arc)。
// 对照 Rust struct Session。框架内部构造(newSession,包级私有):业务不得自行造 Session 并注册,
// 否则可绕过鉴权/生命周期不变量。
type Session struct {
	id        string
	transport Transport
	protocol  Protocol

	// onceset 一组"鉴权时设一次"的字段。Go 无 OnceLock,用 lifecycle 锁 + 已设标志保证一次性
	// (这些字段只在握手/鉴权路径写,读多写一,放在 setOnce 下统一处理)。
	once         sync.Mutex
	uid          string
	uidSet       bool
	endpoint     string
	endpointSet  bool
	bound        *boundEndpoint
	sioNamespace string
	sioNsSet     bool

	authenticated atomic.Bool

	// closed 连接已进入清理(cleanup 先置位再清索引):置位后拒绝 joinGroup/send 等,
	// 防晚结束的 async handler 重建幽灵 group / 写失效索引(审查 R2#2)。
	closed atomic.Bool

	// closeNotify **连接级关闭通知**(审查 R26 P1):首位 cleanup 关闭它,读循环 select 之即退。
	// Rust 用 CancellationToken;Go 用 close(chan) 的 level-triggered 语义(多次读都立即返回)。
	closeNotify     chan struct{}
	closeNotifyOnce sync.Once

	// phase 生命周期阶段(转换全在 lifecycle 锁内,回调在锁外):保证 onConnect/onDisconnect
	// 严格串行、onDisconnect exactly-once。用 atomic 存值(锁内写,锁外只读快照)。
	phase atomic.Uint32

	// lifecycle 生命周期锁:joinGroup/leaveGroup 与 cleanup(置 closed + 注销)互斥,消除
	// "join 检查通过 → 被切走 → cleanup 注销 → join 续写 by_group" 的幽灵索引竞态(审查 R5#2)。
	lifecycle sync.Mutex

	groupsMu sync.Mutex
	groups   map[string]struct{}

	outbox *Outbox

	// registry 指回 Registry(裸指针即可,GC 免破环;Rust 用 Weak 防 Arc 环)。
	registry *SessionRegistry

	// bridge payload 桥接:send_event 据**会话协议**编码出站(NASA 帧 / socket.io 文本)。
	bridge PayloadBridge

	// maxFrame 单帧出站上限:所有业务发送入口在入队前统一拦截(审查 R20 P2)。
	maxFrame int

	// oversizeDropped 因超过 maxFrame 被拦截的帧数(业务+控制都计;可观测)。
	oversizeDropped atomic.Uint64
}

// newSession 框架内部构造(包级私有,审查 R12 P1)。供后续 server/client 轮次复用。
func newSession(
	id string,
	transport Transport,
	protocol Protocol,
	outbox *Outbox,
	registry *SessionRegistry,
	bridge PayloadBridge,
	maxFrame int,
) *Session {
	return &Session{
		id:          id,
		transport:   transport,
		protocol:    protocol,
		closeNotify: make(chan struct{}),
		groups:      make(map[string]struct{}),
		outbox:      outbox,
		registry:    registry,
		bridge:      bridge,
		maxFrame:    max(maxFrame, 1),
	}
}

// ── Session 只读访问器 ──

func (s *Session) ID() string           { return s.id }
func (s *Session) Transport() Transport { return s.transport }
func (s *Session) Protocol() Protocol   { return s.protocol }

func (s *Session) UID() string {
	s.once.Lock()
	defer s.once.Unlock()
	return s.uid
}

func (s *Session) Endpoint() string {
	s.once.Lock()
	defer s.once.Unlock()
	return s.endpoint
}

func (s *Session) Authenticated() bool { return s.authenticated.Load() }

// IsClosed 是否已进入清理(closed)。closed 后 joinGroup/send 等被拒。
func (s *Session) IsClosed() bool { return s.closed.Load() }

// Groups 当前群列表快照。
func (s *Session) Groups() []string {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	out := make([]string, 0, len(s.groups))
	for g := range s.groups {
		out = append(out, g)
	}
	return out
}

// GroupCount 当前群数(供上限检查)。
func (s *Session) GroupCount() int {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	return len(s.groups)
}

func (s *Session) inGroup(g string) bool {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	_, ok := s.groups[g]
	return ok
}

// SioNamespace socket.io 会话连接的 namespace(默认 "/")。出站 sio 事件按此成帧。
func (s *Session) SioNamespace() string {
	s.once.Lock()
	defer s.once.Unlock()
	if s.sioNsSet {
		return s.sioNamespace
	}
	return "/"
}

// OversizeDropped 因超过出站 maxFrame 被拦截的帧累计数(可观测)。
func (s *Session) OversizeDropped() uint64 { return s.oversizeDropped.Load() }

// ── Session 框架内部 setter(包级私有,审查 R12 P1) ──

// setUID 鉴权时设一次 uid。业务(尤其鉴权回调)不得改 uid。
func (s *Session) setUID(uid string) {
	s.once.Lock()
	defer s.once.Unlock()
	if !s.uidSet {
		s.uid = uid
		s.uidSet = true
	}
}

func (s *Session) setEndpoint(ep string) {
	s.once.Lock()
	defer s.once.Unlock()
	if !s.endpointSet {
		s.endpoint = ep
		s.endpointSet = true
	}
}

// bindEndpoint 鉴权时绑定 endpoint 快照(generation + *Endpoint;审查 R25 P1)。
func (s *Session) bindEndpoint(generation uint64, ep *Endpoint) {
	s.once.Lock()
	defer s.once.Unlock()
	if s.bound == nil {
		s.bound = &boundEndpoint{generation: generation, endpoint: ep}
	}
}

func (s *Session) boundEndpoint() *boundEndpoint {
	s.once.Lock()
	defer s.once.Unlock()
	return s.bound
}

// boundGeneration 绑定代际(出站投递兜底校验用)。返回 (gen, ok)。
func (s *Session) boundGeneration() (uint64, bool) {
	b := s.boundEndpoint()
	if b == nil {
		return 0, false
	}
	return b.generation, true
}

func (s *Session) setSioNamespace(ns string) {
	s.once.Lock()
	defer s.once.Unlock()
	if !s.sioNsSet {
		s.sioNamespace = ns
		s.sioNsSet = true
	}
}

// setAuthenticated 鉴权结果落地。业务不得自行改认证态。
func (s *Session) setAuthenticated(v bool) { s.authenticated.Store(v) }

// closedChan 连接级关闭通知(level-triggered):读循环 select 之,外部 cleanup 即退。
func (s *Session) closedChan() <-chan struct{} { return s.closeNotify }

// ── 生命周期相位机(锁内转换,回调锁外) ──────────────────────────────────────

// beginConnect 进入 Connecting(即将执行 onConnect)。须在 setAuthenticated **之前**调——
// 保证"authenticated=true 而 phase 仍 Pending"窗口不存在。返回 false = 会话已被并发下线,
// 调用方跳过 onConnect。对照 Rust begin_connect。
func (s *Session) beginConnect() bool {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.IsClosed() {
		return false
	}
	s.phase.Store(phaseConnecting)
	return true
}

// finishConnect onConnect 返回后调:
//   - Connecting → Active:正常路径,返回 false;
//   - ClosingDuringConnect → Closed:onConnect 期间被外部下线(逻辑注销已完成、onDisconnect
//     被延迟)——返回 **true**,调用方**此刻**触发 exactly-once 的 onDisconnect。
//
// 对照 Rust finish_connect。返回 true 时调用方**必须**补触发 onDisconnect。
func (s *Session) finishConnect() bool {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	switch s.phase.Load() {
	case phaseConnecting:
		s.phase.Store(phaseActive)
		return false
	case phaseClosingDuringConn:
		s.phase.Store(phaseClosed)
		return true
	default:
		return false
	}
}

// readyForFanout 会话是否可作为 fan-out 目标(审查 R30 P1):authenticated + 未关闭 + 阶段就绪。
// Connecting(onConnect 尚未完成)**不可达**——业务初始化未完成前不得投递业务消息。
// Pending + authenticated 仅手工裸装配可达,按就绪兼容。对照 Rust ready_for_fanout。
func (s *Session) readyForFanout() bool {
	if !s.Authenticated() || s.IsClosed() {
		return false
	}
	p := s.phase.Load()
	return p == phaseActive || p == phasePending
}

// closeOutbox 框架内部:cleanup 主动关闭出站队列(writer 排空已入队帧后退出)。
func (s *Session) closeOutbox() { s.outbox.Close() }

// ── 出站(收口闸门) ────────────────────────────────────────────────────────

// frameOverLimit 出站单帧上限,**按协议区分口径**(审查 R21 P1):
//   - NASA:maxFrame 约束内层 declared 长度(type+mode+payload),整帧 = declared+4B 头,
//     故上限 = maxFrame + 4;
//   - socket.io:文本无长度头,文本字节数即口径,不放宽 4 字节。
func (s *Session) frameOverLimit(totalLen int) bool {
	switch s.protocol {
	case ProtocolNasa:
		return totalLen > s.maxFrame+4
	default: // ProtocolSocketIo
		return totalLen > s.maxFrame
	}
}

// noteOversize 超限丢弃:计数 + 限频(2 的幂)预留(本核心层不引日志库,仅计数;server 轮次接 warn)。
func (s *Session) noteOversize() {
	s.oversizeDropped.Add(1)
}

// sendControl 发**控制**帧(AUTH_RESP/PONG/CLOSE/握手):进优先队列,writer 先发。
// closed 后一律 Closed。包级私有(审查 R14 P1):控制帧只由框架发,业务无法伪造。
func (s *Session) sendControl(frame []byte) SendOutcome {
	if s.IsClosed() {
		return Closed
	}
	if s.frameOverLimit(len(frame)) {
		s.noteOversize()
		return Dropped
	}
	return s.outbox.SendControl(frame)
}

// sendBusiness 发**业务**帧(整帧)。包级私有(审查 R16 P0):业务只能经 SessionHandle.SendEvent
// (框架编码、帧类型恒 EVENT)。两道统一闸门:鉴权 pending 拒绝 + 出站 maxFrame 拦截(审查 R20)。
func (s *Session) sendBusiness(frame []byte) SendOutcome {
	if s.IsClosed() {
		return Closed
	}
	if !s.Authenticated() {
		return Dropped // 鉴权 pending:业务帧不可达(R20 P1)
	}
	if s.frameOverLimit(len(frame)) {
		s.noteOversize()
		return Dropped
	}
	return s.outbox.SendBusiness(frame)
}

// encodeAndSendEvent 按**会话协议**编码并发一条业务 EVENT 给本会话(供 SessionHandle.SendEvent
// 复用,与 fan_out 单会话编码一致;审查 R18 P1):
//   - NASA → JSON_BYTES EVENT 帧;
//   - socket.io → 经 PayloadBridge + namespace 生成标准 42[...] 文本。
func (s *Session) encodeAndSendEvent(event string, payload []byte) SendOutcome {
	// 早退顺序按语义(审查 R22 P2):先 closed(→Closed)/ 未认证(→Dropped),再谈 oversize。
	if s.IsClosed() {
		return Closed
	}
	if !s.Authenticated() {
		return Dropped
	}
	// **编码前**预检**仅限 NASA**(审查 R22 P2):NASA payload 原样进 JSON 信封,编码后只会更大;
	// socket.io 必须先过 bridge(可压缩/替换 payload),按原始大小预判会误杀,交给 sendBusiness 精检。
	if s.protocol == ProtocolNasa && len(payload) > s.maxFrame {
		s.noteOversize()
		return Dropped
	}
	ev := event
	msg := &naws_proto.Message{
		Events:  []*string{&ev},
		Payload: payload,
	}
	var frame []byte
	switch s.protocol {
	case ProtocolNasa:
		body, err := msg.Encode(naws_proto.JsonBytes)
		if err != nil {
			// 编码失败 → 丢帧(对齐 fan_out),不发空 payload 的"毒帧"。
			return Dropped
		}
		frame = EncodeFrame(FrameEvent, wireModeJSON, body)
	default: // ProtocolSocketIo
		arg := s.bridge.Outbound(event, payload)
		frame = []byte(buildSioEvent(msg, s.SioNamespace(), arg))
	}
	return s.sendBusiness(frame)
}

// sendEndpointRemovedClose endpoint 下线/替换时向本会话发协议化的关闭通知(审查 R25 P1)。
// 须在 cleanup **之前**调用(cleanup 置 closed 后控制帧不再入队)。
func (s *Session) sendEndpointRemovedClose() {
	switch s.protocol {
	case ProtocolNasa:
		reason := "endpoint removed or replaced"
		cr := &naws_proto.CloseReason{Code: naws_proto.CodeEndpointRemoved, Reason: &reason}
		if body, err := cr.Encode(naws_proto.VarintTlv); err == nil {
			s.sendControl(EncodeFrame(FrameClose, wireModeVarint, body))
		}
	default: // ProtocolSocketIo:socket.io DISCONNECT,由 socketio 轮次实现具体文本
		// 核心层不引 socketio;此处留空,server/socketio 轮次接入。
	}
}

// ── 群组(经 Registry 同步索引 + 0/1 跃迁 hook) ─────────────────────────────

// JoinGroup 加入群组:同步更新自身集合 + Registry by_group 索引。
// 若该群在本节点是 0→1 跃迁,触发 group_change(Gained)→ 集群增量 presence。对照 Rust join_group。
func (s *Session) JoinGroup(group string) {
	// 在 lifecycle 锁内决定 gained:closed 检查 + by_id 身份确认 + 本地集合 + by_group 写,
	// 与 cleanup 互斥,杜绝幽灵索引竞态(审查 R5#2)。hook 放锁后再触发。
	var fireVersion int64
	fire := false
	func() {
		s.lifecycle.Lock()
		defer s.lifecycle.Unlock()
		if s.IsClosed() {
			return
		}
		reg := s.registry
		if reg == nil {
			return
		}
		// **先**确认权威表中该 ID 就是本 Session(指针相等替代 Rust 的 Arc::ptr_eq)——不仅是
		// "存在该 ID",否则一个同 ID、注册被拒的 Session 可冒充权威者写进 by_group(审查 R9 P1)。
		if !reg.isAuthoritative(s) {
			return
		}
		s.groupsMu.Lock()
		_, exists := s.groups[group]
		if !exists {
			s.groups[group] = struct{}{}
		}
		s.groupsMu.Unlock()
		if exists {
			return
		}
		// 在 registry 内插入 + 判跃迁 + 取版本号(同 group 的并发 Gained/Lost 被 registry 锁串行化)。
		if v, ok := reg.groupInsertLocked(group, s.id); ok {
			fireVersion = v
			fire = true
		}
	}()
	if fire {
		s.registry.fireGroupChange(group, GroupGained, fireVersion)
	}
}

// LeaveGroup 离开群组。对照 Rust leave_group。
func (s *Session) LeaveGroup(group string) {
	var fireVersion int64
	fire := false
	func() {
		s.lifecycle.Lock()
		defer s.lifecycle.Unlock()
		if s.IsClosed() {
			return
		}
		s.groupsMu.Lock()
		_, exists := s.groups[group]
		if exists {
			delete(s.groups, group)
		}
		s.groupsMu.Unlock()
		if !exists {
			return
		}
		reg := s.registry
		if reg == nil {
			return
		}
		if v, ok := reg.groupRemoveLocked(group, s.id); ok {
			fireVersion = v
			fire = true
		}
	}()
	if fire {
		s.registry.fireGroupChange(group, GroupLost, fireVersion)
	}
}

// cleanup 框架内部:连接清理——在 lifecycle 锁内置 closed + 注销(与 join/leave 互斥)。
// 返回"调用方是否应**此刻**触发 onDisconnect"。裁决规则(审查 R25/R28 P1):
//   - 仅**首位关闭者**有资格(exactly-once 第一道闸);
//   - Active → 返回 true(正常路径,立即触发);
//   - Connecting(onConnect 尚在执行)→ 置 ClosingDuringConnect 并返回 **false**:逻辑注销
//     同步完成,但 onDisconnect 延迟到 finishConnect 触发——绝不与 onConnect 并发倒序;
//   - Pending → 按 authenticated 兼容手工裸装配。
//
// onDisconnect 与群 Lost hook 均在锁外触发。对照 Rust cleanup。
func (s *Session) cleanup() bool {
	var (
		wasAuth bool
		reg     *SessionRegistry
		lost    []groupVersion
	)
	func() {
		s.lifecycle.Lock()
		defer s.lifecycle.Unlock()
		firstCloser := !s.closed.Swap(true)
		if firstCloser {
			// 唤醒读循环立即退出(审查 R26 P1):close(chan) 是 level-triggered,后续读都立即返回。
			s.closeNotifyOnce.Do(func() { close(s.closeNotify) })
		}
		if firstCloser {
			switch s.phase.Load() {
			case phaseActive:
				s.phase.Store(phaseClosed)
				wasAuth = true // Active 仅经 begin/finishConnect 达成,authenticated 必为 true
			case phaseConnecting:
				// onConnect 执行中:延迟给 finishConnect,本调用方不触发。
				s.phase.Store(phaseClosingDuringConn)
				wasAuth = false
			case phaseClosingDuringConn, phaseClosed:
				wasAuth = false
			default: // Pending:兼容手工裸装配(真实路径必未认证)
				wasAuth = s.Authenticated()
			}
		}
		reg = s.registry
		// **始终**做身份安全注销(不以 wasAuth 为条件):未认证却已注册的也要回收;
		// 非权威条目则 unregisterLocked 自动 no-op。Lost hook 收集出来锁外发。
		if reg != nil {
			lost = reg.unregisterLocked(s)
		}
	}()
	if reg != nil {
		for _, gv := range lost {
			reg.fireGroupChange(gv.group, GroupLost, gv.version)
		}
	}
	return wasAuth
}

// ── SessionHandle:受控只读句柄 ─────────────────────────────────────────────

// SessionHandle 受控会话句柄:传给业务 endpoint handler / 生命周期 hook 的对外类型。
// 只暴露**安全**操作(查询元数据、join/leave 群、发业务帧);不暴露 newSession/setXxx/cleanup/
// sendControl 等框架内部能力(审查 R14 P1)。对照 Rust struct SessionHandle。
//
// 【封装边界】Rust 用 SessionHandle 包 Arc<Session> 只暴露安全方法;Go 同样用包装结构 + 包级
// 私有方法(小写)隐藏内部能力——业务拿到的是 *SessionHandle,无法访问 inner 的私有方法。
type SessionHandle struct {
	inner *Session
}

func newSessionHandle(inner *Session) *SessionHandle { return &SessionHandle{inner: inner} }

func (h *SessionHandle) ID() string              { return h.inner.ID() }
func (h *SessionHandle) UID() string             { return h.inner.UID() }
func (h *SessionHandle) Endpoint() string        { return h.inner.Endpoint() }
func (h *SessionHandle) Transport() Transport    { return h.inner.Transport() }
func (h *SessionHandle) Protocol() Protocol      { return h.inner.Protocol() }
func (h *SessionHandle) SioNamespace() string    { return h.inner.SioNamespace() }
func (h *SessionHandle) Groups() []string        { return h.inner.Groups() }
func (h *SessionHandle) IsClosed() bool          { return h.inner.IsClosed() }
func (h *SessionHandle) GroupCount() int         { return h.inner.GroupCount() }
func (h *SessionHandle) OversizeDropped() uint64 { return h.inner.OversizeDropped() }

func (h *SessionHandle) JoinGroup(group string)  { h.inner.JoinGroup(group) }
func (h *SessionHandle) LeaveGroup(group string) { h.inner.LeaveGroup(group) }

// SendEvent 发**业务事件**给本会话:由**框架按会话协议**编码(NASA→JSON EVENT 帧 /
// socket.io→42[...] 文本)。只接 event+payload,不接整帧——业务无法把帧类型设成 CLOSE/AUTH_RESP
// 注入控制帧(审查 R16 P0)。对照 Rust SessionHandle::send_event。
func (h *SessionHandle) SendEvent(event string, payload []byte) SendOutcome {
	return h.inner.encodeAndSendEvent(event, payload)
}
