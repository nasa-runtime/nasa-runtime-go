// ============================================================================
// ws/sender.go —— 出站 fan-out。对照 Rust ws/src/sender.rs(§1.4 / §11.6)。
//
// 编一次帧、共享只读 []byte 给 N 个 Outbox(零拷贝,= Rust Bytes::clone)。
// 路由优先级:group > uids > routers,再 excludes/fromClient 过滤,按 SessionId 去重。
// NASA 懒编码一次 + 共享;socket.io 按 namespace 另编文本。
// 集群 publish hook + endpoint 代际兜底用**函数字段**(集群部分后续轮次接)。
// ============================================================================

package naws

import (
	"sync"

	"nasa/naws-proto"
)

// ClusterPublishFunc 集群发布钩子:集群启用时,Send/Relay 在本地 fan-out 后再跨节点 publish。
// 对照 Rust ClusterPublish(Arc<dyn Fn(&Message, Mode)>)。Go 用函数字段。
type ClusterPublishFunc func(msg *naws_proto.Message, mode naws_proto.Mode)

// EndpointGenResolverFunc endpoint 当前代际解析器(Server 装配注入):出站投递兜底校验用(审查 R25 P1)。
// 返回 (gen, ok);ok=false 表示该 path 已不存在。对照 Rust EndpointGenResolver。
type EndpointGenResolverFunc func(path string) (uint64, bool)

// SendReport 本地 fan-out 投递报告(审查 #9:不吞 SendOutcome,聚合可观测)。对照 Rust SendReport。
type SendReport struct {
	Queued  int // 成功入队的目标数
	Dropped int // 因背压丢弃的目标数
	Closed  int // 因连接已关闭未投递的目标数
}

func (rep *SendReport) record(o SendOutcome) {
	switch o {
	case Queued:
		rep.Queued++
	case Dropped:
		rep.Dropped++
	case Closed:
		rep.Closed++
	}
}

// Sender 出站 fan-out 器。对照 Rust struct Sender。集群/代际 hook 用函数字段 + 互斥保护
// (装配期写、热路径读)。
type Sender struct {
	registry *SessionRegistry
	bridge   PayloadBridge

	mu             sync.Mutex
	clusterPublish ClusterPublishFunc      // 未注入 = 单机
	endpointGen    EndpointGenResolverFunc // 未注入 = 不校验代际(手工裸装配)
}

// NewSender 构造。对照 Rust Sender::new。
func NewSender(registry *SessionRegistry, bridge PayloadBridge) *Sender {
	return &Sender{registry: registry, bridge: bridge}
}

// setClusterPublish 框架内部:集群启动后注入跨节点发布钩子。
func (s *Sender) setClusterPublish(f ClusterPublishFunc) {
	s.mu.Lock()
	s.clusterPublish = f
	s.mu.Unlock()
}

// setEndpointGenResolver 框架内部:注入 endpoint 代际解析器(出站投递兜底;审查 R25 P1)。
func (s *Sender) setEndpointGenResolver(f EndpointGenResolverFunc) {
	s.mu.Lock()
	s.endpointGen = f
	s.mu.Unlock()
}

// Relay 客户端入站消息触发的自动转发(本地 + 跨节点)。返回**本地** fan-out 报告。
func (s *Sender) Relay(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	report := s.fanOut(msg, mode)
	s.publishCluster(msg, mode)
	return report
}

// Send 服务端主动推送(本地 + 跨节点;不经 InboundPolicy)。返回**本地** fan-out 报告。
func (s *Sender) Send(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	report := s.fanOut(msg, mode)
	s.publishCluster(msg, mode)
	return report
}

// SendLocal **仅本地** fan-out,不跨节点 publish。集群收到对端事件后调,防 ping-pong 回环。
func (s *Sender) SendLocal(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	return s.fanOut(msg, mode)
}

func (s *Sender) publishCluster(msg *naws_proto.Message, mode naws_proto.Mode) {
	s.mu.Lock()
	hook := s.clusterPublish
	s.mu.Unlock()
	if hook != nil {
		hook(msg, mode)
	}
}

func (s *Sender) fanOut(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	var report SendReport
	targets := s.resolveTargets(msg)
	if len(targets) == 0 {
		return report
	}
	// NASA 整帧:**懒编码**——只有存在 NASA 目标时才编一次(全 socket.io 目标时不浪费;审查 P2#11)。
	// 编出的 nasaFrame 在多个目标间**共享只读切片**(零拷贝 = Bytes::clone)。
	var nasaFrame []byte
	nasaEncoded := false
	// socket.io 目标:文本包按**目标会话的 namespace** 另编(§11.2)。
	// bridge.Outbound 只依赖 msg,可跨 namespace 复用(只 namespace 前缀不同)。
	var sioArg string
	sioArgComputed := false

	for _, sess := range targets {
		switch sess.Protocol() {
		case ProtocolNasa:
			if !nasaEncoded {
				payload, err := msg.Encode(mode)
				if err != nil {
					// 编码失败:整批放弃(对齐 Rust——一条消息编不出来,后续目标也编不出)。
					return report
				}
				nasaFrame = EncodeFrame(FrameEvent, mode.Ordinal(), payload)
				nasaEncoded = true
			}
			// 共享同一 nasaFrame 切片头给该目标(底层字节不复制)。
			report.record(sess.sendBusiness(nasaFrame))
		default: // ProtocolSocketIo
			if !sioArgComputed {
				sioArg = s.sioArg(msg)
				sioArgComputed = true
			}
			text := buildSioEvent(msg, sess.SioNamespace(), sioArg)
			report.record(sess.sendBusiness([]byte(text)))
		}
	}
	return report
}

// sioArg 用 PayloadBridge 把 msg.Payload 翻成 socket.io EVENT 的 arg(JSON 文本)。
func (s *Sender) sioArg(msg *naws_proto.Message) string {
	event := sioEventName(msg)
	return s.bridge.Outbound(event, msg.Payload)
}

// resolveTargets 路由解析:group 优先 → uids → routers → excludes(按 uid)→ fromClient(按 session id),
// 按 SessionId 去重。对照 Rust resolve_targets。
func (s *Sender) resolveTargets(msg *naws_proto.Message) []*Session {
	reg := s.registry

	// 1) 选 id 集合(group > uids > routers),按 SessionId 去重(map[string]struct{})。
	ids := make(map[string]struct{})
	group := strPtrNonEmpty(msg.Group)
	switch {
	case group != "":
		for _, id := range reg.IDsByGroup(group) {
			ids[id] = struct{}{}
		}
	case len(present(msg.UIDs)) > 0:
		for _, uid := range present(msg.UIDs) {
			for _, id := range reg.IDsByUID(uid) {
				ids[id] = struct{}{}
			}
		}
	case len(present(msg.Routers)) > 0:
		for _, r := range present(msg.Routers) {
			for _, id := range reg.IDsByEndpoint(r) {
				ids[id] = struct{}{}
			}
		}
	default:
		return nil
	}

	// 2) 过滤器
	routerSet := toSet(present(msg.Routers))   // nil = 无 router 过滤
	excludeSet := toSet(present(msg.Excludes)) // nil = 无 exclude
	fromClient := strPtrNonEmpty(msg.FromClient)

	// endpoint 代际兜底(审查 R25 P1):已 replace/unregister 的旧代际会话不再接收服务端推送。
	// 当前代际按 path 缓存,每条消息每个 path 最多查一次。
	s.mu.Lock()
	genResolver := s.endpointGen
	s.mu.Unlock()
	genCache := make(map[string]genCacheEntry)

	out := make([]*Session, 0, len(ids))
	for id := range ids {
		sess, ok := reg.byIDArc(id)
		if !ok {
			continue
		}
		// 生命周期门禁(审查 R20 P1 + R30 P1):仅 ready(authenticated 且阶段就绪)会话可达
		// fan-out——鉴权 pending 与 Connecting(onConnect 未完成)都跳过。
		if !sess.readyForFanout() {
			continue
		}
		// endpoint 代际兜底校验。
		if genResolver != nil {
			if boundGen, ok := sess.boundGeneration(); ok {
				if path := sess.Endpoint(); path != "" {
					ce, cached := genCache[path]
					if !cached {
						g, exists := genResolver(path)
						ce = genCacheEntry{gen: g, present: exists}
						genCache[path] = ce
					}
					if !ce.present || ce.gen != boundGen {
						continue // 旧代际:不投递
					}
				}
			}
		}
		// router 过滤:目标 endpoint 必须在 routers 集合内。
		if routerSet != nil {
			ep := sess.Endpoint()
			if _, ok := routerSet[ep]; !ok || ep == "" {
				continue
			}
		}
		// excludes 过滤:按 uid 排除。
		if excludeSet != nil {
			if uid := sess.UID(); uid != "" {
				if _, ex := excludeSet[uid]; ex {
					continue
				}
			}
		}
		// fromClient 过滤:不回投发起者自己(按 session id)。
		if fromClient != "" && sess.ID() == fromClient {
			continue
		}
		out = append(out, sess)
	}
	return out
}

type genCacheEntry struct {
	gen     uint64
	present bool
}

// sioEventName socket.io 事件名 = events[0](首个非空);缺省 "message"。对照 Rust sio_event_name。
func sioEventName(msg *naws_proto.Message) string {
	for _, e := range msg.Events {
		if e != nil && *e != "" {
			return *e
		}
	}
	return "message"
}

// buildSioEvent 拼 socket.io EVENT 文本帧:42[...]。默认 namespace "/" 不加前缀;
// 非默认形如 42/ws/chat,["tick",<arg>]。对照 Rust build_sio_event。
func buildSioEvent(msg *naws_proto.Message, namespace, arg string) string {
	event := sioEventName(msg)
	if namespace == "/" {
		return "42[" + jsonQuote(event) + "," + arg + "]"
	}
	return "42" + namespace + ",[" + jsonQuote(event) + "," + arg + "]"
}

// present 取数组里"非 nil 非空"的元素;整个字段缺失/空数组 → nil。对照 Rust present。
func present(v []*string) []string {
	if len(v) == 0 {
		return nil
	}
	out := make([]string, 0, len(v))
	for _, e := range v {
		if e != nil && *e != "" {
			out = append(out, *e)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// strPtrNonEmpty *string → 非空字符串(nil/空 → "")。
func strPtrNonEmpty(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// toSet []string → set;空 → nil(便于"无过滤"判定)。
func toSet(v []string) map[string]struct{} {
	if len(v) == 0 {
		return nil
	}
	m := make(map[string]struct{}, len(v))
	for _, x := range v {
		m[x] = struct{}{}
	}
	return m
}
