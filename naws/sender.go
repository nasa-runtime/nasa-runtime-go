package naws

import (
	"errors"
	"math"
	"sync"

	"nasa/naws-proto"
)

var (
	ErrFanoutLimit      = errors.New("socket fan-out exceeds its local target limit")
	ErrFanoutConfig     = errors.New("socket fan-out configuration is invalid")
	ErrFanoutFrameLimit = errors.New("socket fan-out native frame exceeds its length limit")
)

// ClusterPublishFunc 接收本地发送后的消息，以便按集群规则转发。
type ClusterPublishFunc func(msg *naws_proto.Message, mode naws_proto.Mode)

// EndpointGenResolverFunc 返回端点的当前代际及其是否仍存在。
type EndpointGenResolverFunc func(path string) (uint64, bool)

// SendReport 汇总实际尝试的本地队列结果。
type SendReport struct {
	Queued  int // 成功入队的目标数
	Dropped int // 因背压丢弃的目标数
	Closed  int // 因连接已关闭未投递的目标数
}

// record 业务作用：按队列实际接管、丢弃或关闭结果累计本地发送报告。
// 参数说明：
// - o：某个已尝试目标的入队结果。
// 返回：无返回值。对应计数增加一次。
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

// Sender 选择本地会话并提供原生和 Socket.IO 投递。
type Sender struct {
	registry *SessionRegistry
	bridge   PayloadBridge

	mu             sync.Mutex
	clusterPublish ClusterPublishFunc      // 未注入 = 单机
	endpointGen    EndpointGenResolverFunc // 由宿主装配代际查询。
}

// NewSender 业务作用：绑定投递所用的会话索引和协议载荷转换。
// 参数说明：
// - registry：当前服务的权威会话索引。
// - bridge：将业务正文转换为 Socket.IO 文本的适配器。
// 返回：使用指定索引和转换的本地发送器。
func NewSender(registry *SessionRegistry, bridge PayloadBridge) *Sender {
	return &Sender{
		registry: registry,
		bridge:   bridge,
	}
}

// setClusterPublish 业务作用：由宿主为发送器安装集群转发入口。
// 参数说明：
// - f：接受已授权转发消息的集群回调。
// 返回：无返回值。后续发送读取新入口。
func (s *Sender) setClusterPublish(f ClusterPublishFunc) {
	s.mu.Lock()
	s.clusterPublish = f
	s.mu.Unlock()
}

// setEndpointGenResolver 业务作用：为本地投递安装端点身份复验。
// 参数说明：
// - f：宿主对端点当前代际的查询入口。
// 返回：无返回值。后续解析按新的端点代际查询过滤会话。
func (s *Sender) setEndpointGenResolver(f EndpointGenResolverFunc) {
	s.mu.Lock()
	s.endpointGen = f
	s.mu.Unlock()
}

// Relay 业务作用：转发宿主已允许的客户消息到本地及集群目标。
// 参数说明：
// - msg：已经取得路由权威的入站消息。
// - mode：本地及集群共用的原生信封编码模式。
// 返回：本地已尝试队列的入队报告。
func (s *Sender) Relay(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	report := s.fanOut(msg, mode)
	s.publishCluster(msg, mode)
	return report
}

// Send 业务作用：从受信宿主主动发起本地及集群推送。
// 参数说明：
// - msg：宿主按业务权限构造的完整推送消息。
// - mode：本地及集群共用的原生信封编码模式。
// 返回：本地已尝试队列的入队报告。
func (s *Sender) Send(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	report := s.fanOut(msg, mode)
	s.publishCluster(msg, mode)
	return report
}

// SendLocal 业务作用：接收集群消息或服务内推送时仅向本地会话投递，避免转发回环。
// 参数说明：
// - msg：包含本地路由和业务正文的消息。
// - mode：原生会话使用的信封编码模式。
// 返回：本地已尝试队列的入队报告。
func (s *Sender) SendLocal(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	return s.fanOut(msg, mode)
}

// SendLocalBounded 业务作用：在尝试任何本地投递之前核对当前唯一有效会话数。
// 参数说明：
// - msg：包含目标、排除条件和原始业务正文的消息。
// - mode：原生会话使用的信封编码模式。
// - maxTargets：允许的本地有效目标数上限，零仅允许无目标。
// 返回：本地队列的实际入队计数。目标超限时全量拒绝，原生帧超限或编码失败时保留此前已发生的入队结果。
func (s *Sender) SendLocalBounded(msg *naws_proto.Message, mode naws_proto.Mode, maxTargets int) (SendReport, error) {
	if s == nil || s.registry == nil || msg == nil || maxTargets < 0 {
		return SendReport{}, ErrFanoutConfig
	}
	targets, err := s.resolveTargets(msg, maxTargets)
	if err != nil {
		return SendReport{}, err
	}
	return s.sendLocalTargets(msg, mode, targets, true)
}

// publishCluster 业务作用：向宿主安装的集群通道传递原始路由。
// 参数说明：
// - msg：应由集群重新筛选目标的完整消息。
// - mode：对端使用的原生信封模式。
// 返回：无返回值。已装配的集群回调接管本次尝试。
func (s *Sender) publishCluster(msg *naws_proto.Message, mode naws_proto.Mode) {
	s.mu.Lock()
	hook := s.clusterPublish
	s.mu.Unlock()
	// 释放装配锁后再调用集群通道，避免外部发布阻塞其它会话的本地路由核查。
	if hook != nil {
		hook(msg, mode)
	}
}

// fanOut 业务作用：为已有发送入口维持本地会话选择和入队汇总。
// 参数说明：
// - msg：发送方声明的完整业务消息。
// - mode：原生会话使用的信封编码模式。
// 返回：实际尝试的本地入队计数，编码失败中止本次剩余投递。
func (s *Sender) fanOut(msg *naws_proto.Message, mode naws_proto.Mode) SendReport {
	targets, _ := s.resolveTargets(msg, math.MaxInt)
	report, _ := s.sendLocalTargets(msg, mode, targets, false)
	return report
}

// sendLocalTargets 业务作用：在已选取的本地目标间复用只读帧并按会话协议实际入队。
// 参数说明：
// - msg：含客户端事件和正文的完整业务消息。
// - mode：原生会话使用的信封编码模式。
// - targets：已经去重并完成路由筛选的会话。
// - enforceFrameLimit：由受限调用方接收原生帧大小错误，普通入口仍采用会话队列报告。
// 返回：真实入队计数及编码错误。未尝试的目标不计入报告，已入队的帧继续交付。
func (s *Sender) sendLocalTargets(msg *naws_proto.Message, mode naws_proto.Mode, targets []*Session, enforceFrameLimit bool) (SendReport, error) {
	var report SendReport
	// 原生会话共享一次编码得到的只读帧，保持各队列的发送字节一致。
	var nasaFrame []byte
	nasaEncoded := false
	// Socket.IO 目标复用载荷转换，按会话命名空间生成文本帧。
	var sioArg string
	sioArgComputed := false

	for _, sess := range targets {
		switch sess.Protocol() {
		case ProtocolNasa:
			if !nasaEncoded {
				// 原始正文已经超过帧上限时无需编码信封，避免分配必然被拒绝的输出。
				if enforceFrameLimit && mode <= naws_proto.BitpackTlv && !nativePayloadFits(sess.maxFrame, len(msg.Payload)) {
					return report, ErrFanoutFrameLimit
				}
				payload, err := msg.Encode(mode)
				if err != nil {
					return report, err
				}
				// 精确核对最终信封及两字节类型和模式，防止超限或长度字段回绕后进入原生队列。
				if enforceFrameLimit && !nativePayloadFits(sess.maxFrame, len(payload)) {
					return report, ErrFanoutFrameLimit
				}
				nasaFrame = EncodeFrame(FrameEvent, mode.Ordinal(), payload)
				nasaEncoded = true
			} else if enforceFrameLimit && !nativePayloadFits(sess.maxFrame, len(nasaFrame)-frameHeaderLen) {
				// 复用帧仍需满足当前目标自己的长度上限。
				return report, ErrFanoutFrameLimit
			}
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
	return report, nil
}

// nativePayloadFits 业务作用：在提供原生帧之前核对承载类型和模式后的实际声明长度。
// 参数说明：
// - frameLimit：当前会话允许的内层声明长度。
// - payloadBytes：待写入原生帧的业务信封字节数。
// 返回：可同时满足会话上限和 u32 长度格式时为 true。
func nativePayloadFits(frameLimit, payloadBytes int) bool {
	return frameLimit >= 2 && payloadBytes <= frameLimit-2 && uint64(payloadBytes) <= math.MaxUint32-2
}

// sioArg 业务作用：把业务正文转换为 Socket.IO 事件使用的 JSON 参数。
// 参数说明：
// - msg：提供客户端事件和原始正文的消息。
// 返回：负载适配器为当前事件产生的 JSON 参数文本。
func (s *Sender) sioArg(msg *naws_proto.Message) string {
	event := sioEventName(msg)
	return s.bridge.Outbound(event, msg.Payload)
}

// resolveTargets 业务作用：按群组、用户或端点优先级取得唯一会话并核对有效投递边界。
// 参数说明：
// - msg：指定目标、排除用户及来源会话的业务消息。
// - maxTargets：最终有效目标的数量上限，候选索引查询仍按各目标集合展开。
// 返回：通过就绪、代际及筛选的完整集合。超过上限时返回 ErrFanoutLimit，不交付部分集合。
func (s *Sender) resolveTargets(msg *naws_proto.Message, maxTargets int) ([]*Session, error) {
	reg := s.registry

	// 固定目标优先级和会话去重，多个别名不能让一个会话占用多份投递额度。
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
		return nil, nil
	}

	routerSet := toSet(present(msg.Routers))
	excludeSet := toSet(present(msg.Excludes))
	fromClient := strPtrNonEmpty(msg.FromClient)

	// 端点可能已被替换或注销，按本次已查明的代际过滤旧会话。
	s.mu.Lock()
	genResolver := s.endpointGen
	s.mu.Unlock()
	genCache := make(map[string]genCacheEntry)

	out := make([]*Session, 0, min(maxTargets, len(ids)))
	for id := range ids {
		sess, ok := reg.byIDArc(id)
		if !ok {
			continue
		}
		// 仅允许已鉴权并具备业务交付资格的会话成为候选。
		if !sess.readyForFanout() {
			continue
		}
		if genResolver != nil {
			if boundGen, ok := sess.boundGeneration(); ok {
				if path := sess.Endpoint(); path != "" {
					ce, cached := genCache[path]
					if !cached {
						g, exists := genResolver(path)
						ce = genCacheEntry{
							gen:     g,
							present: exists,
						}
						genCache[path] = ce
					}
					if !ce.present || ce.gen != boundGen {
						continue
					}
				}
			}
		}
		if routerSet != nil {
			ep := sess.Endpoint()
			if _, ok := routerSet[ep]; !ok || ep == "" {
				continue
			}
		}
		if excludeSet != nil {
			if uid := sess.UID(); uid != "" {
				if _, ex := excludeSet[uid]; ex {
					continue
				}
			}
		}
		if fromClient != "" && sess.ID() == fromClient {
			continue
		}
		// 在所有过滤之后淘汰整个超限集合，避免先入队再发现还有无法交付的有效目标。
		if len(out) == maxTargets {
			return nil, ErrFanoutLimit
		}
		out = append(out, sess)
	}
	return out, nil
}

type genCacheEntry struct {
	gen     uint64
	present bool
}

// sioEventName 业务作用：为 Socket.IO 的单事件信封选取客户端事件名。
// 参数说明：
// - msg：包含可能缺失的有序事件列表。
// 返回：第一个有效事件。列表缺失或没有有效事件时使用 message。
func sioEventName(msg *naws_proto.Message) string {
	for _, e := range msg.Events {
		if e != nil && *e != "" {
			return *e
		}
	}
	return "message"
}

// buildSioEvent 业务作用：按目标会话的命名空间构造 Socket.IO EVENT 文本。
// 参数说明：
// - msg：用于选取客户端事件的业务消息。
// - namespace：目标会话已绑定的命名空间。
// - arg：载荷适配器产生的完整 JSON 参数。
// 返回：经 JSON 转义的事件封包，根命名空间使用协议的缺省编码。
func buildSioEvent(msg *naws_proto.Message, namespace, arg string) string {
	event := sioEventName(msg)
	if namespace == "/" {
		return "42[" + jsonQuote(event) + "," + arg + "]"
	}
	return "42" + namespace + ",[" + jsonQuote(event) + "," + arg + "]"
}

// present 业务作用：保留业务路由实际指定的用户或端点文本。
// 参数说明：
// - v：包含可缺失值的路由字段列表。
// 返回：保持原顺序的有效值列表。没有有效字段时返回 nil。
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

// strPtrNonEmpty 业务作用：取得可选单值路由中的实际目标或来源会话。
// 参数说明：
// - p：可缺失的业务字段。
// 返回：原字段内容，缺失时返回空串。
func strPtrNonEmpty(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// toSet 业务作用：将路由过滤条件去重，供每个会话核对匹配关系。
// 参数说明：
// - v：实际指定的路由筛选值。
// 返回：有效条件集合。无条件时返回 nil。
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
