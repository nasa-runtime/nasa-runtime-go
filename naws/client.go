package naws

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"nasa/naws-proto"
)

// ClientError 客户端错误(用哨兵 + 包装)。对照 Rust enum ClientError。
var (
	ErrClientTimeout      = errors.New("ws client: connect timeout")
	ErrClientDisconnected = errors.New("ws client: disconnected")
	ErrClientAlreadyOn    = errors.New("ws client: already connected")
)

// ClientError 协议/鉴权错误(带原因文本)。
type ClientError struct {
	Kind   string // "protocol" / "auth_failed"
	Reason string
}

func (e *ClientError) Error() string { return "ws client: " + e.Kind + ": " + e.Reason }

// ClientEventCallback 收到 EVENT/BROADCAST 时按 event 名回调,拿到整条 Message(含 FromUID/Group)。
// 对照 Rust EventCallback。
type ClientEventCallback func(msg *naws_proto.Message)

// ClientDisconnectCallback 断连回调。对照 Rust DisconnectCallback。
type ClientDisconnectCallback func()

// Client 持有固定连接设置及每次连接独立的网络和回调责任。
type Client struct {
	clientSettings

	mu           sync.Mutex
	handlers     map[string]ClientEventCallback
	onDisconnect ClientDisconnectCallback
	outbox       chan []byte // 当前连接的 writer 投递队列;断连置 nil
	sessionID    string
	conn         net.Conn // Under mutex protection

	connected           atomic.Bool
	run                 *clientRun
	activeTasks         atomic.Int64
	lastAuthenticatedAt time.Time
	lastPongAt          time.Time
	lastFailure         ClientFailure
	lastFailureAt       time.Time
	callbackFailures    uint64
}

// IsConnected 当前是否已连接(注意:不是 join 屏障,见 close() 注释)。
func (c *Client) IsConnected() bool { return c.connected.Load() }

// SessionID 服务端下发的 sessionId(断连后清空)。
func (c *Client) SessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID
}

// OnEvent 注册某事件的接收回调(可在 Connect 前或后调)。对照 Rust on_event。
func (c *Client) OnEvent(event string, f ClientEventCallback) {
	c.mu.Lock()
	c.handlers[event] = f
	c.mu.Unlock()
}

// OnDisconnect 注册断连回调。对照 Rust on_disconnect。
func (c *Client) OnDisconnect(f ClientDisconnectCallback) {
	c.mu.Lock()
	c.onDisconnect = f
	c.mu.Unlock()
}

// ── 发送 ────────────────────────────────────────────────────────────────────

// SendMessage 业务作用：将完整业务消息交给本次仍有效的连接队列。
// 参数说明：
// - msg：待编码的原消息信封，在调用期间保持稳定。
// 返回：原会话成功接管时为 true。挂起、关闭、切换连接、超出帧界或队列满时为 false。
func (c *Client) SendMessage(msg *naws_proto.Message) bool {
	c.mu.Lock()
	tx := c.outbox
	activated := c.run != nil && c.run.eventsReady()
	c.mu.Unlock()
	if !activated || msg == nil || tx == nil || !clientMessageMaterialFits(msg, c.maxFrame) {
		return false
	}
	payload, err := msg.Encode(naws_proto.BitpackTlv)
	if err != nil || !nativePayloadFits(c.maxFrame, len(payload)) {
		return false
	}
	frame := EncodeFrame(FrameEvent, wireModeBitpck, payload)
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx != c.outbox {
		// 编码前取得的旧队列失权后，不能把同一消息提交给已经重连的后继会话。
		return false
	}
	select {
	case tx <- frame:
		return true
	default:
		return false
	}
}

// Send 业务事件(无路由,仅触发服务端 handler)。对照 Rust send。
func (c *Client) Send(event string, payload []byte) bool {
	return c.SendMessage(clientBaseMsg(event, payload))
}

// SendToUID 私聊:发给指定 uid 的所有 session。对照 Rust send_to_uid。
func (c *Client) SendToUID(event string, payload []byte, uids ...string) bool {
	m := clientBaseMsg(event, payload)
	m.UIDs = strSlicePtrs(uids)
	return c.SendMessage(m)
}

// SendToGroup 群聊:发给群成员。对照 Rust send_to_group。
func (c *Client) SendToGroup(event string, payload []byte, group string) bool {
	m := clientBaseMsg(event, payload)
	m.Group = &group
	return c.SendMessage(m)
}

// SendToEndpoint 端点级广播。对照 Rust send_to_endpoint。
func (c *Client) SendToEndpoint(event string, payload []byte, endpoints ...string) bool {
	m := clientBaseMsg(event, payload)
	m.Routers = strSlicePtrs(endpoints)
	return c.SendMessage(m)
}

// dispatch 业务作用：按线协议事件顺序交付独立消息，使回调可变更自己的输入而不影响其他接收者。
// 参数说明：
// - msg：已经从当前认证连接接管的业务消息。
// 返回：无返回值。按事件找到的同步回调分别持有完整副本，单个回调异常由客户端记录。
func (c *Client) dispatch(msg *naws_proto.Message) {
	if len(msg.Events) == 0 {
		return
	}
	c.mu.Lock()
	cbs := make([]ClientEventCallback, 0, len(msg.Events))
	for _, ev := range msg.Events {
		if ev == nil || *ev == "" {
			continue
		}
		if cb, ok := c.handlers[*ev]; ok {
			cbs = append(cbs, cb)
		}
	}
	c.mu.Unlock()
	for _, cb := range cbs {
		c.runClientCallback(func() {
			cb(cloneClientCallbackMessage(msg))
		})
	}
}

// ── helpers ─────────────────────────────────────────────────────────────────

// clientBaseMsg 构造基础 Message(events=[event],payload=payload)。对照 Rust base。
func clientBaseMsg(event string, payload []byte) *naws_proto.Message {
	e := event
	return &naws_proto.Message{
		Events:  []*string{&e},
		Payload: payload,
	}
}

// optStr "" → nil;否则 → *string。对照 Rust opt。
func optStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// strSlicePtrs []string → []*string。
func strSlicePtrs(v []string) []*string {
	if len(v) == 0 {
		return nil
	}
	out := make([]*string, 0, len(v))
	for i := range v {
		s := v[i]
		out = append(out, &s)
	}
	return out
}
