package naws

import (
	"context"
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

// Client 客户端。对照 Rust struct Client(Arc<Inner>;Go 直接用 *Client,GC 管理)。
type Client struct {
	addr          string
	endpoint      string
	token         string
	deviceID      string
	version       string
	autoHeartbeat bool
	connectTO     time.Duration
	maxFrame      int
	queueCapacity int

	autoReconnect bool
	reconnectMin  time.Duration
	reconnectMax  time.Duration

	mu           sync.Mutex
	handlers     map[string]ClientEventCallback
	onDisconnect ClientDisconnectCallback
	outbox       chan []byte // 当前连接的 writer 投递队列;断连置 nil
	sessionID    string
	conn         net.Conn // Under mutex protection

	connected atomic.Bool
	run       *clientRun
}

// ClientBuilder 客户端构造器。对照 Rust ClientBuilder。
type ClientBuilder struct {
	c *Client
}

// NewClientBuilder 业务作用：为固定远端地址准备一个使用有界发送和原生协议的出站客户端。
// 参数说明：
// - addr：服务端的 TCP 拨号地址。
// 返回：未访问网络的构造器，宿主可继续指定认证、超时及容量。
func NewClientBuilder(addr string) *ClientBuilder {
	return &ClientBuilder{c: &Client{
		addr:          addr,
		endpoint:      "/ws",
		version:       "1.0",
		autoHeartbeat: true,
		connectTO:     5 * time.Second,
		maxFrame:      16 * 1024 * 1024,
		queueCapacity: 256,
		reconnectMin:  200 * time.Millisecond,
		reconnectMax:  5 * time.Second,
		handlers:      make(map[string]ClientEventCallback),
	}}
}

func (b *ClientBuilder) Endpoint(ep string) *ClientBuilder    { b.c.endpoint = ep; return b }
func (b *ClientBuilder) Token(t string) *ClientBuilder        { b.c.token = t; return b }
func (b *ClientBuilder) DeviceID(d string) *ClientBuilder     { b.c.deviceID = d; return b }
func (b *ClientBuilder) Version(v string) *ClientBuilder      { b.c.version = v; return b }
func (b *ClientBuilder) AutoHeartbeat(on bool) *ClientBuilder { b.c.autoHeartbeat = on; return b }
func (b *ClientBuilder) ConnectTimeout(d time.Duration) *ClientBuilder {
	b.c.connectTO = d
	return b
}
func (b *ClientBuilder) MaxFrame(n int) *ClientBuilder { b.c.maxFrame = max(n, 1); return b }

// Capacity 业务作用：为已认证的出站连接限制物理待发送条数和每帧协议字节。
// 参数说明：
// - queueCapacity：每个活动连接允许等待写出的帧数。
// - maxFrameBytes：类型、模式和正文的单帧字节范围。
// 返回：同一构造器；队列限制收敛到 1 至 4096，帧限制收敛到 1 字节至 16 MiB。
func (b *ClientBuilder) Capacity(queueCapacity, maxFrameBytes int) *ClientBuilder {
	b.c.queueCapacity = min(max(queueCapacity, 1), 4096)
	b.c.maxFrame = min(max(maxFrameBytes, 1), 16<<20)
	return b
}

// AutoReconnect 开启断线自动重连(指数退避 min..max)。对照 Rust auto_reconnect。
func (b *ClientBuilder) AutoReconnect(on bool) *ClientBuilder { b.c.autoReconnect = on; return b }
func (b *ClientBuilder) ReconnectBackoff(minD, maxD time.Duration) *ClientBuilder {
	b.c.reconnectMin = minD
	b.c.reconnectMax = maxD
	return b
}

// Build 产出客户端。
func (b *ClientBuilder) Build() *Client { return b.c }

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
	activated := c.run != nil && c.run.activated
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

// dispatch 把命中的回调先取出再释放锁,避免回调内再注册 handler 自锁死;每个回调 panic 隔离。
// 对照 Rust dispatch。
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
		func() {
			defer func() { _ = recover() }() // 回调 panic 隔离:不让用户回调掀掉 supervisor、跳过断线清理
			cb(msg)
		}()
	}
}

// heartbeatLoop 自动心跳:每 period 发一帧 PING;连接断开(done)/取消(ctx)即退出。
// 对照 Rust heartbeat_task。
func (c *Client) heartbeatLoop(ctx context.Context, done <-chan struct{}, tx chan<- []byte, period time.Duration) {
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return // 本连接结束:停心跳(tx 不会被 close,故 send 不会 panic)
		case <-ticker.C:
			if !c.connected.Load() {
				return
			}
			// 非阻塞 send:tx 永不被 close(用 done 收尾),满则跳过这拍。
			select {
			case tx <- pingFrame():
			default:
			}
		}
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

// heartbeatPeriod 心跳周期 = 服务端 timeout 的一半(至少 1s,缺省 30s)。对照 Rust heartbeat_period。
func heartbeatPeriod(timeoutMs int64) time.Duration {
	if timeoutMs <= 0 {
		return 30 * time.Second
	}
	half := time.Duration(timeoutMs/2) * time.Millisecond
	if half < time.Second {
		half = time.Second
	}
	return half
}
