// ============================================================================
// ws/client.go —— Rust 客户端 SDK 的 Go 复刻。对照 Rust ws/src/client.rs。
//
// TCP connect + AUTH 握手 + writer goroutine(带缓冲 chan []byte = mpsc outbox)+
// reader supervisor(指数退避自动重连)+ 自动心跳。兼作协议/压测的收发工具。
//
// 【Rust→Go 映射】
//   - mpsc outbox(Sender<Bytes>)→ 带缓冲 chan []byte;writer goroutine 独占消费。
//   - reader/heartbeat tokio task → goroutine;supervisor 一个 goroutine 跑读循环 + 重连。
//   - running 门禁(AtomicBool CAS)→ atomic.Bool.CompareAndSwap。
//   - CancellationToken(level-triggered)→ context.Context:Done() close 后永久可读,
//     天然无丢唤醒(比 Rust 简单——不需要"先登记 notified() 再查"那套)。
//   - wait_closed(running_done Notify)→ chan struct{} close + 在 supervisor 退出时 close。
//   - SupervisorGuard Drop → defer(任何退出路径含 panic 都复位状态)。
//   - 退避 sleep 可被 close 取消 → time.Timer + select(ctx.Done())。
// ============================================================================

package naws

import (
	"bufio"
	"context"
	"errors"
	"fmt"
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
	closed    atomic.Bool // close() 置位:停自动重连
	running   atomic.Bool // connect() 运行门禁:已运行则拒绝再次 connect

	// cancel/ctx 本次连接的取消令牌(level-triggered);close() 取消它。每次 connect 换新。
	cancelMu sync.Mutex
	ctx      context.Context
	cancel   context.CancelFunc

	// runningDone supervisor 退出(running→false)时 close,供 WaitClosed 做确定性重连屏障。
	runningDoneMu sync.Mutex
	runningDone   chan struct{}
}

// ClientBuilder 客户端构造器。对照 Rust ClientBuilder。
type ClientBuilder struct {
	c *Client
}

// NewClientBuilder 起一个 builder。对照 Rust Client::builder。
func NewClientBuilder(addr string) *ClientBuilder {
	return &ClientBuilder{c: &Client{
		addr:          addr,
		endpoint:      "/ws",
		version:       "1.0",
		autoHeartbeat: true,
		connectTO:     5 * time.Second,
		maxFrame:      16 * 1024 * 1024,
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

// Connect 连接 + AUTH 握手。成功后后台 supervisor(读循环 + 自动心跳 + 按需重连)已启动。
// autoReconnect 开启时:首连成功后若断开会自动重连(首连失败仍返回 Err)。对照 Rust connect。
func (c *Client) Connect() (*naws_proto.AuthResponse, error) {
	// 运行门禁:已在运行 → 拒绝(防多 supervisor 同时跑、互相覆盖 outbox)。
	if !c.running.CompareAndSwap(false, true) {
		return nil, ErrClientAlreadyOn
	}
	c.closed.Store(false)
	// 本次连接换一枚全新取消令牌(context cancel 后不能复活)。
	ctx, cancel := context.WithCancel(context.Background())
	c.cancelMu.Lock()
	c.ctx = ctx
	c.cancel = cancel
	c.cancelMu.Unlock()
	// 重置 runningDone(供本轮 WaitClosed)。
	c.runningDoneMu.Lock()
	c.runningDone = make(chan struct{})
	c.runningDoneMu.Unlock()

	resp, conn, reader, done, err := c.establishOnce(ctx)
	if err != nil {
		c.releaseRunning() // 首连失败/被 close 取消 → 释放门禁并唤醒 WaitClosed
		return nil, err
	}
	// 握手成功后、spawn supervisor 前再查 closed:若并发 close 已发生,直接收尾(防丢唤醒)。
	if c.closed.Load() {
		c.mu.Lock()
		c.outbox = nil
		c.mu.Unlock()
		c.connected.Store(false)
		close(done) // writer/heartbeat 退出
		_ = conn.Close()
		c.releaseRunning()
		return nil, ErrClientDisconnected
	}
	// 单个 supervisor goroutine:跑读循环,断开后(若开了 autoReconnect)在其内部重连。
	go c.supervisor(ctx, conn, reader, done)
	return resp, nil
}

// Close 主动关闭(异步触发,不阻塞):停自动重连 + 丢 outbox(writer 退出)+ 取消 ctx(唤醒
// 读循环/退避)。注意:运行门禁由 supervisor 退出时复位,不在此同步清——故 Close() 后立刻
// Connect() 可能短暂返回 ErrClientAlreadyOn,直到旧 supervisor 收尾。确定性重连用 CloseAndWait。
// 对照 Rust close。
func (c *Client) Close() {
	c.closed.Store(true)
	c.mu.Lock()
	c.outbox = nil
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.mu.Unlock()
	c.connected.Store(false)
	c.cancelMu.Lock()
	if c.cancel != nil {
		c.cancel() // level-triggered:即便读循环尚未 select 也不丢
	}
	c.cancelMu.Unlock()
}

// WaitClosed 等 supervisor 真正退出(运行门禁释放)。此后 Connect 不会再返回 ErrClientAlreadyOn。
// 未在运行则立即返回。对照 Rust wait_closed。
func (c *Client) WaitClosed() {
	if !c.running.Load() {
		return
	}
	c.runningDoneMu.Lock()
	ch := c.runningDone
	c.runningDoneMu.Unlock()
	if ch == nil {
		return
	}
	<-ch // supervisor 退出时 close(runningDone)(level-triggered,无丢唤醒)
}

// CloseAndWait 关闭并等待 supervisor 收尾——确定性重连屏障。对照 Rust close_and_wait。
func (c *Client) CloseAndWait() {
	c.Close()
	c.WaitClosed()
}

// releaseRunning 释放运行门禁并唤醒 WaitClosed 等待者。所有 running→false 出口都必须走它。
// 对照 Rust release_running。
func (c *Client) releaseRunning() {
	c.running.Store(false)
	c.runningDoneMu.Lock()
	if c.runningDone != nil {
		close(c.runningDone)
		c.runningDone = nil
	}
	c.runningDoneMu.Unlock()
}

// ── 发送 ────────────────────────────────────────────────────────────────────

// SendMessage 发完整 Message(BITPACK)。返回是否成功入队。对照 Rust send_message。
func (c *Client) SendMessage(msg *naws_proto.Message) bool {
	payload, err := msg.Encode(naws_proto.BitpackTlv)
	if err != nil {
		return false
	}
	frame := EncodeFrame(FrameEvent, wireModeBitpck, payload)
	c.mu.Lock()
	tx := c.outbox
	c.mu.Unlock()
	if tx == nil {
		return false
	}
	// 非阻塞入队(try_send 语义)。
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

// ── 后台:握手 / writer / reader / supervisor / heartbeat ───────────────────

// establishOnce 连接 + AUTH 握手 + 启动 writer/heartbeat。返回握手结果 + 连接 + 读缓冲。
// **不** spawn 读 goroutine(供 Connect 与 supervisor 重连共用)。对照 Rust establish_once。
func (c *Client) establishOnce(ctx context.Context) (*naws_proto.AuthResponse, net.Conn, *bufio.Reader, chan struct{}, error) {
	// TCP connect 也可被 close() 取消(否则 close 最坏要等满 connectTO)。
	d := net.Dialer{Timeout: c.connectTO}
	conn, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, nil, nil, ErrClientDisconnected
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return nil, nil, nil, nil, ErrClientTimeout
		}
		return nil, nil, nil, nil, err
	}

	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		_ = conn.Close()
		return nil, nil, nil, nil, ErrClientDisconnected
	}
	c.conn = conn
	c.mu.Unlock()

	// 每连接 done channel:本连接 readLoop 退出后由 supervisor close,writer/heartbeat 据此退出。
	done := make(chan struct{})
	// writer goroutine + 该连接专属 outbox(mpsc)。
	tx := make(chan []byte, 256)
	go clientWriterLoop(conn, tx, done)

	reader := bufio.NewReader(conn)
	codec := NewFrameCodec(c.maxFrame)

	// 发 AUTH 帧(VARINT)。
	// 【字节保真修复·对照 Rust client.rs:333-335】token/endpoint 无条件取址(空串也编码该字段),
	// 不用 optStr(空串→nil→整段省略)。Rust 对 token/endpoint 恒 Some(...)(Some(token.clone())/
	// Some(endpoint.clone())),仅 device_id/version 用 opt;否则匿名连接(token 默认空)两端 AUTH 帧字节不同。
	req := &naws_proto.AuthRequest{
		Token:    &c.token,    // 对照 Rust Some(inner.token.clone()):空串也写空字符串字段
		Endpoint: &c.endpoint, // 对照 Rust Some(inner.endpoint.clone()):空串也写空字符串字段
		DeviceID: optStr(c.deviceID),
		Version:  optStr(c.version),
	}
	authPayload, err := req.Encode(naws_proto.VarintTlv)
	// fail 收尾:关 done(writer 退出)+ 关 conn,返回错误。
	fail := func(e error) (*naws_proto.AuthResponse, net.Conn, *bufio.Reader, chan struct{}, error) {
		close(done)
		_ = conn.Close()
		c.mu.Lock()
		if c.conn == conn {
			c.conn = nil
		}
		c.mu.Unlock()
		return nil, nil, nil, nil, e
	}
	if err != nil {
		return fail(&ClientError{Kind: "protocol", Reason: "auth encode: " + err.Error()})
	}
	// 入队 AUTH 帧(writer 负责写出)。
	select {
	case tx <- EncodeFrame(FrameAuth, wireModeVarint, authPayload):
	default:
	}

	// To prevent connection context cancellation hanging, spawn a helper goroutine that waits on context cancel to close conn,
	// and clean it up using a deferred done channel.
	ctxDone := make(chan struct{})
	defer close(ctxDone)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-ctxDone:
		}
	}()

	// Set a read deadline of c.connectTO on the connection.
	if err := conn.SetReadDeadline(time.Now().Add(c.connectTO)); err != nil {
		return fail(err)
	}

	frame, err := codec.ReadFrame(reader)
	// Reset read deadline
	_ = conn.SetReadDeadline(time.Time{})

	if err != nil {
		if ctx.Err() != nil {
			return fail(ErrClientDisconnected)
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return fail(ErrClientTimeout)
		}
		return fail(ErrClientDisconnected)
	}
	if frame.Typ != FrameAuthResp {
		return fail(&ClientError{Kind: "protocol", Reason: fmt.Sprintf("expected AUTH_RESP, got 0x%02x", frame.Typ)})
	}
	// 控制帧固定 VARINT。
	if frame.Mode != wireModeVarint {
		return fail(&ClientError{Kind: "protocol", Reason: fmt.Sprintf("AUTH_RESP must be VARINT, got 0x%02x", frame.Mode)})
	}
	resp := &naws_proto.AuthResponse{}
	if err := resp.Decode(naws_proto.VarintTlv, frame.Payload); err != nil {
		return fail(&ClientError{Kind: "protocol", Reason: "bad AUTH_RESP: " + err.Error()})
	}
	if !resp.OK {
		reason := ""
		if resp.ErrMsg != nil {
			reason = *resp.ErrMsg
		}
		return fail(&ClientError{Kind: "auth_failed", Reason: reason})
	}

	// 握手成功:落地 outbox + sessionId + connected;按需起心跳 goroutine(同 done 收尾)。
	c.mu.Lock()
	c.outbox = tx
	if resp.SessionID != nil {
		c.sessionID = *resp.SessionID
	}
	c.mu.Unlock()
	c.connected.Store(true)
	if c.autoHeartbeat {
		go c.heartbeatLoop(ctx, done, tx, heartbeatPeriod(resp.HeartbeatTimeoutMs))
	}
	return resp, conn, reader, done, nil
}

// clientWriterLoop writer goroutine:从 mpsc outbox 取帧写出;done 关闭(本连接结束)或写失败
// 即退出。**不** close tx(并发的 heartbeat 仍可能 send,close 会 panic);用 done 收尾。
// 对照 Rust writer_task(Rust mpsc Sender drop → recv None;Go 用 done channel 等效)。
func clientWriterLoop(conn net.Conn, tx <-chan []byte, done <-chan struct{}) {
	for {
		select {
		case <-done:
			_ = conn.Close()
			return
		case frame := <-tx:
			if _, err := conn.Write(frame); err != nil {
				_ = conn.Close()
				return
			}
		}
	}
}

// readLoop 读循环:解帧分派;连接结束(EOF/CLOSE/错误)或 close() 取消即返回。对照 Rust read_loop。
func (c *Client) readLoop(reader *bufio.Reader) {
	codec := NewFrameCodec(c.maxFrame)
	for {
		frame, err := codec.ReadFrame(reader)
		if err != nil {
			return
		}
		switch frame.Typ {
		case FrameEvent, FrameBroadcast:
			mode, ok := naws_proto.ModeFromOrdinal(frame.Mode)
			if !ok {
				continue
			}
			msg := &naws_proto.Message{}
			if msg.Decode(mode, frame.Payload) != nil {
				continue
			}
			c.dispatch(msg)
		case FramePong:
			// 控制帧校验:PONG 必须 VARINT + 空 payload;非法即视为协议错误断开。
			if frame.Mode != wireModeVarint || len(frame.Payload) != 0 {
				return
			}
		case FrameClose:
			// CLOSE:无论如何都断开(畸形也断,只是不再深究)。
			return
		default:
		}
	}
}

// supervisor 连接 supervisor(每客户端一个,无递归):跑读循环;断开后按需退避重连。
// 任何退出路径(正常 / panic)都经 defer 复位 running(替 Rust SupervisorGuard Drop)。
// 对照 Rust supervisor。
func (c *Client) supervisor(ctx context.Context, conn net.Conn, reader *bufio.Reader, done chan struct{}) {
	// defer 守卫:任何退出路径复位 connected/outbox/running(防 running 永久卡死)。
	defer func() {
		_ = recover() // 隔离意外 panic(对齐 Rust 在 guard.drop 前的稳健性)
		c.connected.Store(false)
		c.mu.Lock()
		c.outbox = nil
		c.conn = nil
		c.mu.Unlock()
		c.releaseRunning()
	}()

	c.readLoop(reader)
	close(done) // 本连接结束:writer/heartbeat goroutine 据此退出
	_ = conn.Close()
	c.onDisconnectCleanup()

	backoff := c.reconnectMin
	for c.autoReconnect && !c.closed.Load() {
		// 退避 sleep 可被 close() 取消 → close 后最坏不必等到 reconnectMax。
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return
		}
		if c.closed.Load() {
			return
		}
		_, conn2, reader2, done2, err := c.establishOnce(ctx)
		if err != nil {
			// 重连失败:退避翻倍(封顶 reconnectMax)。
			backoff *= 2
			if backoff > c.reconnectMax {
				backoff = c.reconnectMax
			}
			continue
		}
		backoff = c.reconnectMin
		c.readLoop(reader2)
		close(done2) // 本连接结束:writer/heartbeat 退出
		_ = conn2.Close()
		c.onDisconnectCleanup()
	}
	// defer 复位 connected/outbox/running(任何路径,含 panic)。
}

// onDisconnectCleanup 断连清理:清 connected/outbox/sessionId + 触发断连回调(panic 隔离)。
// 旧连接的 writer/heartbeat goroutine 由各自连接的 done channel(见 supervisor)收尾退出,
// 不在此关 tx——避免与并发 heartbeat 的 send 撞成"向已关闭 channel 发送"的 panic。
// 对照 Rust on_disconnect_cleanup。
func (c *Client) onDisconnectCleanup() {
	c.connected.Store(false)
	c.mu.Lock()
	c.outbox = nil
	c.sessionID = "" // 断连清旧 session_id,避免误用
	c.conn = nil
	cb := c.onDisconnect
	c.mu.Unlock()
	if cb != nil {
		func() {
			defer func() { _ = recover() }() // 断连回调 panic 隔离(否则掀掉 supervisor)
			cb()
		}()
	}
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
