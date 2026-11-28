package naws

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	proto "nasa/naws-proto"
)

type clientConnection struct {
	conn      net.Conn
	reader    *bufio.Reader
	outbox    chan []byte
	done      chan struct{}
	heartbeat time.Duration
}

// establishOnce 业务作用：在同一个拨号和认证预算内建立一个物理会话，认证完成前不发布业务发送权。
// 参数说明：
// - parent：本轮首连或自动重连的取消范围。
// - run：拥有本轮物理连接的实际客户端代次。
// 返回：已经收到成功确认的协议响应和连接；失败时在返回前实际释放本轮套接字。
func (c *Client) establishOnce(parent context.Context, run *clientRun) (*proto.AuthResponse, *clientConnection, error) {
	ctx, cancel := context.WithTimeout(parent, c.connectTO)
	defer cancel()
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, nil, clientConnectError(parent, ctx, err)
	}
	owned := true
	defer func() {
		if owned {
			// 本轮未取得业务资格时先释放套接字，再撤下 Close 可以观察的尝试记录。
			_ = conn.Close()
			c.mu.Lock()
			if c.conn == conn {
				c.conn = nil
			}
			c.mu.Unlock()
		}
	}()
	c.mu.Lock()
	if run.ctx.Err() != nil {
		// 在拨号完成与关闭并发时，不把已经失权的物理连接交给后续握手。
		c.mu.Unlock()
		return nil, nil, ErrClientDisconnected
	}
	c.conn = conn
	c.mu.Unlock()
	interruptDone := make(chan struct{})
	interrupt := context.AfterFunc(ctx, func() {
		_ = conn.Close()
		close(interruptDone)
	})
	releaseInterrupt := sync.OnceFunc(func() {
		// 成功移交前撤下原握手取消回调，避免启动范围随后关闭运行中的连接。
		if !interrupt() {
			<-interruptDone
		}
	})
	defer releaseInterrupt()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, nil, clientConnectError(parent, ctx, err)
	}
	reader := bufio.NewReader(conn)
	response, err := c.authenticate(conn, reader)
	if err != nil {
		return nil, nil, clientConnectError(parent, ctx, err)
	}
	releaseInterrupt()
	if err := ctx.Err(); err != nil {
		// 回执和截止时间可能同时到达，过期的等待不再取得任何新会话资格。
		return nil, nil, clientConnectError(parent, ctx, err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, nil, clientConnectError(parent, ctx, err)
	}
	owned = false
	return response, &clientConnection{
		conn:      conn,
		reader:    reader,
		outbox:    make(chan []byte, c.queueCapacity),
		done:      make(chan struct{}),
		heartbeat: heartbeatPeriod(response.HeartbeatTimeoutMs),
	}, nil
}

// authenticate 业务作用：以原生控制帧完成首次鉴权，并确认服务端返回的协议身份。
// 参数说明：
// - conn：当前受同一认证期限控制的物理连接。
// - reader：该连接后续帧所复用的缓冲读取器。
// 返回：实际确认的 AUTH_RESP；类型、模式、帧解码或对端拒绝的错误保持明确分类。
func (c *Client) authenticate(conn net.Conn, reader *bufio.Reader) (*proto.AuthResponse, error) {
	// token 和 endpoint 即使为空也保留字段，避免匿名握手改变原线协议表示。
	request := &proto.AuthRequest{
		Token:    &c.token,
		Endpoint: &c.endpoint,
		DeviceID: optStr(c.deviceID),
		Version:  optStr(c.version),
	}
	encoded, err := request.Encode(proto.VarintTlv)
	if err != nil {
		return nil, &ClientError{
			Kind:   "protocol",
			Reason: "auth encode: " + err.Error(),
		}
	}
	authFrame := EncodeFrame(FrameAuth, wireModeVarint, encoded)
	if size, err := conn.Write(authFrame); err != nil || size != len(authFrame) {
		var failure net.Error
		if errors.As(err, &failure) && failure.Timeout() {
			return nil, ErrClientTimeout
		}
		return nil, ErrClientDisconnected
	}
	frame, err := NewFrameCodec(c.maxFrame).ReadFrame(reader)
	if err != nil {
		var failure net.Error
		if errors.As(err, &failure) && failure.Timeout() {
			return nil, ErrClientTimeout
		}
		return nil, ErrClientDisconnected
	}
	if frame.Typ != FrameAuthResp {
		return nil, &ClientError{
			Kind:   "protocol",
			Reason: fmt.Sprintf("expected AUTH_RESP, got 0x%02x", frame.Typ),
		}
	}
	if frame.Mode != wireModeVarint {
		return nil, &ClientError{
			Kind:   "protocol",
			Reason: fmt.Sprintf("AUTH_RESP must be VARINT, got 0x%02x", frame.Mode),
		}
	}
	response := &proto.AuthResponse{}
	if err := response.Decode(proto.VarintTlv, frame.Payload); err != nil {
		return nil, &ClientError{
			Kind:   "protocol",
			Reason: "bad AUTH_RESP: " + err.Error(),
		}
	}
	if !response.OK {
		reason := ""
		if response.ErrMsg != nil {
			reason = *response.ErrMsg
		}
		return nil, &ClientError{
			Kind:   "auth_failed",
			Reason: reason,
		}
	}
	return response, nil
}

// clientConnectError 业务作用：在同一握手预算内保留宿主撤权、实际超时及协议失败的区别。
// 参数说明：
// - parent：首连等待或运行代次的上层范围。
// - attempt：实际拨号及认证共用的范围。
// - err：原操作错误。
// 返回：上层已停时为 ErrClientDisconnected，预算耗尽时为 ErrClientTimeout，其余交付原错误。
func clientConnectError(parent, attempt context.Context, err error) error {
	if parent.Err() != nil {
		return ErrClientDisconnected
	}
	var failure net.Error
	if errors.Is(attempt.Err(), context.DeadlineExceeded) || errors.As(err, &failure) && failure.Timeout() {
		return ErrClientTimeout
	}
	return err
}

// publishConnection 业务作用：在已获得认证且本代仍有效时，原子发布当前活动会话及发送队列。
// 参数说明：
// - ctx：本轮认证或建连范围。
// - run：持有这次确认的真实代次。
// - connection：已由本轮占有的物理连接及子任务字段。
// - response：收到的原成功认证响应。
// 返回：发布完成时为 true；失权时原调用必须关闭连接，业务始终未开放。
func (c *Client) publishConnection(ctx context.Context, run *clientRun, connection *clientConnection, response *proto.AuthResponse) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.run != run || ctx.Err() != nil || run.ctx.Err() != nil {
		// 关闭先取得代次控制权后，晚到的成功响应不能再次开放旧连接。
		return false
	}
	c.outbox = connection.outbox
	c.sessionID = ""
	if response.SessionID != nil {
		c.sessionID = *response.SessionID
	}
	c.connected.Store(true)
	c.lastAuthenticatedAt = time.Now()
	c.lastPongAt = time.Time{}
	return true
}

// supervisor 业务作用：串行持有恢复和重连，旧的物理会话及回调归还后才允许下一次认证。
// 参数说明：
// - run：从首次认证继承的实际运行代次。
// - initial：已经通过首轮认证的物理会话。
// 返回：无返回值。取消、禁止重连或异常退出时归还代次完成证据。
func (c *Client) supervisor(run *clientRun, initial *clientConnection) {
	defer c.releaseRun(run)
	defer func() {
		_ = recover()
	}()
	c.serveClientConnection(run, initial)
	backoff := c.reconnectMin
	for c.autoReconnect && run.ctx.Err() == nil {
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-run.ctx.Done():
			timer.Stop()
			return
		}
		response, connection, err := c.establishOnce(run.ctx, run)
		if err != nil {
			c.recordConnectFailure(run, err)
			// 失败退避不跨过原上限，也不能把已经关闭的一代推进到下一次重连。
			if backoff > 0 && backoff < c.reconnectMax {
				backoff += min(backoff, c.reconnectMax-backoff)
			} else {
				backoff = c.reconnectMax
			}
			continue
		}
		if !c.publishConnection(run.ctx, run, connection, response) {
			_ = connection.conn.Close()
			return
		}
		backoff = c.reconnectMin
		c.serveClientConnection(run, connection)
	}
}

// serveClientConnection 业务作用：为同一物理会话跟踪读取、写入、心跳和断连回调的真实退出。
// 参数说明：
// - run：当前客户端持有的运行代次。
// - connection：本轮唯一已认证的套接字和收发队列。
// 返回：无返回值。当前会话的回调及所有子任务结束后才允许监督器继续。
func (c *Client) serveClientConnection(run *clientRun, connection *clientConnection) {
	var children sync.WaitGroup
	defer func() {
		c.mu.Lock()
		// 先同步撤销发送，再结束原物理会话，避免向正在排干的 writer 背后新增工作。
		c.connected.Store(false)
		c.conn = nil
		c.outbox = nil
		c.sessionID = ""
		onDisconnect := c.onDisconnect
		c.mu.Unlock()
		close(connection.done)
		_ = connection.conn.Close()
		children.Wait()
		if onDisconnect != nil {
			c.runClientCallback(onDisconnect)
		}
	}()
	c.startClientTask(&children, func() {
		c.clientWriterLoop(connection)
	})
	if c.autoHeartbeat {
		c.startClientTask(&children, func() {
			c.heartbeatLoop(run.ctx, connection)
		})
	}
	frames := make(chan Frame)
	c.startClientTask(&children, func() {
		c.readClientFrames(connection, frames)
	})
	c.dispatchClientFrames(run, connection, frames)
}

// clientWriterLoop 业务作用：独占本会话的实际网络写入，写失败后结束连接以唤醒读侧。
// 参数说明：
// - connection：当前会话唯一网络套接字及固定写出队列。
// 返回：通知停止或物理写入失败时退出。
func (c *Client) clientWriterLoop(connection *clientConnection) {
	for {
		select {
		case <-connection.done:
			return
		case frame := <-connection.outbox:
			if size, err := connection.conn.Write(frame); err != nil || size != len(frame) {
				c.failClientConnection(connection, ClientFailureWrite)
				return
			}
		}
	}
}
