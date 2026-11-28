package naws

import (
	"context"
	"math"
	"time"
)

// heartbeatPeriod 业务作用：从对端认证参数计算本会话的独立心跳时钟。
// 参数说明：
// - timeoutMillis：对端 AUTH_RESP 声明的毫秒数。
// 返回：已声明期限的一半且至少一秒，缺失时三十秒；极值仍可安全计算两个周期。
func heartbeatPeriod(timeoutMillis int64) time.Duration {
	if timeoutMillis <= 0 {
		return 30 * time.Second
	}
	maxMillis := int64(math.MaxInt64 / (2 * time.Millisecond))
	half := time.Duration(min(timeoutMillis/2, maxMillis)) * time.Millisecond
	return max(half, time.Second)
}

// heartbeatLoop 业务作用：周期发送原生 PING，并在没有 PONG 证据时撤销原会话。
// 参数说明：
// - ctx：持有本连接的原代次取消范围。
// - connection：本轮已经认证的物理连接及实际发送队列。
// 返回：无返回值。停止、失权或连续两个周期未确认时退出。
func (c *Client) heartbeatLoop(ctx context.Context, connection *clientConnection) {
	ticker := time.NewTicker(connection.heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-connection.done:
			return
		case <-ticker.C:
			if !c.clientHeartbeatTick(connection) {
				return
			}
		}
	}
}

// clientHeartbeatTick 业务作用：用同一状态锁裁决有效 PONG、队列容量和原物理连接是否需要结束。
// 参数说明：
// - connection：本心跳持有的确切物理会话。
// 返回：当前 PING 获本地接管时为 true；连接失效或没有足够证据时为 false。
func (c *Client) clientHeartbeatTick(connection *clientConnection) bool {
	c.mu.Lock()
	if c.conn != connection.conn || !c.connected.Load() {
		c.mu.Unlock()
		return false
	}
	last := c.lastPongAt
	if last.IsZero() {
		last = c.lastAuthenticatedAt
	}
	failure := ClientFailureHeartbeat
	if time.Since(last) < 2*connection.heartbeat {
		select {
		case connection.outbox <- pingFrame():
			c.mu.Unlock()
			return true
		default:
			failure = ClientFailureCapacity
		}
	}
	// 在记录本轮失去连接证据的同时撤销发送权，避免迟到 PONG 开放已判定终止的物理会话。
	c.invalidateClientConnectionLocked(failure)
	c.mu.Unlock()
	_ = connection.conn.Close()
	return false
}

// observeClientPong 业务作用：只对仍然持有认证权的确切连接登记有效 PONG 时刻。
// 参数说明：
// - connection：实际消费了通过校验的控制帧的物理会话。
// 返回：无返回值。过期或停止中的会话不会影响后继连接的证据。
func (c *Client) observeClientPong(connection *clientConnection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == connection.conn && c.connected.Load() {
		c.lastPongAt = time.Now()
	}
}
