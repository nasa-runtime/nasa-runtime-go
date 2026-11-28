package naws

import (
	"errors"
	"math"
	"sync"
	"time"
)

// ClientFailure 是有界的连接失败分类，不携带地址、会话或认证材料。
type ClientFailure uint8

const (
	ClientFailureNone ClientFailure = iota
	ClientFailureConnect
	ClientFailureAuthentication
	ClientFailureDisconnected
	ClientFailureProtocol
	ClientFailureRead
	ClientFailureWrite
	ClientFailureHeartbeat
	ClientFailureCapacity
	ClientFailureCallback
)

// ClientObservation 分开描述本地认证、协议响应、尚未归还的任务及最近失败。
type ClientObservation struct {
	Running             bool
	Connected           bool
	ActiveTasks         int
	CallbackFailures    uint64
	LastAuthenticatedAt time.Time
	LastPongAt          time.Time
	LastFailure         ClientFailure
	LastFailureAt       time.Time
}

// Observation 业务作用：读取不含地址、会话和密钥的出站连接证据。
// 参数说明: 无。
// 返回：独立快照。时间为零表示没有观察到对应事实；认证记录不随连接关闭消失。
func (c *Client) Observation() ClientObservation {
	c.mu.Lock()
	defer c.mu.Unlock()
	return ClientObservation{
		Running:             c.run != nil,
		Connected:           c.connected.Load(),
		ActiveTasks:         int(c.activeTasks.Load()),
		CallbackFailures:    c.callbackFailures,
		LastAuthenticatedAt: c.lastAuthenticatedAt,
		LastPongAt:          c.lastPongAt,
		LastFailure:         c.lastFailure,
		LastFailureAt:       c.lastFailureAt,
	}
}

// ActiveTasks 业务作用：观察出站连接仍持有的建连、监督、读写或心跳责任。
// 参数说明: 无。
// 返回：本地尚未退出的任务数，用于观察而不授予业务资格。
func (c *Client) ActiveTasks() int {
	return int(c.activeTasks.Load())
}

// CallbackFailures 业务作用：区分用户同步回调异常与网络或认证失败。
// 参数说明: 无。
// 返回：已经隔离的事件或断开回调异常累计值。
func (c *Client) CallbackFailures() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.callbackFailures
}

// WithAuthenticatedConnection 业务作用：与本地断连线性化，允许宿主在仍有认证证据时发布接流状态。
// 参数说明：
// - publish：短暂的同步内存裁决，不能执行网络或再次进入客户端方法。
// 返回：当前认证和发送通道都有效时执行并返回原裁决，否则返回 ErrClientDisconnected 且不执行。
func (c *Client) WithAuthenticatedConnection(publish func() error) error {
	if publish == nil {
		return ErrClientDisconnected
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.run == nil || c.run.ctx.Err() != nil || !c.connected.Load() || c.outbox == nil {
		// 失去本地可用证据后，原宿主不能用旧握手状态推进最终接流。
		return ErrClientDisconnected
	}
	return publish()
}

// startClientTask 业务作用：在移交网络子任务之前将其计入原代次，并且只在实际结束时归还。
// 参数说明：
// - group：原物理会话的退出同步组。
// - action：本代已经登记的网络任务正文。
// 返回：无返回值。等待组只有在计数已归还后才观察到子任务结束。
func (c *Client) startClientTask(group *sync.WaitGroup, action func()) {
	c.activeTasks.Add(1)
	group.Go(func() {
		defer c.activeTasks.Add(-1)
		action()
	})
}

// runClientCallback 业务作用：在原会话同步执行已取得资格的回调，隔离异常并记录固定类别。
// 参数说明：
// - action：待实际运行的事件或断连回调。
// 返回：无返回值。记录只含次数与最近异常时刻，回调材料不会进入状态快照。
func (c *Client) runClientCallback(action func()) {
	returned := false
	defer func() {
		_ = recover()
		if !returned {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.callbackFailures < math.MaxUint64 {
				c.callbackFailures++
			}
			c.recordFailureLocked(ClientFailureCallback)
		}
	}()
	action()
	returned = true
}

// recordFailureLocked 业务作用：只登记有界类别和本地时间，供持有连接锁的状态转换使用。
// 参数说明：
// - failure：当前实际动作失败的固定类别。
// 返回：无返回值。调用者须持有客户端状态锁；正常关闭不产生新的失败证据。
func (c *Client) recordFailureLocked(failure ClientFailure) {
	c.lastFailure = failure
	c.lastFailureAt = time.Now()
}

// recordConnectFailure 业务作用：将实际拨号或认证失败折叠为可安全公开的有限分类。
// 参数说明：
// - run：发生失败的原运行代次。
// - err：原拨号和握手错误，正文不进入观察状态。
// 返回：无返回值。正常取消或旧代次不能覆盖现行连接证据。
func (c *Client) recordConnectFailure(run *clientRun, err error) {
	failure := ClientFailureConnect
	var protocol *ClientError
	if errors.As(err, &protocol) {
		failure = ClientFailureProtocol
		if protocol.Kind == "auth_failed" {
			failure = ClientFailureAuthentication
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.run == run && run.ctx.Err() == nil {
		c.recordFailureLocked(failure)
	}
}

// failClientConnection 业务作用：把本地观察到的实际连接失败与宿主发布及首次原因线性化。
// 参数说明：
// - connection：报告失败的物理会话。
// - failure：本次实际失败的有界分类。
// 返回：无返回值。只有仍有业务权的当前会话被撤销，旧会话不能覆盖原原因。
func (c *Client) failClientConnection(connection *clientConnection, failure ClientFailure) {
	c.mu.Lock()
	current := c.conn == connection.conn && c.connected.Load()
	if current {
		c.invalidateClientConnectionLocked(failure)
	}
	c.mu.Unlock()
	if current {
		_ = connection.conn.Close()
	}
}

// invalidateClientConnectionLocked 业务作用：在连接状态锁内撤销当前权威，保留会话的首个终止证据。
// 参数说明：
// - failure：已通过原连接复验的有限失败类别。
// 返回：无返回值；后续关闭原网络和任务的责任仍由连接 owner 保留。
func (c *Client) invalidateClientConnectionLocked(failure ClientFailure) {
	// 持锁完成撤销，不让继续持有发送器的宿主用之前的认证快照开放业务。
	c.connected.Store(false)
	c.outbox = nil
	c.sessionID = ""
	c.recordFailureLocked(failure)
}
