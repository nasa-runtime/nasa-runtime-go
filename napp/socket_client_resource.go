package napp

import (
	"log/slog"

	"nasa/naws"
	proto "nasa/naws-proto"
)

// ManagedSocketClient 是只提供发送及状态观察的命名出站资源。
type ManagedSocketClient struct {
	client *naws.Client
	owner  *socketClientsOwner
}

// Send 业务作用：通过当前认证的出站会话接管一个不带路由的事件。
// 参数说明：
// - event：原生协议事件名。
// - payload：调用期间稳定的业务正文字节。
// 返回：仅当本应用和原连接实际接管发送时为 true。
func (c ManagedSocketClient) Send(event string, payload []byte) bool {
	return c.SendMessage(&proto.Message{
		Events:  []*string{&event},
		Payload: payload,
	})
}

// SendMessage 业务作用：在共享准入下登记真实发送责任，然后在锁外编码并提交原生消息。
// 参数说明：
// - message：调用期间稳定的完整消息信封。
// 返回：已被实际物理会话的有界发送队列接管时为 true。
func (c ManagedSocketClient) SendMessage(message *proto.Message) bool {
	if c.client == nil || message == nil {
		return false
	}
	if err := c.owner.app.gate.Admit(func() error {
		// 新责任只在应用开放时计入，停止确认后排干不会漏掉正在编码的发送。
		c.owner.sends.Add(1)
		return nil
	}); err != nil {
		return false
	}
	defer c.owner.sends.Done()
	return c.client.SendMessage(message)
}

// IsConnected 业务作用：观察本资源对应的实际连接认证状态。
// 参数说明: 无。
// 返回：当前会话仍持有本地收发权时为 true；应用发送仍需满足共享准入。
func (c ManagedSocketClient) IsConnected() bool {
	return c.client != nil && c.client.IsConnected()
}

// ActiveTasks 业务作用：观察同代连接尚持有的实际任务。
// 参数说明: 无。
// 返回：连接实际任务数，空资源返回零。
func (c ManagedSocketClient) ActiveTasks() int {
	if c.client == nil {
		return 0
	}
	return c.client.ActiveTasks()
}

// CallbackFailures 业务作用：观察由本资源实际接管的回调异常次数。
// 参数说明: 无。
// 返回：累计异常次数，空资源返回零。
func (c ManagedSocketClient) CallbackFailures() uint64 {
	return c.Observation().CallbackFailures
}

// Observation 业务作用：公开安全的实际连接、任务和最近故障证据。
// 参数说明: 无。
// 返回：独立有界快照，空资源返回零值。
func (c ManagedSocketClient) Observation() naws.ClientObservation {
	if c.client == nil {
		return naws.ClientObservation{}
	}
	return c.client.Observation()
}

// String 业务作用：避免普通格式化递归展开底层凭据或内部网络对象。
// 参数说明: 无。
// 返回：固定安全摘要。
func (c ManagedSocketClient) String() string {
	return "napp.ManagedSocketClient"
}

// GoString 业务作用：避免详细格式化递归展开出站计划。
// 参数说明: 无。
// 返回：固定安全摘要。
func (c ManagedSocketClient) GoString() string {
	return c.String()
}

// LogValue 业务作用：为结构化日志提供不包含对端配置的固定值。
// 参数说明: 无。
// 返回：安全字符串值。
func (c ManagedSocketClient) LogValue() slog.Value {
	return slog.StringValue(c.String())
}
