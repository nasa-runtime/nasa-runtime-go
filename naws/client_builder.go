package naws

import "time"

const maxClientRuntimeDuration = 365 * 24 * time.Hour

type clientSettings struct {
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
}

// ClientBuilder 修改尚未交付的出站配置，每次 Build 创建独立客户端。
type ClientBuilder struct {
	settings clientSettings
}

// NewClientBuilder 业务作用：为固定远端地址准备有界发送及原生协议设置。
// 参数说明：
// - addr：服务端原生 TCP 拨号地址。
// 返回：未访问网络的构造器，宿主可继续指定认证、时钟和容量。
func NewClientBuilder(addr string) *ClientBuilder {
	return &ClientBuilder{
		settings: clientSettings{
			addr:          addr,
			endpoint:      "/ws",
			version:       "1.0",
			autoHeartbeat: true,
			connectTO:     5 * time.Second,
			maxFrame:      16 << 20,
			queueCapacity: 256,
			reconnectMin:  200 * time.Millisecond,
			reconnectMax:  5 * time.Second,
		},
	}
}

// Endpoint 业务作用：声明实际握手使用的协议路由。
// 参数说明：
// - endpoint：由对端解释的原生协议路径。
// 返回：保留原值的构造器，最终路由授权由服务端裁决。
func (b *ClientBuilder) Endpoint(endpoint string) *ClientBuilder {
	b.settings.endpoint = endpoint
	return b
}

// Token 业务作用：固定本次握手及后续重连使用的认证材料。
// 参数说明：
// - token：原生认证要求的密钥或业务标记。
// 返回：保留原值的构造器，不访问对端。
func (b *ClientBuilder) Token(token string) *ClientBuilder {
	b.settings.token = token
	return b
}

// DeviceID 业务作用：附加供服务端识别终端的可选协议身份。
// 参数说明：
// - deviceID：原生鉴权中的设备标识，空值在握手中省略。
// 返回：保存设备标识的构造器。
func (b *ClientBuilder) DeviceID(deviceID string) *ClientBuilder {
	b.settings.deviceID = deviceID
	return b
}

// Version 业务作用：向服务端声明本客户端上报的协议版本字段。
// 参数说明：
// - version：握手中的业务版本声明，空值省略。
// 返回：保存声明的构造器，握手时不会自动更改原值。
func (b *ClientBuilder) Version(version string) *ClientBuilder {
	b.settings.version = version
	return b
}

// AutoHeartbeat 业务作用：控制认证后是否由本客户端维护 PING 和 PONG 失联检测。
// 参数说明：
// - enabled：是否为每个认证会话启动独立心跳责任。
// 返回：保存策略的构造器；关闭时不启动定时心跳。
func (b *ClientBuilder) AutoHeartbeat(enabled bool) *ClientBuilder {
	b.settings.autoHeartbeat = enabled
	return b
}

// ConnectTimeout 业务作用：为单次拨号、AUTH 写入及 AUTH_RESP 读取声明一个共同预算。
// 参数说明：
// - timeout：请求的正时长，Build 将其收敛到合法计时范围。
// 返回：保存首连和各次重连共享的单次预算的构造器。
func (b *ClientBuilder) ConnectTimeout(timeout time.Duration) *ClientBuilder {
	b.settings.connectTO = timeout
	return b
}

// MaxFrame 业务作用：单独设置物理帧限制，保留原发送队列条数。
// 参数说明：
// - bytes：类型、模式及正文的最大帧字节数。
// 返回：保存帧界的构造器；Build 将上限收敛到 1 字节至 16 MiB。
func (b *ClientBuilder) MaxFrame(bytes int) *ClientBuilder {
	b.settings.maxFrame = bytes
	return b
}

// Capacity 业务作用：为已认证的出站连接限制物理待发送条数和每帧协议字节。
// 参数说明：
// - queueCapacity：每个活动连接允许等待写出的帧数。
// - maxFrameBytes：类型、模式和正文的单帧字节范围。
// 返回：同一构造器；Build 将队列限制收敛到 1 至 4096，帧限制收敛到 1 字节至 16 MiB。
func (b *ClientBuilder) Capacity(queueCapacity, maxFrameBytes int) *ClientBuilder {
	b.settings.queueCapacity = queueCapacity
	b.settings.maxFrame = maxFrameBytes
	return b
}

// AutoReconnect 业务作用：允许首次认证成功后的物理断线通过原客户端重新取得认证权。
// 参数说明：
// - enabled：是否在首连有效后运行自动重连。
// 返回：保存策略的构造器，首次连接失败仍由原调用处理。
func (b *ClientBuilder) AutoReconnect(enabled bool) *ClientBuilder {
	b.settings.autoReconnect = enabled
	return b
}

// ReconnectBackoff 业务作用：限制断线后同一 owner 的指数退避时间，避免持续失败消耗无界重试频率。
// 参数说明：
// - minimum：第一次重连及恢复后再次失联的最小等待时间。
// - maximum：连续重连失败的最大等待时间，Build 保证不低于最小值。
// 返回：保存请求区间的构造器；实际计时范围由 Build 固定。
func (b *ClientBuilder) ReconnectBackoff(minimum, maximum time.Duration) *ClientBuilder {
	b.settings.reconnectMin = minimum
	b.settings.reconnectMax = maximum
	return b
}

// Build 业务作用：交付独立的出站客户端，并固定以后实际使用的计时和容量。
// 参数说明: 无。
// 返回：尚未连接的原会话 owner；后续改写 builder 或另一次 Build 无法变更其设置、回调或物理代次。
func (b *ClientBuilder) Build() *Client {
	settings := b.settings
	settings.connectTO = boundedClientDuration(settings.connectTO)
	settings.reconnectMin = boundedClientDuration(settings.reconnectMin)
	settings.reconnectMax = max(boundedClientDuration(settings.reconnectMax), settings.reconnectMin)
	settings.queueCapacity = min(max(settings.queueCapacity, 1), 4096)
	settings.maxFrame = min(max(settings.maxFrame, 1), 16<<20)
	return &Client{
		clientSettings: settings,
		handlers:       make(map[string]ClientEventCallback),
	}
}

// boundedClientDuration 业务作用：保证外部时长能够安全计时，阻止零退避导致集中重试。
// 参数说明：
// - duration：构造器收到的单次连接或重连时间。
// 返回：限制在 1 毫秒至 365 天内的实际参数。
func boundedClientDuration(duration time.Duration) time.Duration {
	return min(max(duration, time.Millisecond), maxClientRuntimeDuration)
}
