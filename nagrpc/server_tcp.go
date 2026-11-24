package nagrpc

import (
	"net"
	"time"
)

// TCPSocketOptions 设置已接入 TCP 连接的保活探测和 Nagle 行为。
type TCPSocketOptions struct {
	KeepaliveIdle     time.Duration
	KeepaliveInterval time.Duration
	KeepaliveProbes   int
	EnableNagle       bool
}

// defaultTCPSocketOptions 业务作用：为受理连接使用有界保活和低延迟发送。
// 参数说明: 无。
// 返回：空闲 60 秒、探测间隔 10 秒、最多 3 次未应答探测，并启用 TCP_NODELAY。
func defaultTCPSocketOptions() TCPSocketOptions {
	return TCPSocketOptions{
		KeepaliveIdle:     time.Minute,
		KeepaliveInterval: 10 * time.Second,
		KeepaliveProbes:   3,
	}
}

// withDefaults 业务作用：将未提交的 socket 保活值冻结为明确选项，保留宿主的 Nagle 选择。
// 参数说明: 无。
// 返回：可供绑定校验并应用到实际 TCP 连接的选项副本。
func (options TCPSocketOptions) withDefaults() TCPSocketOptions {
	defaults := defaultTCPSocketOptions()
	if options.KeepaliveIdle == 0 {
		options.KeepaliveIdle = defaults.KeepaliveIdle
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = defaults.KeepaliveInterval
	}
	if options.KeepaliveProbes == 0 {
		options.KeepaliveProbes = defaults.KeepaliveProbes
	}
	return options
}

// valid 业务作用：拒绝无效探测期限及超出内核有符号整数表示范围的探测计数。
// 参数说明: 无。
// 返回：全部选项可表示时通过，平台对单个 socket 的实际允许范围由内核执行。
func (options TCPSocketOptions) valid() bool {
	return options.KeepaliveIdle > 0 && options.KeepaliveIdle <= maxKeepaliveDuration &&
		options.KeepaliveInterval > 0 && options.KeepaliveInterval <= maxKeepaliveDuration &&
		options.KeepaliveProbes > 0 && options.KeepaliveProbes <= (1<<31)-1
}

// apply 业务作用：在传输握手之前向真实 TCP socket 安装低延迟和存活探测选项。
// 参数说明：
// - connection：已经取得接入资格的原 TCP 连接。
// 返回：全部配置成功时交付 nil，任一步失败时保留内核错误供调用方回收当前连接。
func (options TCPSocketOptions) apply(connection *net.TCPConn) error {
	if err := connection.SetNoDelay(!options.EnableNagle); err != nil {
		return err
	}
	return connection.SetKeepAliveConfig(net.KeepAliveConfig{
		Enable:   true,
		Idle:     options.KeepaliveIdle,
		Interval: options.KeepaliveInterval,
		Count:    options.KeepaliveProbes,
	})
}
