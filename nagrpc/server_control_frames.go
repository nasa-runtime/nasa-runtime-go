package nagrpc

import (
	"errors"
	"net"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/http2"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// ControlFrameLimits 为单连接及监听器所有连接设置入站 HTTP/2 控制帧速率。
type ControlFrameLimits struct {
	FramesPerSecond      uint32
	Burst                uint32
	TotalFramesPerSecond uint32
	TotalBurst           uint32
}

var errControlFrameCapacity = errors.New("nagrpc: HTTP/2 control frame capacity exhausted")

type listenerControlFrames struct {
	mu     sync.Mutex
	bucket tokenBucket
}

type controlFrameCredentials struct {
	credentials.TransportCredentials
	capacity *listenerControlFrames
	limits   ControlFrameLimits
}

type controlFrameConn struct {
	net.Conn
	capacity         *listenerControlFrames
	bucket           tokenBucket
	prefaceRemaining int
	header           [9]byte
	headerBytes      int
	payloadRemaining int
}

// defaultControlFrameLimits 业务作用：为单连接和整个监听器设置有限的 HTTP/2 协议控制开销。
// 参数说明: 无。
// 返回：单连接每秒 100、突发 200，监听器每秒 10000、突发 20000。
func defaultControlFrameLimits() ControlFrameLimits {
	return ControlFrameLimits{
		FramesPerSecond:      100,
		Burst:                200,
		TotalFramesPerSecond: 10_000,
		TotalBurst:           20_000,
	}
}

// valid 业务作用：阻止关闭控制帧保护或配置大于允许包络的速率。
// 参数说明: 无。
// 返回：两个速率为正，突发至少覆盖一秒额度且全部在硬上限内时通过。
func (l ControlFrameLimits) valid() bool {
	return l.FramesPerSecond > 0 && l.FramesPerSecond <= 1000 && l.Burst >= l.FramesPerSecond && l.Burst <= 2000 &&
		l.TotalFramesPerSecond > 0 && l.TotalFramesPerSecond <= 100_000 &&
		l.TotalBurst >= l.TotalFramesPerSecond && l.TotalBurst <= 200_000
}

// withControlFrameLimits 业务作用：在明文或已解密的 HTTP/2 接收路径安装同一监听器的两级门禁。
// 参数说明：
// - transport：已验证的服务端 TLS 凭证，nil 为明文连接。
// - limits：已冻结的单连接和监听器速率。
// 返回：可用于原服务端的传输凭证，独立绑定节点不会共用预算。
func withControlFrameLimits(transport credentials.TransportCredentials, limits ControlFrameLimits) credentials.TransportCredentials {
	if transport == nil {
		transport = insecure.NewCredentials()
	}
	return &controlFrameCredentials{
		TransportCredentials: transport,
		capacity: &listenerControlFrames{
			bucket: newTokenBucket(limits.TotalFramesPerSecond, limits.TotalBurst, time.Now()),
		},
		limits: limits,
	}
}

// ServerHandshake 业务作用：保留真实握手与认证结果，再为同一连接的明文协议输入安装额度。
// 参数说明：
// - raw：监听器持有的原 TCP 连接。
// 返回：握手成功后返回受控协议连接与原认证信息，失败透传原握手结局。
func (c *controlFrameCredentials) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	connection, identity, err := c.TransportCredentials.ServerHandshake(raw)
	if err != nil {
		return nil, nil, err
	}
	return &controlFrameConn{
		Conn:             connection,
		capacity:         c.capacity,
		bucket:           newTokenBucket(c.limits.FramesPerSecond, c.limits.Burst, time.Now()),
		prefaceRemaining: len(http2.ClientPreface),
	}, identity, nil
}

// Clone 业务作用：保持原 TLS 复制语义，并为同一绑定节点保留同一个合计预算。
// 参数说明: 无。
// 返回：新的凭证句柄共享本监听器原控制帧 owner。
func (c *controlFrameCredentials) Clone() credentials.TransportCredentials {
	return &controlFrameCredentials{
		TransportCredentials: c.TransportCredentials.Clone(),
		capacity:             c.capacity,
		limits:               c.limits,
	}
}

// Read 业务作用：在 gRPC 解析之前对已经完成握手转换的协议数据计入实际控制帧。
// 参数说明：
// - buffer：传输准备接收本次协议数据的缓冲区。
// 返回：额度充足时交付原读取。控制帧超限时返回连接级终止错误。
func (c *controlFrameConn) Read(buffer []byte) (int, error) {
	n, err := c.Conn.Read(buffer)
	if n > 0 && !c.account(buffer[:n]) {
		return 0, errControlFrameCapacity
	}
	return n, err
}

// SyscallConn 业务作用：保留原连接的 socket 观测能力，协议包装只影响实际读取。
// 参数说明: 无。
// 返回：底层提供时返回原 socket 访问，缺少该能力时返回 ErrUnsupported。
func (c *controlFrameConn) SyscallConn() (syscall.RawConn, error) {
	if raw, ok := c.Conn.(syscall.Conn); ok {
		return raw.SyscallConn()
	}
	return nil, errors.ErrUnsupported
}

// account 业务作用：在任意分段边界识别完整 HTTP/2 帧头，只对指定控制帧消费容量。
// 参数说明：
// - data：原协议流本次新读到的连续字节。
// 返回：全部识别出的控制帧获得额度时通过，原传输继续执行协议有效性校验。
func (c *controlFrameConn) account(data []byte) bool {
	skip := min(len(data), c.prefaceRemaining)
	c.prefaceRemaining -= skip
	data = data[skip:]
	for len(data) > 0 {
		if c.payloadRemaining > 0 {
			skip := min(len(data), c.payloadRemaining)
			c.payloadRemaining -= skip
			data = data[skip:]
			continue
		}
		read := copy(c.header[c.headerBytes:], data)
		c.headerBytes += read
		data = data[read:]
		if c.headerBytes != len(c.header) {
			continue
		}
		c.payloadRemaining = int(c.header[0])<<16 | int(c.header[1])<<8 | int(c.header[2])
		c.headerBytes = 0
		switch http2.FrameType(c.header[3]) {
		case http2.FrameSettings, http2.FramePing, http2.FrameRSTStream:
			if !c.takeControlFrame(time.Now()) {
				return false
			}
		}
	}
	return true
}

// takeControlFrame 业务作用：先取得单连接额度，再取得独立的监听器合计额度。
// 参数说明：
// - now：实际收到完整控制帧头的单调时刻。
// 返回：两级均可立即受理时通过，任一耗尽只让当前连接终止。
func (c *controlFrameConn) takeControlFrame(now time.Time) bool {
	if !c.bucket.take(now) {
		return false
	}
	shared := c.capacity
	shared.mu.Lock()
	defer shared.mu.Unlock()
	return shared.bucket.take(time.Now())
}
