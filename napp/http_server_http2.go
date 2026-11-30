package napp

import (
	"errors"
	"io"
	"os"
	"strings"
	"time"

	"nasa/nabudget"
	"nasa/napp/internal/http2server"
)

// HTTP2TransportOptions 声明同一明文端口的 h2c prior knowledge 资源配置。
type HTTP2TransportOptions struct {
	MaxConcurrentStreams         uint32
	InitialStreamWindowSize      uint32
	InitialConnectionWindowSize  uint32
	MaxFrameSize                 uint32
	MaxHeaderListSize            uint32
	HeaderTableSize              uint32
	MaxSendBufferSize            uint32 // 单条流交给引擎的待发送正文上限，零值使用 64 KiB。
	MaxPendingAcceptResetStreams uint32 // 等待接纳时已被对端取消的流上限。
	MaxLocalErrorResetStreams    uint32 // 该连接因协议错误由本端复位的流上限。
	KeepAliveInterval            time.Duration
	KeepAliveTimeout             time.Duration
	EnableConnectProtocol        bool // 在当前监听声明 RFC 8441。
}

// ErrHTTP2ConnectUnsupported 保留旧驱动的 Extended CONNECT 错误分类。
//
// Deprecated: HTTP/2 监听已具备独立的 Extended CONNECT 开关。
var ErrHTTP2ConnectUnsupported = errors.New("napp: HTTP/2 extended CONNECT is unavailable for this listener")

const http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
const defaultHTTP2SendBufferSize = 64 << 10
const maxHTTP2SendBufferSize = 1 << 20
const defaultHTTP2ResetStreams = 20
const maxHTTP2ResetStreams = 1024

// Read 把判定阶段的原始 TCP 字节无损交给标准 HTTP 处理。
//
// 业务作用：协议分流已经取得的字节仍属于原请求，按原顺序交付给选定的实际引擎。
// 参数说明:
//   - output：当前协议驱动的读取目标。
//
// 返回：先交付保留的前言或 HTTP/1 首段，再直接读取原套接字。
func (conn *ownedHTTPConnection) Read(output []byte) (int, error) {
	if !conn.owner.http2 || len(output) == 0 {
		return conn.Conn.Read(output)
	}
	conn.read.Lock()
	copied := copy(output, conn.replay)
	conn.replay = conn.replay[copied:]
	conn.read.Unlock()
	if copied != 0 {
		return copied, nil
	}
	return conn.Conn.Read(output)
}

// selectProtocol 业务作用：在真实连接移交给引擎前区分 HTTP/1 与完整 h2c 前言，使各协议拥有独立头部预算。
// 参数说明：
// - timeout：原监听允许首次协议判定的最长时间。
// 返回：完整 h2c 前言确认为 true，短前言超时或原连接不可读时由调用者关闭连接。
func (conn *ownedHTTPConnection) selectProtocol(timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	if err := conn.Conn.SetReadDeadline(deadline); err != nil {
		return false, err
	}
	first, err := readHTTP2Preface(conn.Conn)
	if err != nil {
		// 只有真实字节完成分流才允许接管，半前言超时不能交给另一个协议解析。
		conn.recordProtocolFailure()
		return false, err
	}
	conn.replay = first
	if len(first) == len(http2ClientPreface) && string(first) == http2ClientPreface {
		// 已有协议证明才观察 HTTP/2 输出，HTTP/1 或升级正文不参与帧判定。
		if err := conn.Conn.SetReadDeadline(time.Time{}); err != nil {
			return false, err
		}
		conn.h2Output.Store(new(http2ConnectionOutcome))
		return true, nil
	}
	// HTTP/1 首个请求头保持原读取截止，不能通过缓慢前言分流取得新的完整时限。
	conn.firstHTTP1Headers = deadline
	return false, nil
}

// SetReadDeadline 业务作用：将 HTTP/1 首次分流与读取请求头绑定到同一原期限。
// 参数说明：
// - deadline：标准协议引擎为当前读阶段请求的截止时间，零值表示解除上阶段限制。
// 返回：实际套接字设置结果。首个请求头完成后的正文、复用或接管继续使用引擎自身期限。
func (conn *ownedHTTPConnection) SetReadDeadline(deadline time.Time) error {
	if !conn.owner.http2 {
		return conn.Conn.SetReadDeadline(deadline)
	}
	conn.read.Lock()
	defer conn.read.Unlock()
	if !conn.firstHTTP1Headers.IsZero() {
		if deadline.IsZero() {
			conn.firstHTTP1Headers = time.Time{}
		} else if conn.firstHTTP1Headers.Before(deadline) {
			deadline = conn.firstHTTP1Headers
		}
	}
	return conn.Conn.SetReadDeadline(deadline)
}

// readHTTP2Preface 在原连接已设置的读取期限内保留协议判定字节。
//
// 业务作用：普通 HTTP/1 在首个不同字节即确立分流，h2c 必须证明完整前言。
// 参数说明:
//   - source：当前已经受接入期限保护的原 TCP 流。
//
// 返回：原样回放首段；正在匹配前言但失败时不返回部分字节。
func readHTTP2Preface(source io.Reader) ([]byte, error) {
	var header [len(http2ClientPreface)]byte
	for index := range len(http2ClientPreface) {
		if _, err := io.ReadFull(source, header[index:index+1]); err != nil {
			return nil, err
		}
		if header[index] != http2ClientPreface[index] {
			return header[:index+1], nil
		}
	}
	return header[:], nil
}

// freezeHTTP2Transport 固定当前 HTTP/2 监听使用的请求和连接额度。
//
// 业务作用：解码、流控、复位与探活共用同一份启动配置，确保每个监听独立承担已声明的传输责任。
// 参数说明:
//   - configured：宿主原 HTTP/2 声明，各零值使用本应用的缺省额度。
//
// 返回：可交给明文 HTTP/2 驱动的冻结选项。任意字段超出支持范围时拒绝。
func freezeHTTP2Transport(configured HTTP2TransportOptions) (*http2server.Config, error) {
	plan := http2server.Config{
		MaxConcurrentStreams:         uint32(positiveHTTP2Value(configured.MaxConcurrentStreams, 128)),
		MaxUploadBufferPerStream:     int32(positiveHTTP2Value(configured.InitialStreamWindowSize, 64<<10)),
		MaxUploadBufferPerConnection: int32(positiveHTTP2Value(configured.InitialConnectionWindowSize, 1<<20)),
		MaxReadFrameSize:             uint32(positiveHTTP2Value(configured.MaxFrameSize, 16<<10)),
		MaxHeaderListSize:            uint32(positiveHTTP2Value(configured.MaxHeaderListSize, 16<<10)),
		MaxDecoderHeaderTableSize:    uint32(positiveHTTP2Value(configured.HeaderTableSize, 4<<10)),
		MaxEncoderHeaderTableSize:    uint32(positiveHTTP2Value(configured.HeaderTableSize, 4<<10)),
		MaxPendingAcceptResetStreams: uint32(positiveHTTP2Value(configured.MaxPendingAcceptResetStreams, defaultHTTP2ResetStreams)),
		MaxLocalErrorResetStreams:    uint32(positiveHTTP2Value(configured.MaxLocalErrorResetStreams, defaultHTTP2ResetStreams)),
		SendPingTimeout:              configured.KeepAliveInterval,
		PingTimeout:                  configured.KeepAliveTimeout,
		EnableConnectProtocol:        configured.EnableConnectProtocol || globalHTTP2ConnectEnabled(),
	}
	if plan.SendPingTimeout == 0 {
		plan.SendPingTimeout = 30 * time.Second
	}
	if plan.PingTimeout == 0 {
		plan.PingTimeout = 10 * time.Second
	}
	if plan.MaxConcurrentStreams > 65535 ||
		plan.MaxUploadBufferPerStream < 1 || plan.MaxUploadBufferPerStream > 1<<20 ||
		plan.MaxUploadBufferPerConnection < 1 || plan.MaxUploadBufferPerConnection > 16<<20 ||
		plan.MaxReadFrameSize < 16<<10 || plan.MaxReadFrameSize > 65535 ||
		plan.MaxDecoderHeaderTableSize > 16<<10 || plan.MaxHeaderListSize > 64<<10 ||
		configured.MaxSendBufferSize > maxHTTP2SendBufferSize ||
		plan.MaxPendingAcceptResetStreams > maxHTTP2ResetStreams || plan.MaxLocalErrorResetStreams > maxHTTP2ResetStreams ||
		plan.SendPingTimeout < time.Millisecond || plan.SendPingTimeout > nabudget.MaxRequestDuration ||
		plan.PingTimeout < time.Millisecond || plan.PingTimeout > nabudget.MaxRequestDuration {
		return nil, ErrHTTPServerOptions
	}
	return &plan, nil
}

// globalHTTP2ConnectEnabled 业务作用：保留宿主使用 GODEBUG 明确开放扩展 CONNECT 的行为。
//
// 参数说明: 无。
// 返回：进程最后一个 http2xconnect 声明为 1 时开放，缺席时由监听独立决定。
func globalHTTP2ConnectEnabled() bool {
	enabled := false
	for _, value := range strings.Split(os.Getenv("GODEBUG"), ",") {
		if key, setting, found := strings.Cut(value, "="); found && key == "http2xconnect" {
			enabled = setting == "1"
		}
	}
	return enabled
}

// positiveHTTP2Value 保留显式运输限额或填充自身固定默认。
//
// 业务作用：配置先冻结为有界整数，不让底层按运行环境选择另一套容量值。
// 参数说明:
//   - configured：宿主原字段值，零表示使用缺省。
//   - fallback：此字段允许的固定默认值。
//
// 返回：原值或默认值转换后的 Go 整数，超界由调用者统一拒绝。
func positiveHTTP2Value(configured uint32, fallback int) int {
	if configured == 0 {
		return fallback
	}
	return int(configured)
}
