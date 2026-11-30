package napp

import (
	"errors"
	"io"
	"net/http"
	"time"

	"nasa/nabudget"
	"nasa/napp/internal/http2server"
)

// HTTP2TransportOptions 声明同一明文端口的 h2c prior knowledge 资源配置。
type HTTP2TransportOptions struct {
	MaxConcurrentStreams        uint32
	InitialStreamWindowSize     uint32
	InitialConnectionWindowSize uint32
	MaxFrameSize                uint32
	MaxHeaderListSize           uint32
	HeaderTableSize             uint32
	MaxSendBufferSize           uint32 // 单条流交给引擎的待发送正文上限，零值使用 64 KiB。
	KeepAliveInterval           time.Duration
	KeepAliveTimeout            time.Duration
	EnableConnectProtocol       bool // 在当前监听声明 RFC 8441。
}

// ErrHTTP2ConnectUnsupported 表示当前标准驱动没有独立监听的 Extended CONNECT 能力。
var ErrHTTP2ConnectUnsupported = errors.New("napp: HTTP/2 extended CONNECT is unavailable for this listener")

const http2HeaderOverhead = 320
const http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
const defaultHTTP2SendBufferSize = 64 << 10
const maxHTTP2SendBufferSize = 1 << 20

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

// freezeHTTP2Transport 固定 Go HTTP/2 引擎实际支持的请求和连接边界。
//
// 业务作用：校验请求、发送及连接预算，拒绝可能被底层替换成其它默认值的配置。
// 参数说明:
//   - configured：宿主显式启用的 h2c 配置，各零值使用固定缺省。
//
// 返回：可直接安装的 net/http 选项与头部字节额度；字段越界返回固定错误。
func freezeHTTP2Transport(configured HTTP2TransportOptions) (*http.HTTP2Config, int, error) {
	options := http.HTTP2Config{
		MaxConcurrentStreams:          positiveHTTP2Value(configured.MaxConcurrentStreams, 128),
		MaxReceiveBufferPerStream:     positiveHTTP2Value(configured.InitialStreamWindowSize, 64<<10),
		MaxReceiveBufferPerConnection: positiveHTTP2Value(configured.InitialConnectionWindowSize, 1<<20),
		MaxReadFrameSize:              positiveHTTP2Value(configured.MaxFrameSize, 16<<10),
		MaxDecoderHeaderTableSize:     positiveHTTP2Value(configured.HeaderTableSize, 4<<10),
		MaxEncoderHeaderTableSize:     positiveHTTP2Value(configured.HeaderTableSize, 4<<10),
		SendPingTimeout:               configured.KeepAliveInterval,
		PingTimeout:                   configured.KeepAliveTimeout,
	}
	if options.SendPingTimeout == 0 {
		options.SendPingTimeout = 30 * time.Second
	}
	if options.PingTimeout == 0 {
		options.PingTimeout = 10 * time.Second
	}
	headers := positiveHTTP2Value(configured.MaxHeaderListSize, 16<<10)
	if options.MaxConcurrentStreams < 1 || options.MaxConcurrentStreams > 65535 ||
		options.MaxReceiveBufferPerStream < 1 || options.MaxReceiveBufferPerStream > 1<<20 ||
		options.MaxReceiveBufferPerConnection < 1 || options.MaxReceiveBufferPerConnection > 16<<20 ||
		options.MaxReadFrameSize < 16<<10 || options.MaxReadFrameSize > 65535 ||
		options.MaxDecoderHeaderTableSize < 1 || options.MaxDecoderHeaderTableSize > 16<<10 ||
		headers < 1 || headers > 64<<10 ||
		configured.MaxSendBufferSize > maxHTTP2SendBufferSize ||
		options.SendPingTimeout < time.Millisecond || options.SendPingTimeout > nabudget.MaxRequestDuration ||
		options.PingTimeout < time.Millisecond || options.PingTimeout > nabudget.MaxRequestDuration {
		return nil, 0, ErrHTTPServerOptions
	}
	if configured.EnableConnectProtocol && !usesExactHTTP2Engine(configured) && !enableHTTP2ConnectProtocol(&options) {
		// 原设置必须由当前监听的协议驱动执行，不能借进程开关影响其它监听。
		return nil, 0, errors.Join(ErrHTTPServerOptions, ErrHTTP2ConnectUnsupported)
	}
	// 只在 HTTP/2 引擎使用这个值，net/http 加固定字段开销后发布 SETTINGS_MAX_HEADER_LIST_SIZE。
	return &options, headers - http2HeaderOverhead, nil
}

// usesExactHTTP2Engine 业务作用：在标准引擎无法保留精确运输额度时选择支持该额度的驱动。
//
// 参数说明:
//   - configured：当前监听冻结前的原始 HTTP/2 声明。
//
// 返回：需要由独立协议状态应用精确额度时为 true。
func usesExactHTTP2Engine(configured HTTP2TransportOptions) bool {
	return configured.MaxHeaderListSize != 0 && configured.MaxHeaderListSize <= http2HeaderOverhead ||
		configured.InitialConnectionWindowSize != 0 && configured.InitialConnectionWindowSize < 65535
}

// exactHTTP2Config 业务作用：把同一份已经校验的监听预算交给独立的 HTTP/2 引擎。
//
// 参数说明:
//   - options：监听已冻结的原流控、帧、动态表和探活预算。
//   - headers：在 SETTINGS 和解码器中共用的确切未压缩额度。
//   - connect：本监听是否允许扩展 CONNECT。
//
// 返回：独立引擎可原样使用的冻结配置。
func exactHTTP2Config(options *http.HTTP2Config, headers int, connect bool) http2server.Config {
	return http2server.Config{
		MaxConcurrentStreams:         uint32(options.MaxConcurrentStreams),
		MaxDecoderHeaderTableSize:    uint32(options.MaxDecoderHeaderTableSize),
		MaxEncoderHeaderTableSize:    uint32(options.MaxEncoderHeaderTableSize),
		MaxReadFrameSize:             uint32(options.MaxReadFrameSize),
		MaxHeaderListSize:            uint32(headers),
		MaxUploadBufferPerConnection: int32(options.MaxReceiveBufferPerConnection),
		MaxUploadBufferPerStream:     int32(options.MaxReceiveBufferPerStream),
		SendPingTimeout:              options.SendPingTimeout,
		PingTimeout:                  options.PingTimeout,
		EnableConnectProtocol:        connect,
	}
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
