package napp

import (
	"io"
	"net/http"
	"time"

	"nasa/nabudget"
)

// HTTP2TransportOptions 声明同一明文端口的 h2c prior knowledge 资源配置。
type HTTP2TransportOptions struct {
	MaxConcurrentStreams        uint32
	InitialStreamWindowSize     uint32
	InitialConnectionWindowSize uint32
	MaxFrameSize                uint32
	MaxHeaderListSize           uint32
	HeaderTableSize             uint32
	KeepAliveInterval           time.Duration
	KeepAliveTimeout            time.Duration
}

const http2HeaderOverhead = 320
const http2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

type http2PrefaceProbe struct {
	decided bool
	replay  []byte
	err     error
}

// Read 把判定阶段的原始 TCP 字节无损交给标准 HTTP 处理。
//
// 业务作用：仍匹配 h2c 前言但已超时的连接应终止，不能带着半条前言回落到 HTTP/1。
// 参数说明:
//   - output：当前协议驱动的读取目标。
//
// 返回：完整的首段前言或首个 HTTP/1 字节及后续物理数据；判定失败时关闭原连接并返回错误。
func (conn *ownedHTTPConnection) Read(output []byte) (int, error) {
	if !conn.owner.http2 || len(output) == 0 {
		return conn.Conn.Read(output)
	}
	conn.read.Lock()
	if !conn.probe.decided {
		conn.probe.replay, conn.probe.err = readHTTP2Preface(conn.Conn)
		conn.probe.decided = true
		if conn.probe.err != nil {
			// 只有对端的原字节明确分流才允许协议接管，半前言超时不交原业务。
			conn.recordProtocolFailure()
			_ = conn.Close()
		} else {
			if len(conn.probe.replay) == len(http2ClientPreface) && string(conn.probe.replay) == http2ClientPreface {
				// 必须证明完整前言才观察 HTTP/2 输出；HTTP/1 或已经交接的升级正文走原连接。
				conn.h2Output.Store(new(http2ConnectionOutcome))
			}
			if conn.lifetime != nil {
				// 连接年龄从已确定的协议起算，前言判定仍使用它自己的读取期限。
				conn.lifetime.selected <- time.Now()
			}
		}
	}
	err := conn.probe.err
	copied := copy(output, conn.probe.replay)
	conn.probe.replay = conn.probe.replay[copied:]
	conn.read.Unlock()
	if err != nil || copied != 0 {
		return copied, err
	}
	return conn.Conn.Read(output)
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
// 业务作用：选择明确的 stream、流控、帧、头表及探活预算，拒绝可能被底层替换成其它默认值的配置。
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
		options.MaxReceiveBufferPerConnection < 65535 || options.MaxReceiveBufferPerConnection > 16<<20 ||
		options.MaxReadFrameSize < 16<<10 || options.MaxReadFrameSize > 65535 ||
		options.MaxDecoderHeaderTableSize < 1 || options.MaxDecoderHeaderTableSize > 16<<10 ||
		headers <= http2HeaderOverhead || headers > 64<<10 ||
		options.SendPingTimeout < time.Millisecond || options.SendPingTimeout > nabudget.MaxRequestDuration ||
		options.PingTimeout < time.Millisecond || options.PingTimeout > nabudget.MaxRequestDuration {
		return nil, 0, ErrHTTPServerOptions
	}
	// net/http 用共享 MaxHeaderBytes 加固定 HTTP/2 字段开销产生 SETTINGS_MAX_HEADER_LIST_SIZE。
	return &options, headers - http2HeaderOverhead, nil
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
