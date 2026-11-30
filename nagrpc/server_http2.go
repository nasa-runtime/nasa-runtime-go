package nagrpc

import (
	"net/http"

	"nasa/internal/http2server"
)

const (
	maxHTTP2ConcurrentStreams = 65_535
	defaultHTTP2FrameSize     = 16 << 10
	defaultHTTP2SendBuffer    = 64 << 10
	defaultHTTP2ResetLimit    = 20
)

// HTTP2Limits 为监听器固定传输流数量、流控窗口、未压缩头列表和 HPACK 动态表大小。
type HTTP2Limits struct {
	MaxConcurrentStreams         uint32 // 零值按每连接和监听器的业务并发上限取较小值。
	InitialStreamWindowBytes     int32
	InitialConnectionWindowBytes int32
	MaxHeaderListBytes           uint32
	HeaderTableBytes             uint32
	MaxFrameSize                 uint32
	MaxSendBufferSize            uint32
	MaxPendingAcceptResetStreams uint32
	MaxLocalErrorResetStreams    uint32
	Control                      ControlFrameLimits
}

// defaultHTTP2Limits 业务作用：建立可在连接容量内稳定计算的 HTTP/2 内存边界。
// 参数说明: 无。
// 返回：每流 64 KiB、每连接 1 MiB、头列表和帧各 16 KiB、HPACK 动态表 4 KiB、发送额度 64 KiB，两类复位分别允许 20 条。
func defaultHTTP2Limits() HTTP2Limits {
	return HTTP2Limits{
		InitialStreamWindowBytes:     64 << 10,
		InitialConnectionWindowBytes: 1 << 20,
		MaxHeaderListBytes:           16 << 10,
		HeaderTableBytes:             4 << 10,
		MaxFrameSize:                 defaultHTTP2FrameSize,
		MaxSendBufferSize:            defaultHTTP2SendBuffer,
		MaxPendingAcceptResetStreams: defaultHTTP2ResetLimit,
		MaxLocalErrorResetStreams:    defaultHTTP2ResetLimit,
		Control:                      defaultControlFrameLimits(),
	}
}

// withTransportDefaults 业务作用：为传统 Go 配置补齐新增的帧、发送和复位预算。
// 参数说明: 无。
// 返回：显式配置保持原值，省略的四种独立额度采用监听默认值。
func (h HTTP2Limits) withTransportDefaults() HTTP2Limits {
	if h.MaxFrameSize == 0 {
		h.MaxFrameSize = defaultHTTP2FrameSize
	}
	if h.MaxSendBufferSize == 0 {
		h.MaxSendBufferSize = defaultHTTP2SendBuffer
	}
	if h.MaxPendingAcceptResetStreams == 0 {
		h.MaxPendingAcceptResetStreams = defaultHTTP2ResetLimit
	}
	if h.MaxLocalErrorResetStreams == 0 {
		h.MaxLocalErrorResetStreams = defaultHTTP2ResetLimit
	}
	return h
}

// valid 业务作用：确保公布的并发流边界和连接接收窗口一致，避免对端取得无法容纳的流控资格。
// 参数说明: 无。
// 返回：传输流数合法且连接窗口能容纳最多 16 个所公布流的窗口时为 true。
func (h HTTP2Limits) valid() bool {
	minimumConnection := int64(h.InitialStreamWindowBytes) * int64(min(h.MaxConcurrentStreams, 16))
	return h.MaxConcurrentStreams > 0 && h.MaxConcurrentStreams <= maxHTTP2ConcurrentStreams &&
		h.InitialStreamWindowBytes > 0 && h.InitialStreamWindowBytes <= 1<<20 &&
		h.InitialConnectionWindowBytes > 0 && h.InitialConnectionWindowBytes <= 16<<20 &&
		int64(h.InitialConnectionWindowBytes) >= minimumConnection &&
		h.MaxHeaderListBytes > 0 && h.MaxHeaderListBytes <= 64<<10 &&
		h.HeaderTableBytes > 0 && h.HeaderTableBytes <= 16<<10 &&
		h.MaxFrameSize >= defaultHTTP2FrameSize && h.MaxFrameSize <= 65_535 &&
		h.MaxSendBufferSize > 0 && h.MaxSendBufferSize <= 1<<20 &&
		h.MaxPendingAcceptResetStreams > 0 && h.MaxPendingAcceptResetStreams <= 1024 &&
		h.MaxLocalErrorResetStreams > 0 && h.MaxLocalErrorResetStreams <= 1024 && h.Control.valid()
}

// transportConfig 业务作用：把监听冻结的额度交给当前连接真实的 HTTP/2 接收、探活和排干。
// 参数说明：
// - connection：监听冻结的连接活动设置。
// - ready：真实 SETTINGS 生效后解除原握手时限的动作。
// 返回：这条连接协议循环使用的独立配置。
func (h HTTP2Limits) transportConfig(connection ConnectionLimits, ready func() error) http2server.Config {
	return http2server.Config{
		MaxConcurrentStreams:         h.MaxConcurrentStreams,
		MaxDecoderHeaderTableSize:    h.HeaderTableBytes,
		MaxEncoderHeaderTableSize:    h.HeaderTableBytes,
		MaxReadFrameSize:             h.MaxFrameSize,
		MaxHeaderListSize:            h.MaxHeaderListBytes,
		MaxPendingAcceptResetStreams: h.MaxPendingAcceptResetStreams,
		MaxLocalErrorResetStreams:    h.MaxLocalErrorResetStreams,
		MaxUploadBufferPerConnection: h.InitialConnectionWindowBytes,
		MaxUploadBufferPerStream:     h.InitialStreamWindowBytes,
		SendPingTimeout:              connection.KeepaliveInterval,
		PingTimeout:                  connection.KeepaliveTimeout,
		CloseAfterGracefulFlush:      true,
		ConfirmGracefulGoAway:        true,
		OnPeerSettings:               ready,
		RejectInvalidPath:            http.HandlerFunc(rejectInvalidRPCPath),
		RejectOversizedHeaders:       http.HandlerFunc(rejectOversizedRPCHeaders),
	}
}
