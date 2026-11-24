package nagrpc

import "google.golang.org/grpc"

const maxHTTP2ConcurrentStreams = 65_535

// HTTP2Limits 为监听器固定传输流数量、流控窗口、未压缩头列表和 HPACK 动态表大小。
type HTTP2Limits struct {
	MaxConcurrentStreams         uint32 // 零值按每连接和监听器的业务并发上限取较小值。
	InitialStreamWindowBytes     int32
	InitialConnectionWindowBytes int32
	MaxHeaderListBytes           uint32
	HeaderTableBytes             uint32
	Control                      ControlFrameLimits
}

// defaultHTTP2Limits 业务作用：建立可在连接容量内稳定计算的 HTTP/2 内存边界。
// 参数说明: 无。
// 返回：每流 64 KiB、每连接 1 MiB、头列表 16 KiB、HPACK 动态表 4 KiB。
func defaultHTTP2Limits() HTTP2Limits {
	return HTTP2Limits{
		InitialStreamWindowBytes:     64 << 10,
		InitialConnectionWindowBytes: 1 << 20,
		MaxHeaderListBytes:           16 << 10,
		HeaderTableBytes:             4 << 10,
		Control:                      defaultControlFrameLimits(),
	}
}

// valid 业务作用：确保公布的并发流边界和连接接收窗口一致，避免对端取得无法容纳的流控资格。
// 参数说明: 无。
// 返回：传输流数合法且连接窗口能容纳最多 16 个所公布流的窗口时为 true。
func (h HTTP2Limits) valid() bool {
	minimumConnection := int64(h.InitialStreamWindowBytes) * int64(min(h.MaxConcurrentStreams, 16))
	return h.MaxConcurrentStreams > 0 && h.MaxConcurrentStreams <= maxHTTP2ConcurrentStreams &&
		h.InitialStreamWindowBytes >= 64<<10 && h.InitialStreamWindowBytes <= 1<<20 &&
		h.InitialConnectionWindowBytes >= 64<<10 && h.InitialConnectionWindowBytes <= 16<<20 &&
		int64(h.InitialConnectionWindowBytes) >= minimumConnection &&
		h.MaxHeaderListBytes > 0 && h.MaxHeaderListBytes <= 64<<10 &&
		h.HeaderTableBytes > 0 && h.HeaderTableBytes <= 16<<10 && h.Control.valid()
}

// serverOptions 业务作用：将冻结的并发流、窗口和 HPACK 容量安装到实际 HTTP/2 驱动。
// 参数说明: 无。
// 返回：安装实际传输并发与头部限制，并以固定每流和连接窗口关闭自适应增长。
func (h HTTP2Limits) serverOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxConcurrentStreams(h.MaxConcurrentStreams),
		grpc.StaticStreamWindowSize(h.InitialStreamWindowBytes),
		grpc.StaticConnWindowSize(h.InitialConnectionWindowBytes),
		grpc.MaxHeaderListSize(h.MaxHeaderListBytes),
		grpc.HeaderTableSize(h.HeaderTableBytes),
	}
}
