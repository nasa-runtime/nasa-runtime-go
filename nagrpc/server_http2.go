package nagrpc

import "google.golang.org/grpc"

// HTTP2Limits 为监听器固定流控窗口、未压缩头列表和 HPACK 动态表大小。
type HTTP2Limits struct {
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

// valid 业务作用：确保配置真实生效且有界，避免连接流控窗口过小而阻塞可受理的流。
// 参数说明：
// - maxStreams：当前连接与节点额度综合后的每连接实际流上限。
// 返回：各项可设置且连接窗口能容纳最多 16 个有效流窗口时返回 true。
func (h HTTP2Limits) valid(maxStreams int) bool {
	minimumConnection := int64(h.InitialStreamWindowBytes) * int64(min(maxStreams, 16))
	return h.InitialStreamWindowBytes >= 64<<10 && h.InitialStreamWindowBytes <= 1<<20 &&
		h.InitialConnectionWindowBytes >= 64<<10 && h.InitialConnectionWindowBytes <= 16<<20 &&
		int64(h.InitialConnectionWindowBytes) >= minimumConnection &&
		h.MaxHeaderListBytes > 0 && h.MaxHeaderListBytes <= 64<<10 &&
		h.HeaderTableBytes > 0 && h.HeaderTableBytes <= 16<<10 && h.Control.valid()
}

// serverOptions 业务作用：将已校验的有限窗口和 HPACK 容量安装到实际 HTTP/2 驱动。
// 参数说明: 无。
// 返回：同时设置每流和每连接窗口，关闭自适应增长，并安装对应头列表与动态表限制。
func (h HTTP2Limits) serverOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.StaticStreamWindowSize(h.InitialStreamWindowBytes),
		grpc.StaticConnWindowSize(h.InitialConnectionWindowBytes),
		grpc.MaxHeaderListSize(h.MaxHeaderListBytes),
		grpc.HeaderTableSize(h.HeaderTableBytes),
	}
}
