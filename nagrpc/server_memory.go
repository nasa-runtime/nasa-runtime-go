package nagrpc

import "errors"

const (
	MaxManagedMemoryBudgetBytes uint64 = 2 << 30
	defaultManagedMemoryBudget  uint64 = 768 << 20
	connectionFixedBytes        uint64 = 16 << 10
	connectionResetBytes        uint64 = 8 << 10
	transportResetStateBytes    uint64 = 128
	transportStreamStateBytes   uint64 = 1 << 10
	rpcFixedBytes               uint64 = 8 << 10
)

var ErrServerMemoryBudget = errors.New("nagrpc: configured server exceeds managed memory budget")

// managedMemoryBytes 业务作用：按已校验的连接、流、RPC 和消息容量估算监听器会计上界。
// 参数说明：
// - config：各项容量均已单独通过硬上限检查的部署配置。
// 返回：独立的 uint64 配置权重，包括连接协议状态、固定缓冲和共享消息额度。
func managedMemoryBytes(config ServerConfig) uint64 {
	// HTTP/2 流可先分配传输状态，再接受业务准入，按公布数量独立计费。
	streams := uint64(config.HTTP2.MaxConcurrentStreams)
	h2 := config.HTTP2
	resetRecords := max(h2.MaxPendingAcceptResetStreams, defaultHTTP2ResetLimit) +
		max(h2.MaxLocalErrorResetStreams, defaultHTTP2ResetLimit) - 2*defaultHTTP2ResetLimit
	// HTTP/2 创建连接时已向对端开放 65535 字节，较低目标只在这部分额度实际消耗后生效。
	perConnection := connectionFixedBytes + connectionResetBytes + uint64(h2.MaxSendBufferSize) +
		uint64(resetRecords)*transportResetStateBytes + uint64(max(h2.InitialConnectionWindowBytes, 65_535)) + uint64(h2.HeaderTableBytes) +
		streams*transportStreamStateBytes
	perRPC := rpcFixedBytes + uint64(config.HTTP2.InitialStreamWindowBytes) + uint64(config.HTTP2.MaxHeaderListBytes)
	return uint64(config.Connections.MaxOpen)*perConnection +
		uint64(config.MaxConcurrentRPCs)*perRPC + config.RPC.MaxInflightMessageBytes
}

// ManagedMemoryBytes 业务作用：读取本监听计划冻结的连接与消息会计权重。
// 参数说明: 无。
// 返回：有效计划返回绑定前校验的配置字节数，空计划返回 ErrServerPlan。
func (p *ServerPlan) ManagedMemoryBytes() (uint64, error) {
	if p == nil || p.state == nil {
		return 0, ErrServerPlan
	}
	return p.state.memoryBytes, nil
}
