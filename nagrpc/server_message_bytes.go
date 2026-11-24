package nagrpc

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultInflightMessageBytes uint64 = 128 << 20
	maxInflightMessageBytes     uint64 = 1 << 30
)

// receiveEnvelope 业务作用：为同时存在的编码数据与解压输出预留可验证的单消息边界。
// 参数说明：
// - maxReceive：本节点的单条接收消息硬上限。
// 返回：用于预解码准入的最大接收字节预留。
func receiveEnvelope(maxReceive int) uint64 {
	return 2 * uint64(maxReceive)
}

// reserveReceiveBytes 业务作用：在真正调用流 Recv 前获得可覆盖编码与解压的接收额度。
// 参数说明: 无。
// 返回：额度可用时建立新消息预留；额度不足或原预约已退役时立即拒绝。
func (r *callReservation) reserveReceiveBytes() error {
	// 开始下一条消息前替换上一条接收权重。已有占用会参与新额度检查以防自我争用。
	if err := r.replaceReceiveBytes(receiveEnvelope(r.owner.config.MaxReceiveMessageBytes)); err != nil {
		return err
	}
	r.decodedBytes = -1
	return nil
}

// acceptDecodedBytes 业务作用：底层解码返回后，用 grpc-go 实测的解压长度收缩原保守预留。
// 参数说明: 无。
// 返回：实际应用字节继续计入当前调用；缺少原消息证据时拒绝业务交付。
func (r *callReservation) acceptDecodedBytes() error {
	if r.decodedBytes < 0 {
		return status.Error(codes.Internal, "gRPC receive size is unavailable")
	}
	return r.replaceReceiveBytes(uint64(r.decodedBytes))
}

// replaceReceiveBytes 业务作用：在当前节点锁内替换同一 RPC 的接收权重，防止不同连接超配。
// 参数说明：
// - bytes：此调用当前拥有的保守预留或已解压实际权重。
// 返回：完整替换成功时返回 nil，额度不足时保留原权重及调用所有权。
func (r *callReservation) replaceReceiveBytes(bytes uint64) error {
	s := r.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	// 已退役的调用不能重新取得额度，当前原权重先从比较基数扣除但不提前发布。
	if r.stage == callReleased {
		return status.Error(codes.Canceled, "gRPC call ended")
	}
	used := s.inflightBytes - r.receiveBytes
	if bytes > s.config.RPC.MaxInflightMessageBytes-used {
		return status.Error(codes.ResourceExhausted, "gRPC message budget exhausted")
	}
	s.inflightBytes = used + bytes
	r.receiveBytes = bytes
	return nil
}
