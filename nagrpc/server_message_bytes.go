package nagrpc

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

const (
	defaultInflightMessageBytes uint64 = 128 << 20
	maxInflightMessageBytes     uint64 = 1 << 30
)

// receiveEnvelope 业务作用：为同时存在的编码数据与解压输出预留可验证的单消息边界。
// 参数说明：
// - maxReceive：本节点的单条接收消息硬上限。
// 返回：允许完全重叠的最大编码与解压字节，用于验证配置可以处理一条最大压缩消息。
func receiveEnvelope(maxReceive int) uint64 {
	return 2 * uint64(maxReceive)
}

// nextReceiveMessage 业务作用：开始接收下一条流消息前归还上一条已交付消息的解码权重。
// 参数说明: 无。
// 返回：当前预约仍有效时清空上一条额度和解码证据，退役后不继续读取。
func (r *callReservation) nextReceiveMessage() error {
	if err := r.replaceReceiveBytes(0); err != nil {
		return err
	}
	r.decodedBytes = -1
	return nil
}

// rejectWireMessage 业务作用：冻结第一个在传输边界观察到的消息额度失败，防止业务或传输把失败覆盖为成功。
// 参数说明：
// - err：实际传输确认的消息或共享额度失败。
// 返回：保留最先确认的错误，并取消原流的其它等待方向。
func (r *callReservation) rejectWireMessage(err error) error {
	if previous := r.messageFailure.Load(); previous != nil {
		return previous.err
	}
	next := &grpcMessageFailure{err: err}
	if r.messageFailure.CompareAndSwap(nil, next) {
		if r.stream != nil {
			r.stream.terminate(err)
		}
		return err
	}
	return r.messageFailure.Load().err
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

// protobufPayloadSize 业务作用：在进入 gRPC 编码器之前确定生成消息的应用字节上限。
// 参数说明：
// - message：本次发送的生成 protobuf 消息。
// 返回：成功时交付编码大小。不能按标准 protobuf 序列化规则会计时拒绝发送。
func protobufPayloadSize(message any) (uint64, error) {
	switch value := message.(type) {
	case proto.Message:
		return uint64(proto.Size(value)), nil
	case protoadapt.MessageV1:
		return uint64(proto.Size(protoadapt.MessageV2Of(value))), nil
	case nil:
		return 0, nil
	default:
		return 0, status.Error(codes.Internal, "gRPC requires a protobuf payload")
	}
}

// beginSendBytes 业务作用：在编码和压缩前复验单条上限，并在共享预算内保留新旧发送权重。
// 参数说明：
// - payloadBytes：待发送 protobuf 消息的未压缩编码大小。
// 返回：接受时返回本次新增权重，失败时原发送和接收权重保持有效。
func (r *callReservation) beginSendBytes(payloadBytes uint64) (uint64, error) {
	s := r.owner
	if payloadBytes > uint64(s.config.MaxSendMessageBytes) {
		return 0, status.Error(codes.ResourceExhausted, "gRPC send message exceeds server limit")
	}
	charge := 2 * payloadBytes
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.stage == callReleased {
		return 0, status.Error(codes.Canceled, "gRPC call ended")
	}
	// 新消息进入编码前先承担可能同时存在的编码与压缩权重，不能占用别的调用已经持有的额度。
	if charge > s.config.RPC.MaxInflightMessageBytes-s.inflightBytes {
		return 0, status.Error(codes.ResourceExhausted, "gRPC message budget exhausted")
	}
	s.inflightBytes += charge
	r.sendBytes += charge
	return charge, nil
}

// completeSendBytes 业务作用：根据底层实际接手结果推进流发送权重，保留当前投递责任。
// 参数说明：
// - charge：本次 SendMsg 在编码前取得的新增权重。
// - accepted：gRPC 是否成功接手本次写入。
// 返回：成功后保留最新权重，失败后归还本次权重并继续保留前一条直到原流终止。
func (r *callReservation) completeSendBytes(charge uint64, accepted bool) {
	s := r.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.stage == callReleased {
		return
	}
	remove := charge
	if accepted {
		// 只有底层收下下一条消息，上一条的预算才移交给原 gRPC 发送队列的流控。
		remove = r.sendBytes - charge
	}
	r.sendBytes -= remove
	s.inflightBytes -= remove
}
