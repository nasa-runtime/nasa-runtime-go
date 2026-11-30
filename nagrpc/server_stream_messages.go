package nagrpc

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StreamMessageLimits 控制一次流式 RPC 两个方向累计接收和发送的应用消息与字节。
type StreamMessageLimits struct {
	MaxReceivedMessages uint64
	MaxSentMessages     uint64
	MaxReceivedBytes    uint64
	MaxSentBytes        uint64
}

type streamMessageBudget struct {
	limits    StreamMessageLimits
	terminate context.CancelCauseFunc
	idle      *streamIdleWindow
	received  directionBudget
	sent      directionBudget
}

type directionBudget struct {
	messages uint64
	bytes    uint64
}

type messageLimitedStream struct {
	grpc.ServerStream
	reservation   *callReservation
	pauseAfterEOF bool
	singleRequest bool
}

// defaultStreamMessageLimits 业务作用：为长时间流式调用提供有界的双向累计用量。
// 参数说明: 无。
// 返回：接收与发送方向分别最多 100 万条消息与 16 GiB 应用数据。
func defaultStreamMessageLimits() StreamMessageLimits {
	return StreamMessageLimits{
		MaxReceivedMessages: 1_000_000,
		MaxSentMessages:     1_000_000,
		MaxReceivedBytes:    16 << 30,
		MaxSentBytes:        16 << 30,
	}
}

// valid 业务作用：限制流内的计数宽度和可持续应用用量。
// 参数说明: 无。
// 返回：双向上限均为正，且消息数不超过 1 亿、字节不超过 1 TiB 时返回 true。
func (limits StreamMessageLimits) valid() bool {
	return limits.MaxReceivedMessages > 0 && limits.MaxReceivedMessages <= 100_000_000 &&
		limits.MaxSentMessages > 0 && limits.MaxSentMessages <= 100_000_000 &&
		limits.MaxReceivedBytes > 0 && limits.MaxReceivedBytes <= 1<<40 &&
		limits.MaxSentBytes > 0 && limits.MaxSentBytes <= 1<<40
}

// RecvMsg 业务作用：依据真实解压消息长度核对本流接收额度，再向生成业务入口交付。
// 参数说明：
// - message：由生成代码提供的本次解码目标。
// 返回：EOF 和传输错误保留原语义，累计超限时终止原流并返回 ResourceExhausted。
func (s *messageLimitedStream) RecvMsg(message any) (err error) {
	if err := callContextError(s.Context()); err != nil {
		return err
	}
	reservation := s.reservation
	budget := reservation.stream
	if err := budget.idle.begin(true); err != nil {
		return err
	}
	defer func() {
		err = s.endIO(true, err)
	}()
	if err := reservation.reserveReceiveBytes(); err != nil {
		return budget.reject(err)
	}
	// 只有当前接收获得共享字节预约后，传输才允许读取并解码这条消息。
	select {
	case reservation.transportBody.permit <- s.singleRequest:
	case <-s.Context().Done():
		return callContextError(s.Context())
	}
	if err := s.ServerStream.RecvMsg(message); err != nil {
		_ = reservation.replaceReceiveBytes(0)
		return err
	}
	if err := reservation.acceptDecodedBytes(); err != nil {
		return budget.reject(err)
	}
	limit := budget.limits
	amount := uint64(reservation.decodedBytes)
	// 解码成功才有应用字节证据，超出范围的消息不能由生成的 Recv 交付给 Handler。
	if err := budget.received.check(amount, limit.MaxReceivedMessages, limit.MaxReceivedBytes, "receive"); err != nil {
		return budget.reject(err)
	}
	budget.received.messages++
	budget.received.bytes += amount
	return callContextError(s.Context())
}

// SendMsg 业务作用：在写出 protobuf 消息之前复验发送方向的累计应用额度。
// 参数说明：
// - message：业务准备投递到原流的 protobuf 消息。
// 返回：成功写出后计入实际方向额度。超限时先终止原流，再返回 ResourceExhausted。
func (s *messageLimitedStream) SendMsg(message any) (err error) {
	if err := callContextError(s.Context()); err != nil {
		return err
	}
	reservation := s.reservation
	budget := reservation.stream
	if err := budget.idle.begin(false); err != nil {
		return err
	}
	defer func() {
		err = s.endIO(false, err)
	}()
	amount, err := protobufPayloadSize(message)
	if err != nil {
		return budget.reject(err)
	}
	limit := budget.limits
	// 在交给传输之前拒绝超限，避免已经发给对端的消息无法撤回。
	if err := budget.sent.check(amount, limit.MaxSentMessages, limit.MaxSentBytes, "send"); err != nil {
		return budget.reject(err)
	}
	charge, err := reservation.beginSendBytes(amount)
	if err != nil {
		return budget.reject(err)
	}
	// 保留等待中响应的消息预约，但在上一条正文刷出前不能把新响应交给实际传输。
	if err := reservation.transportResponse.acquire(s.Context()); err != nil {
		reservation.completeSendBytes(charge, false)
		return err
	}
	err = s.ServerStream.SendMsg(message)
	reservation.completeSendBytes(charge, err == nil)
	if err != nil {
		reservation.transportResponse.release()
		return err
	}
	budget.sent.messages++
	budget.sent.bytes += amount
	return nil
}

// endIO 业务作用：结束原方向的等待，将有效消息或客户端流读取 EOF 投影到空闲时钟。
// 参数说明：
// - receive：刚结束的 I/O 是否是接收。
// - err：原传输及消息预算合并后的 I/O 结果。
// 返回：先发生的期限或取消保持有效，其余情况下保留原 I/O 结果。
func (s *messageLimitedStream) endIO(receive bool, err error) error {
	aggregating := receive && s.pauseAfterEOF && errors.Is(err, io.EOF)
	if idleErr := s.reservation.stream.idle.end(receive, err == nil, aggregating); idleErr != nil {
		return idleErr
	}
	return err
}

// check 业务作用：判断下一条完整消息是否还在独立方向的累计边界内。
// 参数说明：
// - amount：该条消息的应用字节数。
// - maxMessages：当前方向允许的累计完整消息上限。
// - maxBytes：当前方向允许的累计字节上限。
// - direction：固定的接收或发送状态分类。
// 返回：边界内可继续，数量或字节超出时交付固定状态。
func (b *directionBudget) check(amount, maxMessages, maxBytes uint64, direction string) error {
	if b.messages == maxMessages {
		return status.Error(codes.ResourceExhausted, "gRPC stream "+direction+" message limit exceeded")
	}
	if amount > maxBytes-b.bytes {
		return status.Error(codes.ResourceExhausted, "gRPC stream "+direction+" payload budget exceeded")
	}
	return nil
}

// reject 业务作用：记录原流的终止原因并取消阻塞的另一方向，防止 Handler 将超限改成成功。
// 参数说明：
// - err：本次确定的流协议或额度错误。
// 返回：固定错误，原上下文保留最先发生的取消原因。
func (b *streamMessageBudget) reject(err error) error {
	b.terminate(err)
	return err
}
