package nagrpc

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
)

// StreamMessageLimits 控制 RPC 两个方向累计接收和发送的消息数与 gRPC 帧负载字节。Unary 每方向最多一条。
type StreamMessageLimits struct {
	MaxReceivedMessages uint64
	MaxSentMessages     uint64
	MaxReceivedBytes    uint64
	MaxSentBytes        uint64
}

type streamMessageBudget struct {
	terminate context.CancelCauseFunc
	idle      *streamIdleWindow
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
// 返回：接收与发送方向分别最多 100 万条消息与 16 GiB 帧负载。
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

// RecvMsg 业务作用：开启一次经过帧限额校验的接收，并保留解码成功消息的实际权重。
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
	if err := reservation.nextReceiveMessage(); err != nil {
		return budget.reject(err)
	}
	// 只开放本次申请的消息，底层逐段确认共享容量后才交付数据。
	select {
	case reservation.transportBody.permit <- s.singleRequest:
	case <-s.Context().Done():
		return callContextError(s.Context())
	}
	if err := s.ServerStream.RecvMsg(message); err != nil {
		// 读取提前结束时原传输可能仍持有部分正文，由下一次接收或终态归还权重。
		if failure := reservation.messageFailure.Load(); failure != nil {
			return failure.err
		}
		return err
	}
	if err := reservation.acceptDecodedBytes(); err != nil {
		return budget.reject(err)
	}
	return callContextError(s.Context())
}

// SendMsg 业务作用：保留编码缓冲并等待实际帧前缀的额度裁决，避免返回成功后丢弃超限消息。
// 参数说明：
// - message：业务准备投递到原流的 protobuf 消息。
// 返回：传输确认帧已受理后成功。超限时终止原流并返回 ResourceExhausted。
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
	if err == nil {
		select {
		case err = <-reservation.transportResponse.accepted:
		case <-s.Context().Done():
			err = callContextError(s.Context())
		}
	}
	reservation.completeSendBytes(charge, err == nil)
	if err != nil {
		reservation.transportResponse.release()
	}
	return err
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

// add 业务作用：在交付消息前确认下一条帧的负载仍处于独立方向的累计边界内。
// 参数说明：
// - amount：该条消息在 gRPC 帧头声明的负载字节数。
// - maxMessages：当前方向允许的累计完整消息上限。
// - maxBytes：当前方向允许的累计字节上限。
// - messageLimit：该方向消息数量超限的固定结局。
// - byteLimit：该方向消息字节超限的固定结局。
// 返回：边界内累加当前用量，数量或字节超出时返回固定错误且不改变累计值。
func (b *directionBudget) add(amount, maxMessages, maxBytes uint64, messageLimit, byteLimit error) error {
	if b.messages == maxMessages {
		return messageLimit
	}
	if amount > maxBytes-b.bytes {
		return byteLimit
	}
	b.messages++
	b.bytes += amount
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
