package nagrpc

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RPCLimits 为受理的调用设置总时长、流空闲和累计消息预算。
type RPCLimits struct {
	UnaryTimeout            time.Duration
	MaxStreamDuration       time.Duration
	StreamIdleTimeout       time.Duration
	StreamMessages          StreamMessageLimits
	MaxInflightMessageBytes uint64
}

type callStage uint8

const (
	callReserved callStage = iota
	callDispatched
	callExecuting
	callReleased
)

type callReservation struct {
	owner             *serverState
	connection        *acceptedConnection
	method            *methodAdmission
	cancel            context.CancelFunc
	stream            *streamMessageBudget
	stage             callStage
	receiveBytes      uint64
	sendBytes         uint64
	decodedBytes      int
	context           context.Context
	metrics           *rpcMethodCounters
	metricsActive     bool
	transportBody     *grpcRequestBody
	transportResponse *grpcResponseWriter
}

type callReservationKey struct{}

// defaultRPCLimits 业务作用：为不同形状的实际 gRPC 调用提供明确的服务端期限。
// 参数说明: 无。
// 返回：一元调用默认 30 秒，流式调用默认 1 小时且双向消息与字节预算分别计量。
func defaultRPCLimits() RPCLimits {
	return RPCLimits{
		UnaryTimeout:            30 * time.Second,
		MaxStreamDuration:       time.Hour,
		StreamIdleTimeout:       defaultStreamIdleTimeout,
		StreamMessages:          defaultStreamMessageLimits(),
		MaxInflightMessageBytes: defaultInflightMessageBytes,
	}
}

// valid 业务作用：保证一元与流式时长使用可表示的硬上限，阻止无限期占用生产额度。
// 参数说明：
// - maxReceive：需要在绑定前保证至少能解码一条的单消息上限。
// - unaryCeiling：已经校验的部署一元调用时长上界。
// 返回：执行期限、累计预算和至少一条消息的共享预留均有效时返回 true。
func (limits RPCLimits) valid(maxReceive int, unaryCeiling time.Duration) bool {
	return limits.UnaryTimeout > 0 && limits.UnaryTimeout <= unaryCeiling &&
		limits.MaxStreamDuration > 0 && limits.MaxStreamDuration <= 7*24*time.Hour &&
		limits.StreamIdleTimeout > 0 && limits.StreamIdleTimeout <= time.Hour && limits.StreamMessages.valid() &&
		limits.MaxInflightMessageBytes >= receiveEnvelope(maxReceive) && limits.MaxInflightMessageBytes <= maxInflightMessageBytes
}

// reserveCall 业务作用：在读入消息前申请连接、监听器和方法容量，并让原传输使用同一个执行期限。
// 参数说明：
// - ctx：已核对实际连接和认证身份的请求上下文。
// - connection：原传输交付的 TCP 连接所有者。
// - path：已登记方法的规范路径。
// - streaming：该生成方法是否接受或返回消息流。
// 返回：持有预约的上下文，保留较早的客户端期限。没有开始执行的预约随传输终止归还。
func (s *serverState) reserveCall(ctx context.Context, connection *acceptedConnection, path string, streaming bool) (context.Context, error) {
	if err := callContextError(ctx); err != nil {
		return ctx, err
	}
	var receiveBytes uint64
	if !streaming {
		receiveBytes = receiveEnvelope(s.config.MaxReceiveMessageBytes)
	}
	method, err := s.admitRPC(connection, path, receiveBytes)
	if err != nil {
		return ctx, err
	}
	budget, timeoutCause := s.config.RPC.UnaryTimeout, errServerUnaryDeadline
	if streaming {
		budget, timeoutCause = s.config.RPC.MaxStreamDuration, errServerStreamDeadline
	}
	timed, cancel := context.WithTimeoutCause(ctx, budget, timeoutCause)
	reservation := &callReservation{
		owner:        s,
		connection:   connection,
		method:       method,
		cancel:       cancel,
		receiveBytes: receiveBytes,
		decodedBytes: -1,
		metrics:      s.rpcCounters[path],
	}
	if streaming {
		var terminate context.CancelCauseFunc
		timed, terminate = context.WithCancelCause(timed)
		reservation.stream = &streamMessageBudget{
			limits:    s.config.RPC.StreamMessages,
			terminate: terminate,
			idle:      newStreamIdleWindow(timed, terminate, s.config.RPC.StreamIdleTimeout),
		}
		timed = streamDeadlineContext{Context: timed}
	}
	reservation.context = timed
	// 传输可能在分派解码前结束，回调只回收尚未交给 gRPC 实际处理的预约。
	context.AfterFunc(timed, reservation.abandon)
	return context.WithValue(timed, callReservationKey{}, reservation), nil
}

// startDecoding 业务作用：确认 gRPC 已接手解码责任，取消后也要等实际解码和传输结束。
// 参数说明: 无。
// 返回：首次分派时更新预约，已取消且提前归还的预约保持退役。
func (r *callReservation) startDecoding() {
	s := r.owner
	s.mu.Lock()
	if r.stage == callReserved {
		r.stage = callDispatched
	}
	s.mu.Unlock()
}

// claimCall 业务作用：将正在解码的原预约移交给即将实际执行的生成 Handler。
// 参数说明：
// - ctx：经过解码的单次调用或已建立的流上下文。
// 返回：原预约只交付一次，已经终止或被释放的调用不能进入业务。
func (s *serverState) claimCall(ctx context.Context) (*callReservation, error) {
	reservation, _ := ctx.Value(callReservationKey{}).(*callReservation)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := callContextError(ctx); err != nil {
		return nil, err
	}
	if reservation == nil || reservation.owner != s || reservation.stage != callDispatched {
		return nil, status.Error(codes.Unavailable, "server call was not admitted")
	}
	// 实际 Handler 接手后，客户端取消只能撤销继续 I/O，容量保留到业务真正退出。
	reservation.stage = callExecuting
	return reservation, nil
}

// abandon 业务作用：归还因断开、期限或解码退出而未被 Handler 取得的原预约。
// 参数说明: 无。
// 返回：只释放尚未转入执行的预约，已经执行的请求仍由真实 Handler 持有。
func (r *callReservation) abandon() {
	s := r.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.stage == callReserved {
		r.finishRPCMetricsLocked(r.result(errRPCTransportLost))
		r.stopTimers()
		r.releaseLocked()
	}
}

// finish 业务作用：实际解码、生成 Handler 及终态交付结束后归还预约并结束执行时钟。
// 参数说明：
// - failure：gRPC 确认的最终调用错误，成功时为 nil。
// 返回：保留首个结局并归还真实在途数及方法额度，尚存计时器可清理。
func (r *callReservation) finish(failure error) {
	s := r.owner
	s.mu.Lock()
	if r.stage != callReleased {
		r.finishRPCMetricsLocked(r.result(failure))
		r.releaseLocked()
	}
	s.mu.Unlock()
	r.stopTimers()
}

// stopTimers 业务作用：原预约终止时关闭绝对期限和流空闲时钟。
// 参数说明: 无。
// 返回：计时不再推进，已发生的首个退出原因仍保留。
func (r *callReservation) stopTimers() {
	if r.stream != nil {
		r.stream.idle.stop()
	}
	r.cancel()
}

// releaseLocked 业务作用：一次性确认原预约退出，归还所有计数及等待责任。
// 参数说明: 无。
// 返回：预约标记释放。调用者持有节点锁并已经确认唯一释放路径。
func (r *callReservation) releaseLocked() {
	r.stage = callReleased
	s := r.owner
	r.connection.activeRPCs--
	s.active--
	s.inflightBytes -= r.receiveBytes + r.sendBytes
	if r.method != nil {
		r.method.active--
	}
	s.calls.Done()
}

// callContextError 业务作用：把原调用的取消或最早期限投影为固定 gRPC 结局。
// 参数说明：
// - ctx：携带客户端期限与服务端上限的调用上下文。
// 返回：已失去继续执行资格时返回状态错误，否则保留业务执行资格。
func callContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if cause := context.Cause(ctx); cause != nil && cause != err {
			if original, ok := status.FromError(cause); ok {
				return original.Err()
			}
		}
		return status.FromContextError(err).Err()
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return status.Error(codes.DeadlineExceeded, "gRPC method duration exceeded")
	}
	return nil
}
