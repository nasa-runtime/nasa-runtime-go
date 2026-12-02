package nagrpc

import (
	"context"
	"errors"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RPCMethod 描述启动时已冻结的 gRPC 方法身份。
type RPCMethod struct {
	Service string
	Method  string
	RPCType string
}

// RPCMethodSnapshot 是同一监听器对一个已登记方法的独立会计视图。
type RPCMethodSnapshot struct {
	RPCMethod
	Active    uint64
	Started   uint64
	Rejected  map[string]uint64
	Completed map[string]uint64
}

type rpcRejection uint8

const (
	rpcConnectionConcurrency rpcRejection = iota
	rpcProcessConcurrency
	rpcMethodConcurrency
	rpcMethodRate
	rpcPeerIdentity
)

var rpcRejectionNames = [...]string{
	rpcConnectionConcurrency: "connection_concurrency",
	rpcProcessConcurrency:    "process_concurrency",
	rpcMethodConcurrency:     "method_concurrency",
	rpcMethodRate:            "method_rate",
	rpcPeerIdentity:          "peer_identity",
}

type rpcOutcome uint8

const (
	rpcCanceled rpcOutcome = 17 + iota
	rpcClientDeadline
	rpcServerTimeout
	rpcServerStreamDuration
	rpcServerStreamIdle
	rpcStreamReceivedMessages
	rpcStreamSentMessages
	rpcStreamReceivedBytes
	rpcStreamSentBytes
	rpcTransportLost
)

var rpcOutcomeNames = [...]string{
	codes.OK:                  "ok",
	codes.Canceled:            "code_cancelled",
	codes.Unknown:             "code_unknown",
	codes.InvalidArgument:     "code_invalid_argument",
	codes.DeadlineExceeded:    "code_deadline_exceeded",
	codes.NotFound:            "code_not_found",
	codes.AlreadyExists:       "code_already_exists",
	codes.PermissionDenied:    "code_permission_denied",
	codes.ResourceExhausted:   "code_resource_exhausted",
	codes.FailedPrecondition:  "code_failed_precondition",
	codes.Aborted:             "code_aborted",
	codes.OutOfRange:          "code_out_of_range",
	codes.Unimplemented:       "code_unimplemented",
	codes.Internal:            "code_internal",
	codes.Unavailable:         "code_unavailable",
	codes.DataLoss:            "code_data_loss",
	codes.Unauthenticated:     "code_unauthenticated",
	rpcCanceled:               "cancelled",
	rpcClientDeadline:         "client_deadline_exceeded",
	rpcServerTimeout:          "server_timeout",
	rpcServerStreamDuration:   "server_stream_duration",
	rpcServerStreamIdle:       "server_stream_idle",
	rpcStreamReceivedMessages: "stream_received_messages",
	rpcStreamSentMessages:     "stream_sent_messages",
	rpcStreamReceivedBytes:    "stream_received_bytes",
	rpcStreamSentBytes:        "stream_sent_bytes",
	rpcTransportLost:          "transport_lost",
}

var (
	errServerUnaryDeadline    = status.Error(codes.DeadlineExceeded, "gRPC unary timeout exceeded")
	errServerStreamDeadline   = status.Error(codes.DeadlineExceeded, "gRPC stream duration exceeded")
	errStreamIdle             = status.Error(codes.DeadlineExceeded, "gRPC stream idle timeout exceeded")
	errStreamReceivedMessages = status.Error(codes.ResourceExhausted, "gRPC stream receive message limit exceeded")
	errStreamSentMessages     = status.Error(codes.ResourceExhausted, "gRPC stream send message limit exceeded")
	errStreamReceivedBytes    = status.Error(codes.ResourceExhausted, "gRPC stream receive payload budget exceeded")
	errStreamSentBytes        = status.Error(codes.ResourceExhausted, "gRPC stream send payload budget exceeded")
	errRPCTransportLost       = errors.New("nagrpc: original HTTP/2 transport disconnected")
)

type rpcMethodCounters struct {
	active    uint64
	started   uint64
	rejected  [len(rpcRejectionNames)]uint64
	completed [len(rpcOutcomeNames)]uint64
}

// RPCMetricLabelDomains 业务作用：向应用指标中心交付固定拒绝和完成结局的完整值域。
// 参数说明: 无。
// 返回：两份独立切片，运行时请求和原始错误不能增加标签值。
func RPCMetricLabelDomains() (rejections, outcomes []string) {
	return slices.Clone(rpcRejectionNames[:]), slices.Clone(rpcOutcomeNames[:])
}

// RPCMethods 业务作用：在绑定前读取生成目录、标准健康和可选反射的全部真实方法标签。
// 参数说明: 无。
// 返回：按规范方法路径排序的副本，未封口的计划返回 ErrServerPlan。
func (p *ServerPlan) RPCMethods() ([]RPCMethod, error) {
	if p == nil || p.state == nil {
		return nil, ErrServerPlan
	}
	return slices.Clone(p.state.rpcMethods), nil
}

// RPCSnapshot 业务作用：一次读取原监听器全部固定方法的在途、接纳、拒绝和唯一完成结局。
// 参数说明: 无。
// 返回：按规范路径排序的独立快照。没有流量的方法仍保留在途、已接纳和拒绝零值。
func (n *Server) RPCSnapshot() ([]RPCMethodSnapshot, error) {
	if n == nil || n.state == nil {
		return nil, ErrServerState
	}
	s := n.state
	s.mu.Lock()
	defer s.mu.Unlock()
	views := make([]RPCMethodSnapshot, 0, len(s.rpcMethods))
	for _, method := range s.rpcMethods {
		key := "/" + method.Service + "/" + method.Method
		counts := s.rpcCounters[key]
		view := RPCMethodSnapshot{
			RPCMethod: method,
			Active:    counts.active,
			Started:   counts.started,
			Rejected:  make(map[string]uint64, len(rpcRejectionNames)),
			Completed: make(map[string]uint64),
		}
		for index, label := range rpcRejectionNames {
			view.Rejected[label] = counts.rejected[index]
		}
		for index, label := range rpcOutcomeNames {
			if count := counts.completed[index]; count != 0 {
				view.Completed[label] = count
			}
		}
		views = append(views, view)
	}
	return views, nil
}

// publishRPCAdmission 业务作用：宿主最终交回有效预约后，登记原调用的唯一接纳会计。
// 参数说明: 无。
// 返回：实际预约仍有效时递增当前与累计值，已经退役或撤销的预约不产生接纳记录。
func (r *callReservation) publishRPCAdmission() {
	r.owner.mu.Lock()
	defer r.owner.mu.Unlock()
	// 宿主可能返回后才收到客户端取消。尚未真正移交的预约不能重新增加已退役责任。
	if r.stage != callReserved {
		return
	}
	r.metricsActive = true
	r.metrics.active++
	if r.metrics.started != ^uint64(0) {
		r.metrics.started++
	}
}

// finishRPCMetricsLocked 业务作用：在交还同一调用预约时只计一次实际完成结局。
// 参数说明：
// - outcome：原调用保留的固定结局。
// 返回：在途减一、累计结局加一。调用方持有监听锁。
func (r *callReservation) finishRPCMetricsLocked(outcome rpcOutcome) {
	if !r.metricsActive {
		return
	}
	r.metricsActive = false
	r.metrics.active--
	if r.metrics.completed[outcome] != ^uint64(0) {
		r.metrics.completed[outcome]++
	}
}

// reject 业务作用：按启动目录统计一次发生在解码前的容量或身份拒绝。
// 参数说明：
// - reason：当前实际触发的固定拒绝原因。
// 返回：对应累计值前进，调用方持有监听锁。
func (c *rpcMethodCounters) reject(reason rpcRejection) {
	if c.rejected[reason] != ^uint64(0) {
		c.rejected[reason]++
	}
}

// result 业务作用：保留先发生的框架期限、额度或物理连接结局，并规范化业务 gRPC 状态。
// 参数说明：
// - finished：实际 gRPC 处理结束时给出的结局。
// 返回：只使用封闭值域中的结局，任意业务错误描述不进入标签空间。
func (r *callReservation) result(finished error) rpcOutcome {
	if failure := r.messageFailure.Load(); failure != nil {
		finished = failure.err
	}
	code := status.Code(finished)
	if r.context != nil {
		switch context.Cause(r.context) {
		case errServerUnaryDeadline:
			return rpcServerTimeout
		case errServerStreamDeadline:
			return rpcServerStreamDuration
		case errStreamIdle:
			return rpcServerStreamIdle
		case errStreamReceivedMessages:
			return rpcStreamReceivedMessages
		case errStreamSentMessages:
			return rpcStreamSentMessages
		case errStreamReceivedBytes:
			return rpcStreamReceivedBytes
		case errStreamSentBytes:
			return rpcStreamSentBytes
		case errRPCTransportLost:
			return rpcTransportLost
		case context.DeadlineExceeded:
			return rpcClientDeadline
		case context.Canceled:
			// 正常结束也会关闭请求上下文，不能用此动作覆盖已经得出的其它业务状态码。
			if code == codes.Canceled || errors.Is(finished, context.Canceled) || finished == errRPCTransportLost {
				return rpcCanceled
			}
		}
	}
	switch finished {
	case errStreamReceivedMessages:
		return rpcStreamReceivedMessages
	case errStreamSentMessages:
		return rpcStreamSentMessages
	case errStreamReceivedBytes:
		return rpcStreamReceivedBytes
	case errStreamSentBytes:
		return rpcStreamSentBytes
	}
	if finished == errRPCTransportLost {
		return rpcTransportLost
	}
	if code > codes.Unauthenticated {
		code = codes.Unknown
	}
	return rpcOutcome(code)
}
