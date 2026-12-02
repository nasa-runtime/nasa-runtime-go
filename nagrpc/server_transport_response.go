package nagrpc

import (
	"context"
	"encoding/binary"
	"io"
	"net/http"
)

type grpcResponseWriter struct {
	http.ResponseWriter
	pending        chan struct{}
	accepted       chan error
	reservation    *callReservation
	limits         StreamMessageLimits
	sent           directionBudget
	remaining      uint32
	messageStarted bool
	rejected       bool
}

// acquire 业务作用：同一 RPC 最多交给当前 HTTP/2 流一条未刷出的响应，阻塞时保留实际空闲期限。
// 参数说明：
// - ctx：已经具有监听与对端期限的当前调用上下文。
// 返回：取得发送资格后为 nil，当前调用逾期或取消时返回对应 gRPC 状态。
func (w *grpcResponseWriter) acquire(ctx context.Context) error {
	select {
	case w.pending <- struct{}{}:
		if err := callContextError(ctx); err != nil {
			w.release()
			return err
		}
		return nil
	case <-ctx.Done():
		return callContextError(ctx)
	}
}

// release 业务作用：归还当前流已经刷出或尚未交给传输的响应位置。
// 参数说明: 无。
// 返回：归还本次响应持有的位置，等待中的调用可以继续。
func (w *grpcResponseWriter) release() {
	select {
	case <-w.pending:
	default:
	}
}

// Write 业务作用：先校验 grpc-go 实际编码的帧长度，再交付协议前缀和正文。
// 参数说明：
// - payload：gRPC 响应消息的协议字节。
// 返回：限额内返回原出口结果。超限时拒绝整条消息并保留同一调用的终态。
func (w *grpcResponseWriter) Write(payload []byte) (int, error) {
	if w.rejected {
		return 0, io.ErrClosedPipe
	}
	if len(payload) == 0 {
		return 0, nil
	}
	if w.remaining == 0 {
		// grpc-go 的 ServeHTTP 将五字节帧头和正文作为独立 Write 交付。
		if len(payload) != 5 {
			return 0, io.ErrShortWrite
		}
		w.messageStarted = true
		w.remaining = binary.BigEndian.Uint32(payload[1:])
		failure := w.sent.add(uint64(w.remaining), w.limits.MaxSentMessages, w.limits.MaxSentBytes, errStreamSentMessages, errStreamSentBytes)
		if failure != nil {
			w.rejected = true
			failure = w.reservation.rejectWireMessage(failure)
		}
		if w.accepted != nil {
			w.accepted <- failure
		}
		if failure != nil {
			return 0, failure
		}
	} else {
		if uint64(len(payload)) > uint64(w.remaining) {
			return 0, io.ErrShortWrite
		}
		w.remaining -= uint32(len(payload))
	}
	return w.ResponseWriter.Write(payload)
}

// Flush 业务作用：在底层处理已交付的正文后才归还响应位置，头部刷新不能放行下一条消息。
// 参数说明: 无。
// 返回：同步等待原 HTTP/2 出口，刷出失败时由底层流结束负责取消调用。
func (w *grpcResponseWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
	if w.messageStarted {
		w.messageStarted = false
		w.release()
	}
}
