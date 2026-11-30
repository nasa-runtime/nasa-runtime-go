package nagrpc

import (
	"context"
	"net/http"
)

type grpcResponseWriter struct {
	http.ResponseWriter
	pending chan struct{}
	wrote   bool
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

// Write 业务作用：记录真实响应正文的写入，区分业务 DATA 和只包含头的刷新。
// 参数说明：
// - payload：gRPC 响应消息的协议字节。
// 返回：原响应出口实际接手的字节数和写入错误。
func (w *grpcResponseWriter) Write(payload []byte) (int, error) {
	w.wrote = w.wrote || len(payload) != 0
	return w.ResponseWriter.Write(payload)
}

// Flush 业务作用：在底层处理已交付的正文后才归还响应位置，头部刷新不能放行下一条消息。
// 参数说明: 无。
// 返回：同步等待原 HTTP/2 出口，刷出失败时由底层流结束负责取消调用。
func (w *grpcResponseWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
	if w.wrote {
		w.wrote = false
		w.release()
	}
}
