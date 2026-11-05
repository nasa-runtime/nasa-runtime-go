package hystrix

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

var streamSequence atomic.Uint64
var streamFaults [7]nalog.EventGate

// StreamHandler 业务作用：发布周期指标流，失败或取消后结束本连接的后续采样责任。
// 参数说明: 无。
// 返回：支持 FlushError、Flusher 或最多 64 层 Unwrap 的 SSE handler；不授予管理权限，不强制中断阻塞写入。
func StreamHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		logger := commandLogger.With("runtime", "stream", "stream_id", streamSequence.Add(1))
		completed := false
		defer func() {
			value := recover()
			if !completed {
				reason := "stream_exited"
				if value != nil {
					reason = "stream_panicked"
				}
				// 循环已展开并停止 ticker 后才观察异常；原始 panic 继续由 HTTP 宿主处理。
				observeStreamEnd(logger, reason)
			}
			if value != nil {
				panic(value)
			}
		}()
		reason := serveStream(w, r, logger)
		completed = true
		observeStreamEnd(logger, reason)
	}
}

// serveStream 业务作用：在同一 handler 内持有采样和写入责任，不在失败后继续轮询。
// 参数说明：
// - w：当前响应目标，写入及刷新由宿主提供阻塞上限。
// - r：提供连接取消和期限的请求。
// - logger：本次连接的固定身份日志入口。
// 返回：有限终止原因；返回前停止 ticker，已开始的 Write/Flush 必须真实返回。
func serveStream(w http.ResponseWriter, r *http.Request, logger *slog.Logger) string {
	ctx := r.Context()
	if err := ctx.Err(); err != nil {
		return streamContextReason(err)
	}
	flush := streamFlusher(w)
	if flush == nil {
		// 没有刷新能力不能宣称已建立 SSE；在提交成功响应前明确拒绝。
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return "flush_unsupported"
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	logger.Debug("metric stream opened", "operation", "stream_open")
	for {
		reason, err := writeStreamRound(ctx, w, flush)
		if err != nil {
			if canceled := ctx.Err(); canceled != nil {
				return streamContextReason(canceled)
			}
			return reason
		}
		observeStreamHealthy(logger)
		select {
		case <-ctx.Done():
			return streamContextReason(ctx.Err())
		case <-ticker.C:
		}
	}
}

// streamFlusher 业务作用：在发送成功状态前解析响应的真实刷新能力。
// 参数说明：
// - w：响应或允许透传的包装层。
// 返回：优先保留 FlushError 的错误；不支持或包装链超过 64 层时返回 nil。
func streamFlusher(w http.ResponseWriter) func() error {
	for range 64 {
		switch target := w.(type) {
		case interface{ FlushError() error }:
			return target.FlushError
		case http.Flusher:
			return func() error {
				target.Flush()
				return nil
			}
		case interface{ Unwrap() http.ResponseWriter }:
			w = target.Unwrap()
		default:
			return nil
		}
	}
	return nil
}

// writeStreamRound 业务作用：按完整 SSE 记录逐条输出快照，失败时不发送余下样本。
// 参数说明：
// - ctx：当前连接的取消及期限。
// - w：响应写入目标。
// - flush：与响应对应的真实刷新操作。
// 返回：完整写入并刷新为 nil；编码、短写、写入或刷新失败返回有限原因及错误，调用方终止连接采样。
func writeStreamRound(ctx context.Context, w http.ResponseWriter, flush func() error) (string, error) {
	if err := ctx.Err(); err != nil {
		return streamContextReason(err), err
	}
	for _, command := range snapshotRegistry() {
		// 每条记录之前复验连接权威；取消后不再主动开始下一次写入。
		if err := ctx.Err(); err != nil {
			return streamContextReason(err), err
		}
		body, err := command.snapshotJSON()
		if err != nil {
			return "encode_failed", err
		}
		written, err := fmt.Fprintf(w, "data: %s\n\n", body)
		if err == nil && written != len(body)+8 {
			err = io.ErrShortWrite
		}
		if err != nil {
			return "write_failed", err
		}
	}
	if err := ctx.Err(); err != nil {
		return streamContextReason(err), err
	}
	if err := flush(); err != nil {
		return "flush_failed", err
	}
	return "", nil
}

// streamContextReason 业务作用：区分预期连接取消与请求期限耗尽，避免普通断开成为执行错误。
// 参数说明：
// - err：请求 context 的终止错误。
// 返回：只返回有限原因，不展开底层错误。
func streamContextReason(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	return "canceled"
}

// observeStreamEnd 业务作用：在连接循环停止后记录有界故障事件，保持原始数据和异常私密。
// 参数说明：
// - logger：带本次 stream_id 的统一入口。
// - reason：有限终止原因。
// 返回：取消只输出 DEBUG；故障分类限频且不保留任意请求身份的历史表。
func observeStreamEnd(logger *slog.Logger, reason string) {
	index, level := 0, slog.LevelWarn
	switch reason {
	case "write_failed":
		index = 1
	case "flush_failed":
		index = 2
	case "encode_failed":
		index, level = 3, slog.LevelError
	case "stream_panicked":
		index, level = 4, slog.LevelError
	case "stream_exited":
		index, level = 5, slog.LevelError
	case "deadline_exceeded":
		index = 6
	case "canceled":
		logger.Debug("metric stream closed", "operation", "stream_complete", "reason", reason)
		return
	}
	if decision := streamFaults[index].Failure(); decision.Emit {
		logger.Log(context.Background(), level, "metric stream ended", "operation", "stream_complete", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeStreamHealthy 业务作用：在完整写入与刷新后记录后续健康观察，不重试已经失败的连接。
// 参数说明：
// - logger：本次成功输出连接的统一入口。
// 返回：只对已有故障窗口输出 INFO 和抑制数；正常每秒采样不输出常规 INFO。
func observeStreamHealthy(logger *slog.Logger) {
	for index, reason := range []string{"flush_unsupported", "write_failed", "flush_failed", "encode_failed", "stream_panicked", "stream_exited", "deadline_exceeded"} {
		if decision := streamFaults[index].Recovery(); decision.Emit {
			logger.Info("metric stream observed healthy output", "operation", "stream_recovery", "reason", reason, "result", "healthy_stream", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
