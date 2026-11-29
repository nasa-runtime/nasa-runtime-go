package naweb

import (
	"context"
	"log/slog"
)

type modernCryptoEvent uint8

const (
	modernCryptoInvalidEvent modernCryptoEvent = iota
	modernCryptoCapacityEvent
	modernCryptoReplayEvent
	modernCryptoResponseEvent
	modernCryptoReadinessEvent
	modernCryptoEventCount
)

var modernCryptoOperations = [...]string{
	"crypto_request_rejected",
	"crypto_capacity",
	"crypto_replay_store",
	"crypto_response",
	"crypto_readiness",
}

// observe 业务作用：用固定事件域记录密码处理失败和真实恢复，不展开请求、密钥或后端错误。
// 参数说明：
// - ctx：本次操作的原上下文，仅用来保留宿主现有的日志关联。
// - event：有限的密码处理阶段事件。
// - healthy：该阶段由实际后端或本地结果确认已恢复。
// 返回：同步日志结束后返回；普通请求拒绝只在限频窗口发出，不用正常流量重置拒绝窗口。
func (state *modernCryptoRuntimeState) observe(ctx context.Context, event modernCryptoEvent, healthy bool) {
	gate := &state.events[event]
	operation := modernCryptoOperations[event]
	if healthy {
		if event == modernCryptoInvalidEvent {
			return
		}
		if decision := gate.Recovery(); decision.Emit {
			webLogger.InfoContext(ctx, "HTTP crypto operation recovered", "operation", operation, "outcome", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	decision := gate.Failure()
	if !decision.Emit {
		return
	}
	level := slog.LevelWarn
	if event >= modernCryptoReplayEvent {
		level = slog.LevelError
	}
	webLogger.Log(ctx, level, "HTTP crypto operation refused", "operation", operation, "outcome", "failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
}
