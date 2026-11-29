package naweb

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

type cryptoEvent uint8

const (
	cryptoInvalidEvent cryptoEvent = iota
	cryptoCapacityEvent
	cryptoReplayEvent
	cryptoResponseEvent
	cryptoReadinessEvent
	cryptoKeyEvent
	cryptoEventCount
)

var cryptoOperations = [...]string{
	"crypto_request_rejected",
	"crypto_capacity",
	"crypto_replay_store",
	"crypto_response",
	"crypto_readiness",
	"crypto_key",
}

type cryptoEventLog struct {
	gates [cryptoEventCount]nalog.EventGate
}

// observe 业务作用：为现代协议按原运行时记录密码处理失败和真实恢复。
// 参数说明：
// - ctx：本次操作的原上下文，仅用来保留宿主现有的日志关联。
// - event：有限的密码处理阶段事件。
// - healthy：该阶段由实际后端或本地结果确认已恢复。
// 返回：同步日志结束后返回；普通请求拒绝只在限频窗口发出，不用正常流量重置拒绝窗口。
func (state *modernCryptoRuntimeState) observe(ctx context.Context, event cryptoEvent, healthy bool) {
	state.events.observe(ctx, modernCryptoProtocol, event, healthy)
}

// observe 为历史协议记录与本运行时事实对应的诊断。
//
// 业务作用：使容量、密钥和响应的故障及恢复只归属实际处理的历史协议。
// 参数说明:
//   - ctx：当前调用的原日志上下文。
//   - event：当前已确认的固定密码阶段。
//   - healthy：已由实际处理结果确认恢复时为真。
//
// 返回：完成当前有限日志裁决及同步写入，调用方继续复验原处理期限。
func (state *legacyCryptoRuntimeState) observe(ctx context.Context, event cryptoEvent, healthy bool) {
	state.events.observe(ctx, legacyCryptoProtocol, event, healthy)
}

// observe 按运行时和固定阶段限制密码诊断频率。
//
// 业务作用：只记录操作与真实恢复，对正文、请求路径、密钥和后端详情保持隔离。
// 参数说明:
//   - ctx：本次操作保留的宿主日志上下文。
//   - protocol：已冻结的协议标识。
//   - event：固定密码阶段。
//   - healthy：取得当前阶段恢复证据时为真。
//
// 返回：同步发出获准的诊断；客户端输入拒绝的窗口仅随时间推进。
func (events *cryptoEventLog) observe(ctx context.Context, protocol string, event cryptoEvent, healthy bool) {
	gate := &events.gates[event]
	operation := cryptoOperations[event]
	if healthy {
		if event == cryptoInvalidEvent {
			return
		}
		if decision := gate.Recovery(); decision.Emit {
			webLogger.InfoContext(ctx, "HTTP crypto operation recovered", "operation", operation, "protocol", protocol, "outcome", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	decision := gate.Failure()
	if !decision.Emit {
		return
	}
	level := slog.LevelWarn
	if event >= cryptoReplayEvent {
		level = slog.LevelError
	}
	webLogger.Log(ctx, level, "HTTP crypto operation refused", "operation", operation, "protocol", protocol, "outcome", "failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
}
