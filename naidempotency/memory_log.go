package naidempotency

import "nasa/nalog"

var (
	idempotencyLogger  = nalog.For("naidempotency")
	configurationFault nalog.EventGate
	entropyFault       nalog.EventGate
)

// observeEntropy 业务作用：以固定分类报告令牌熵源故障，禁止输出随机材料或原始错误。
// 参数说明：
// - healthy：是否已经取得完整随机令牌。
// 返回：失败有限ERROR，恢复一次INFO，不把不完整令牌交给调用方。
func observeEntropy(healthy bool) {
	if healthy {
		if decision := entropyFault.Recovery(); decision.Emit {
			idempotencyLogger.Info("idempotency lease generation recovered", "operation", "entropy_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	} else if decision := entropyFault.Failure(); decision.Emit {
		idempotencyLogger.Error("idempotency lease generation declined", "operation", "entropy_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeInvalidConfiguration 业务作用：以固定门禁报告无效构造，不记录配置原文。
// 参数说明: 无。
// 返回：首个或周期失败ERROR，其余累计抑制；不建立按请求key增长的日志状态。
func observeInvalidConfiguration() {
	if decision := configurationFault.Failure(); decision.Emit {
		idempotencyLogger.Error("idempotency configuration rejected", "operation", "configuration_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeValidConfiguration 业务作用：有效构造恢复固定配置观察，不授予任何请求执行权。
// 参数说明: 无。
// 返回：已有失败时输出一次恢复INFO。
func observeValidConfiguration() {
	if decision := configurationFault.Recovery(); decision.Emit {
		idempotencyLogger.Info("idempotency configuration accepted", "operation", "configuration_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observe 业务作用：在控制锁外观察固定参数、响应和容量分类，避免输出任意错误正文。
// 参数说明：
// - err：本次固定存储错误或原context结束原因。
// 返回：失败有限输出，成功只恢复存储错误分类；context错误不被格式化。
func (s *memoryState) observe(err error) {
	index := -1
	switch err {
	case ErrInvalid:
		index = 0
	case ErrInvalidResponse:
		index = 1
	case ErrCapacity:
		index = 2
	case nil:
		for i := range 3 {
			if decision := s.faults[i].Recovery(); decision.Emit {
				idempotencyLogger.Info("idempotency operation accepted", "operation", "store_recovered", "category", i, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		return
	default:
		return
	}
	if decision := s.faults[index].Failure(); decision.Emit {
		if index == 2 {
			idempotencyLogger.Warn("idempotency capacity declined", "operation", "store_reject", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		} else {
			idempotencyLogger.Error("idempotency input declined", "operation", "store_reject", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// observeOutcome 业务作用：区分正常裁决与调用冲突，所有观察都在记录发布和解锁之后。
// 参数说明：
// - gate：固定冲突观察门禁。
// - kind：固定裁决，不包含身份、指纹或重放内容。
// 返回：常规首次和重放DEBUG，在途及指纹冲突共享有限WARN门禁。
func observeOutcome(gate *nalog.EventGate, kind OutcomeKind) {
	if kind == OutcomeInvalid {
		return
	}
	if kind == ConcurrentInFlight || kind == FingerprintConflict {
		if decision := gate.Failure(); decision.Emit {
			idempotencyLogger.Warn("idempotency request conflicts", "operation", "request_conflict", "outcome", kind, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Recovery(); decision.Emit {
		idempotencyLogger.Info("idempotency request accepted", "operation", "request_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	idempotencyLogger.Debug("idempotency request resolved", "operation", "begin", "outcome", kind)
}

// observeOwnership 业务作用：报告迟到令牌被拒绝，不让日志影响已经线性化的完成或删除。
// 参数说明：
// - gate：固定所有权观察门禁。
// - owned：是否确认持有原在途记录。
// - operation：内部固定complete或abort。
// 返回：不匹配有限WARN，重新匹配恢复INFO，正常状态转换DEBUG。
func observeOwnership(gate *nalog.EventGate, owned bool, operation string) {
	if !owned {
		if decision := gate.Failure(); decision.Emit {
			idempotencyLogger.Warn("idempotency ownership declined", "operation", "ownership_reject", "action", operation, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Recovery(); decision.Emit {
		idempotencyLogger.Info("idempotency ownership confirmed", "operation", "ownership_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	idempotencyLogger.Debug("idempotency state changed", "operation", operation)
}
