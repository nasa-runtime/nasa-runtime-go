package job

import (
	"context"
	"log/slog"
)

// observeRegistry 业务作用：记录注册表真实回执与固定拒绝，未知写入不能被日志解释为不存在能力或已完成注销。
// 参数说明：
// - request：本次登记或注销种类，不展开声明材料。
// - reply：完整已知回执，未知时为零值。
// - err：固定业务结局，不输出底层错误正文。
// 返回：有界来源限频与回执恢复；INFO不表示Handler已执行或外部租约有效，取消不升级ERROR。
func (s *executorRegistryState) observeRegistry(request executorRegistryRequest, reply executorRegistryReply, err error) {
	if err == ErrExecutorAuthorityExpired {
		if reply.registration.Code == ExecutorRegisterOK {
			jobLogger.Info(
				"RedisJob executor registration receipt confirmed after local expiry",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_register",
				"admission_withdrawn", true,
			)
		}
		s.observeAuthorityExpiry()
		return
	}
	if err == ErrLayoutContext {
		return
	}
	if err == ErrExecutorCapabilityWithdrawn {
		if reply.registration.Code == ExecutorRegisterOK {
			jobLogger.Info(
				"RedisJob executor registration receipt confirmed after worker withdrawal",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", "executor_register",
			)
		}
		s.observeCapabilityWithdrawal()
		return
	}
	operation := "executor_register"
	if request.unregister {
		operation = "executor_unregister"
	}
	if err == ErrExecutorRegistryBusy || err == ErrSourceBusy || err == ErrExecutorHeartbeatPending {
		reason := "operation_active"
		if err == ErrSourceBusy {
			reason = "source_capacity"
		} else if err == ErrExecutorHeartbeatPending {
			reason = "heartbeat_unresolved"
		}
		if decision := s.busy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob executor registry capacity refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", operation,
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if err == ErrExecutorWithdrawn {
		if decision := s.withdrawal.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob executor registration admission refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", operation,
				"reason", "withdrawn",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	failed := -1
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrExecutorRegistryRejected {
			if request.unregister {
				switch reply.unregister {
				case ExecutorUnregisterStaleExecutor:
					index, reason = 4, "authority"
				case ExecutorUnregisterStorageMismatch:
					index, reason = 3, "storage"
				}
			} else {
				switch reply.registration.Code {
				case ExecutorRegisterWorkerConflict:
					index, reason = 1, "worker_binding"
				case ExecutorRegisterContractMismatch:
					index, reason = 2, "contract"
				case ExecutorRegisterStorageMismatch:
					index, reason = 3, "storage"
				case ExecutorRegisterStaleExecutor:
					index, reason = 4, "authority"
				case ExecutorRegisterClockMismatch:
					index, reason = 5, "clock_contract"
				case ExecutorRegisterRevisionMismatch:
					index, reason = 6, "revision"
				}
			}
		} else if err != ErrExecutorRegistryUnknown {
			index, reason, level = 7, "confirmation", slog.LevelWarn
		}
		failed = index
		if decision := s.failures[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob executor registry operation refused",
				"source_id", s.profile.layout.source.id,
				"layout_id", s.profile.layout.id,
				"operation", operation,
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		if err != ErrExecutorRegistryRejected {
			return
		}
	}
	for index := range s.failures {
		if index != failed {
			if decision := s.failures[index].Recovery(); decision.Emit {
				jobLogger.Info(
					"RedisJob executor registry receipt recovered",
					"source_id", s.profile.layout.source.id,
					"layout_id", s.profile.layout.id,
					"operation", operation,
					"suppressed", decision.Suppressed,
					"event_sequence", decision.Sequence,
				)
			}
		}
	}
	if err == nil {
		outcome := "OK"
		if request.unregister {
			outcome, _ = reply.unregister.WireName()
		}
		jobLogger.Info(
			"RedisJob executor registry receipt confirmed",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", operation,
			"outcome", outcome,
		)
	}
}

// observeRegistryCapacityRecovery 业务作用：在真实取得来源额度后记录容量恢复，日志结束前仍保留操作与资源责任。
// 参数说明: 无。
// 返回：固定gate的抑制数与恢复事件，不恢复已撤销的登记准入。
func (s *executorRegistryState) observeRegistryCapacityRecovery() {
	if decision := s.busy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob executor registry capacity recovered",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "executor_registry",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}
