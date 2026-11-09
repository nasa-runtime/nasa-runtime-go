package naoutbox_core

import "nasa/nalog"

var (
	outboxLogger      = nalog.For("naoutbox-core")
	configurationGate nalog.EventGate
	entropyGate       nalog.EventGate
	directFaults      [7]nalog.EventGate
)

// observeConfiguration 业务作用：用固定来源观察配置拒绝和恢复，不保留任意事件身份。
// 参数说明：
// - valid：本次配置是否满足边界。
// 返回：拒绝有限ERROR，后续有效配置INFO恢复；不输出原配置材料。
func observeConfiguration(valid bool) {
	if valid {
		if event := configurationGate.Recovery(); event.Emit {
			outboxLogger.Info("outbox configuration accepted", "operation", "configuration_recovered", "suppressed", event.Suppressed)
		}
	} else if event := configurationGate.Failure(); event.Emit {
		outboxLogger.Error("outbox configuration declined", "operation", "configuration_reject", "suppressed", event.Suppressed)
	}
}

// observeEntropy 业务作用：观察稳定事件身份的随机来源可用性，不输出生成字节或原错误。
// 参数说明：
// - valid：本次是否取得完整随机身份。
// 返回：失败有限ERROR，恢复INFO；不将不完整身份交付业务。
func observeEntropy(valid bool) {
	if valid {
		if event := entropyGate.Recovery(); event.Emit {
			outboxLogger.Info("outbox identity source recovered", "operation", "entropy_recovered", "suppressed", event.Suppressed)
		}
	} else if event := entropyGate.Failure(); event.Emit {
		outboxLogger.Error("outbox identity source unavailable", "operation", "entropy_reject", "suppressed", event.Suppressed)
	}
}

// observe 业务作用：在控制锁外按有限失败类别输出诊断，并保留真实操作至观察结束。
// 参数说明：
// - err：已脱敏的当前操作裁决。
// - operation：内部固定接纳或投递阶段。
// 返回：容量和忙WARN、取消INFO、其它失败ERROR；成功DEBUG并恢复此前失败观察，不输出业务或原错误。
func (s *memoryState) observe(err error, operation string) {
	observeOperation(&s.faults, err, operation)
}

// observeOperation 业务作用：共用固定七类门禁，不按租户、事件或下游错误扩大日志状态。
// 参数说明：
// - gates：固定所有者的有限观察状态。
// - err：原操作裁决，仅检查封闭类型和固定原因。
// - operation：内部固定阶段。
// 返回：输出安全元数据；日志I/O异常继续交由真实调用者承担。
func observeOperation(gates *[7]nalog.EventGate, err error, operation string) {
	if err == nil {
		for i := range gates {
			if event := gates[i].Recovery(); event.Emit {
				outboxLogger.Info("outbox operation recovered", "operation", "recovered", "stage", operation, "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("outbox operation completed", "operation", operation)
		return
	}
	category := 0
	switch err {
	case ErrCapacity:
		category = 1
	case ErrBusy:
		category = 2
	case ErrInterrupted:
		category = 5
	default:
		if failure, ok := err.(*OutboxPublishError); ok && failure != nil {
			category = 3
			if failure.class == Terminal {
				category = 4
			} else if failure.canceled {
				category = 6
			}
		}
	}
	if event := gates[category].Failure(); event.Emit {
		switch category {
		case 1, 2:
			outboxLogger.Warn("outbox operation declined", "operation", "reject", "stage", operation, "category", category, "suppressed", event.Suppressed)
		case 6:
			outboxLogger.Info("outbox operation canceled", "operation", "reject", "stage", operation, "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("outbox operation unconfirmed", "operation", "reject", "stage", operation, "category", category, "suppressed", event.Suppressed)
		}
	}
}
