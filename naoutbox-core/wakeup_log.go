package naoutbox_core

import (
	"context"

	"nasa/nalog"
)

var (
	wakeupConfigurationFaults [2]nalog.EventGate
	invalidWakeupGate         nalog.EventGate
)

// observeWakeupConfiguration 业务作用：以固定来源记录提示配置拒绝、原准备取消及后续恢复，不保存任意来源名。
// 参数说明：
// - cause：准备阶段固定错误或原context结果。
// 返回：非法ERROR、取消WARN、恢复INFO；不输出原配置或错误正文。
func observeWakeupConfiguration(cause error) {
	if cause == nil {
		recoverInvalidWakeup()
		for i := range wakeupConfigurationFaults {
			if event := wakeupConfigurationFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("commit wakeup configuration recovered", "operation", "commit_wakeup_configuration_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category := 0
	if cause != ErrWakeupInvalid {
		category = 1
	}
	if event := wakeupConfigurationFaults[category].Failure(); event.Emit {
		if category == 0 {
			outboxLogger.Error("commit wakeup configuration declined", "operation", "commit_wakeup_configuration_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Warn("commit wakeup preparation canceled", "operation", "commit_wakeup_configuration_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}

// observeInvalidWakeup 业务作用：观察没有有效所有者或context的入口拒绝，不创建调用方身份状态。
// 参数说明: 无。
// 返回：固定来源有限ERROR，不持有控制锁。
func observeInvalidWakeup() {
	if event := invalidWakeupGate.Failure(); event.Emit {
		outboxLogger.Error("commit wakeup call declined", "operation", "commit_wakeup_invalid", "suppressed", event.Suppressed)
	}
}

// recoverInvalidWakeup 业务作用：在后续有效使用时恢复无效所有者入口的固定观察状态。
// 参数说明: 无。
// 返回：曾有拒绝时输出一次INFO及抑制数，不关联任意调用者身份。
func recoverInvalidWakeup() {
	if event := invalidWakeupGate.Recovery(); event.Emit {
		outboxLogger.Info("commit wakeup call recovered", "operation", "commit_wakeup_invalid_recovered", "suppressed", event.Suppressed)
	}
}

// observe 业务作用：在所有者控制锁外观察发布和等待的固定六类失败及恢复，额度由调用者持续持有。
// 参数说明：
// - cause：已裁决的固定错误或原context结果，不展开错误方法。
// - role：内部发布0或等待1，不接受业务输入。
// 返回：容量和停止WARN、取消DEBUG、非法及耗尽ERROR、恢复INFO；不包含事件或原错误。
func (s *commitWakeupState) observe(cause error, role int) {
	stage := "publish"
	if role == 1 {
		stage = "wait"
	}
	if cause == nil {
		recoverInvalidWakeup()
		for i := range s.faults[role] {
			if event := s.faults[role][i].Recovery(); event.Emit {
				outboxLogger.Info("commit wakeup operation recovered", "operation", "commit_wakeup_recovered", "stage", stage, "source_generation", s.sourceGeneration, "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Debug("commit wakeup operation completed", "operation", "commit_wakeup_"+stage, "source_generation", s.sourceGeneration)
		return
	}
	category := 0
	switch cause {
	case ErrWakeupBusy, ErrWakeupCapacity:
		category = 1
	case context.Canceled, context.DeadlineExceeded:
		category = 2
	case ErrWakeupStopped:
		category = 3
	case ErrWakeupExhausted:
		category = 4
	case ErrInterrupted:
		category = 5
	}
	if event := s.faults[role][category].Failure(); event.Emit {
		switch category {
		case 1, 3:
			outboxLogger.Warn("commit wakeup operation declined", "operation", "commit_wakeup_reject", "stage", stage, "source_generation", s.sourceGeneration, "category", category, "suppressed", event.Suppressed)
		case 2:
			outboxLogger.Debug("commit wakeup wait canceled", "operation", "commit_wakeup_reject", "stage", stage, "source_generation", s.sourceGeneration, "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("commit wakeup operation unavailable", "operation", "commit_wakeup_reject", "stage", stage, "source_generation", s.sourceGeneration, "category", category, "suppressed", event.Suppressed)
		}
	}
}
