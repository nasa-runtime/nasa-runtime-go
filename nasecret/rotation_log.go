package nasecret

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
)

var secretRotationFaults [3][7]nalog.EventGate

// observeSecretRotation 业务作用：用固定有界来源观察构造、批次事实与真实等待，不输出参与者ID或回调错误正文。
// 参数说明：
// - stage：零为构造，一为轮换，二为真实等待。
// - success：本阶段正常完成；轮换成功须已经完成全部提交和材料发布。
// - err：固定原因或context身份；未成功且nil同样按异常处理。
// - report：有限动作计数与已发布事实，异常观测不撤回已经发生的发布。
// 返回：取消INFO，期限/容量/并发/停止/旧代拒绝WARN，其余失败ERROR；完成及恢复INFO，输出仍属原调用责任。
func observeSecretRotation(stage int, success bool, err error, report SecretRotationReport) {
	operation := [3]string{"secret_rotation_policy", "secret_rotation", "secret_rotation_wait"}[stage]
	gates := &secretRotationFaults[stage]
	if !success {
		index, reason, level := 6, "abnormal_exit", slog.LevelError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, ErrRotationCapacity), errors.Is(err, ErrRotationBusy):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case errors.Is(err, ErrRotationStopped), errors.Is(err, ErrRotationGeneration):
			index, reason, level = 3, "unavailable", slog.LevelWarn
		case errors.Is(err, ErrRotationPrepare):
			index, reason = 4, "prepare_failed"
		case err != nil && !errors.Is(err, ErrRotationAbnormal):
			index, reason = 5, "invalid"
		}
		if decision := gates[index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret rotation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence, "prepared", report.Prepared, "committed", report.Committed, "aborted", report.Aborted, "uncertain", report.Uncertain, "published", report.Published)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			secretLogger.Info("secret rotation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	secretLogger.Info("secret rotation operation completed", "operation", operation+"_complete", "generation", report.CandidateGeneration, "changed", report.Changed, "prepared", report.Prepared, "committed", report.Committed, "published", report.Published)
}
