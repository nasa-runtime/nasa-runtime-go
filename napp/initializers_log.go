package napp

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

var initializerPlanFault nalog.EventGate

// observeInitializerPlan 业务作用：有限记录初始化计划的拒绝与恢复，不输出名称、依赖或闭包。
// 参数说明：
// - err：声明或启用图结果，仅判断是否失败。
// 返回：失败ERROR、恢复INFO，重复拒绝合并且保留抑制数。
func observeInitializerPlan(err error) {
	if err != nil {
		if decision := initializerPlanFault.Failure(); decision.Emit {
			applicationLogger.Error("initializer plan rejected", "operation", "initializer_plan_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := initializerPlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("initializer plan recovered", "operation", "initializer_plan_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeInitializerStage 业务作用：记录有界初始化阶段及关闭的真实结果，不检查原始业务错误正文。
// 参数说明：
// - ownerID：所属应用的进程内身份，区分不同应用中的同序号初始化。
// - entry：最多256项中的固定owner，提供每阶段独立门禁。
// - index：冻结顺序下的本地身份序号，不是业务名称。
// - stage：Before、Initialize、After、Close或Factory固定序号。
// - err：阶段结果，明确取消INFO、期限WARN，其它失败ERROR。
// 返回：正常阶段完成及恢复INFO，失败有限输出；调用前不持控制锁且关闭事实已发布。
func observeInitializerStage(ownerID uint64, entry *initializerEntry, index, stage int, err error) {
	if err != nil {
		level, reason := slog.LevelError, "failed"
		if err == context.Canceled {
			level, reason = slog.LevelInfo, "canceled"
		} else if err == context.DeadlineExceeded {
			level, reason = slog.LevelWarn, "deadline_exceeded"
		} else if err == ErrInitializerPanic {
			reason = "panicked"
		}
		if decision := entry.faults[stage].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "initializer stage failed", "operation", "initializer_stage_failed", "owner_id", ownerID, "initializer_id", index+1, "stage", stage, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	decision := entry.faults[stage].Recovery()
	applicationLogger.Info("initializer stage completed", "operation", "initializer_stage_complete", "owner_id", ownerID, "initializer_id", index+1, "stage", stage, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
}
