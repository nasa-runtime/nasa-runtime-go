package job

import (
	"context"
	"log/slog"
)

// observeDuePlan 业务作用：记录有界计划计算结局，预算耗尽不被解释为已经跳过或触发任务。
// 参数说明：
// - plan：计算完整时的不可变计划。
// - err：固定计算结局，不输出原始任务、时刻或错误材料。
// 返回：固定来源的限频失败与恢复事件；成功只证明本地计划形成，不证明当前Redis状态或执行资格。
func (s *runtimeProfileState) observeDuePlan(plan *DuePlan, err error) {
	if err != nil {
		if err == ErrLayoutContext {
			return
		}
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrDuePlanLimit {
			index, reason, level = 1, "budget", slog.LevelWarn
		} else if err == ErrDuePlanTime {
			index, reason, level = 2, "successor", slog.LevelWarn
		}
		if decision := s.duePlan[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(), level, "RedisJob due plan refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "plan_due",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.duePlan {
		if decision := s.duePlan[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob due plan calculation recovered",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "plan_due",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob due plan calculated",
		"source_id", s.layout.source.id,
		"layout_id", s.layout.id,
		"operation", "plan_due",
		"items", len(plan.state.description.Items),
	)
}
