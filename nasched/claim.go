package nasched

import (
	"context"
	"errors"
)

var ErrClaimPlan = errors.New("nasched: invalid persistent claim plan")

// MisfirePolicy 决定 cron 任务是否需要共享名义时间认领。
type MisfirePolicy uint8

const (
	MisfireSkip MisfirePolicy = iota
	MisfireClaimOnly
	MisfireFireOnce
)

// claimTask 业务作用：在 Runner 取得实际责任且本地领导资格成立后认领当前名义触发。
// 参数说明：
// - ctx：仍受调度撤销约束的本次执行范围。
// - task：当前准备进入正文的固定调度定义。
// - event：含稳定 ID 和原计划 Unix 毫秒的本拍事实。
// - staleBeforeMS：允许覆盖原账本记录的严格界线，补偿时已扣除容差。
// 返回：普通任务无需持久认领；认领任务取得明确且未撤销的执行资格时为真。失败不进入正文。
func (s *Scheduler) claimTask(ctx context.Context, task *managedTask, event RunEvent, staleBeforeMS int64) bool {
	if task.misfire == MisfireSkip {
		return true
	}
	if ctx.Err() != nil {
		s.skipped(event, SkipCanceled)
		return false
	}
	// 认领是共享写入，只在实际有容量和本地资格时启动，已存在的本拍位置不会再次授予执行。
	claimed, err := s.options.FireLog.TryClaimFire(ctx, event.ID, event.FireAtMS, staleBeforeMS)
	s.observeClaim(task, err)
	if err != nil {
		// 丢失回执可能已经认领；本节点没有明确执行权，不重试当前拍。
		s.skipped(event, SkipClaimError)
		return false
	}
	if !claimed {
		s.skipped(event, SkipClaimLost)
		return false
	}
	// 等待 Redis 时可能停止或交接本地领导资格，原持久记录保留，旧回调不开放。
	if ctx.Err() != nil {
		s.skipped(event, SkipCanceled)
		return false
	}
	if !task.leader.allows() {
		s.recordLeaderSkip(task)
		s.skipped(event, SkipNotLeader)
		return false
	}
	return true
}

// observeClaim 业务作用：用固定类别观察认领异常和确认恢复，避免日志暴露源键及业务详情。
// 参数说明：
// - task：已经冻结的原任务及其独立限频状态。
// - err：本次认领实际返回的传输或数据错误。
// 返回：无返回值；日志不参与持久裁决。
func (s *Scheduler) observeClaim(task *managedTask, err error) {
	if err != nil {
		if decision := task.claimFault.Failure(); decision.Emit {
			s.logger.Warn("scheduler fire claim unavailable", "operation", "fire_claim", "task_id", task.stats.TaskID,
				"reason", "claim_error", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := task.claimFault.Recovery(); decision.Emit {
		s.logger.Info("scheduler fire claim resumed", "operation", "fire_claim", "task_id", task.stats.TaskID,
			"result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
