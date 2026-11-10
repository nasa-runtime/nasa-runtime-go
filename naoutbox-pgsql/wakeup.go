package naoutbox_pgsql

import (
	"context"

	"nasa/naoutbox-core"
	"nasa/natx"
)

// freezeCommitWakeup 业务作用：冻结显式提示实例的共享状态并核对原来源，防止调用方替换包装后重定向通知。
// 参数说明：
// - candidate：可选的宿主提示所有者，不转移关闭权。
// - generation：原SQL来源代际，不能按同名新来源替代。
// 返回：nil表示未启用；有效时返回共享原状态的私有副本，非法、异源或已停止时拒绝。
func freezeCommitWakeup(candidate *naoutbox_core.CommitWakeup, generation uint64) (*naoutbox_core.CommitWakeup, error) {
	if candidate == nil {
		return nil, nil
	}
	frozen := *candidate
	if frozen.SourceGeneration() != generation || frozen.SourceGeneration() == 0 || frozen.Snapshot().Stopped {
		return nil, ErrInvalid
	}
	return &frozen, nil
}

// registerCommitNotification 业务作用：以原store状态合并同事务批量追加的唤醒，仅在明确提交后推进提示。
// 参数说明：
// - ctx：INSERT成功时仍活跃的原事务context。
// 返回：未配置时nil；登记失败交由原事务回滚，提交后的提示错误由独立通知与核心诊断承担。
func (s *appendState) registerCommitNotification(ctx context.Context) error {
	if s.wakeup == nil {
		return nil
	}
	_, err := natx.AfterCommitOnce(ctx, s, func(original context.Context) error {
		// 原context取消或提示停止可丢弃本地提示，不能改变已确认提交或自动重执业务。
		_, err := s.wakeup.NotifyCommitted(original)
		return err
	})
	return err
}

// SubscribeCommittedAppends 业务作用：借出原store已配置的global本地提示观察权，不授予发布、关闭或SQL操作资格。
// 参数说明: 无。
// 返回：固定原实例的只读包装；零值store拒绝，未配置返回ErrWakeupUnavailable，生命周期仍由宿主持有。
func (o *PostgreSQLOutbox) SubscribeCommittedAppends() (naoutbox_core.CommitWakeupReader, error) {
	if o == nil || o.state == nil {
		return nil, ErrInvalid
	}
	if o.state.wakeup == nil {
		return nil, naoutbox_core.ErrWakeupUnavailable
	}
	return o.state.wakeup.Reader(), nil
}
