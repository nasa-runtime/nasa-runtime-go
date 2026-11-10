package naoutbox_pgsql

import (
	"context"
	"strings"

	"nasa/naoutbox-core"
	"nasa/natx"
)

// MaxChannelWakeups限制单store显式lane提示数量，不随运行期名称增长。
const MaxChannelWakeups = 1024

type channelWakeup struct {
	wakeup *naoutbox_core.CommitWakeup
}

// freezeChannelWakeups 业务作用：冻结有限lane提示及其原来源，每个私有非零大小条目同时作为事务通知稳定身份。
// 参数说明：
// - candidates：最多1024个精确lane与宿主提示实例，调用结束前不得并发修改map或实例包装。
// - generation：原SQL来源代际。
// 返回：原实例共享状态的私有映射；非法名称、空值、异源、停止或超限拒绝，不接管关闭权。
func freezeChannelWakeups(candidates map[string]*naoutbox_core.CommitWakeup, generation uint64) (map[string]*channelWakeup, error) {
	if len(candidates) > MaxChannelWakeups {
		return nil, ErrInvalid
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	frozen := make(map[string]*channelWakeup, len(candidates))
	for channel, candidate := range candidates {
		if !naoutbox_core.ValidChannelName(channel) || candidate == nil {
			return nil, ErrInvalid
		}
		wakeup, err := freezeCommitWakeup(candidate, generation)
		if err != nil {
			return nil, err
		}
		frozen[strings.Clone(channel)] = &channelWakeup{wakeup: wakeup}
	}
	return frozen, nil
}

// channelWakeupsStopped 业务作用：交付store前复验有限提示集合，避免准备期间停止的实例被描述为可用配置。
// 参数说明：
// - wakeups：已冻结的私有lane提示。
// 返回：任一原实例已停止时true；只观察本地状态，不创建名称或延长期限。
func channelWakeupsStopped(wakeups map[string]*channelWakeup) bool {
	for _, entry := range wakeups {
		if entry.wakeup.Snapshot().Stopped {
			return true
		}
	}
	return false
}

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

// registerCommitNotification 业务作用：以原store和固定lane身份合并同事务提示，仅在明确提交后分别推进global与已配置lane。
// 参数说明：
// - ctx：INSERT成功时仍活跃的原事务context。
// - channel：本次已写入的原冻结lane。
// 返回：未配置目标不登记；登记共用64通知预算，失败交由原事务回滚，提示执行失败不改变已经确认的提交。
func (s *appendState) registerCommitNotification(ctx context.Context, channel string) error {
	if s.wakeup != nil {
		if _, err := natx.AfterCommitOnce(ctx, s, func(original context.Context) error {
			// 原context取消或提示停止可丢弃本地提示，不能改变已确认提交或自动重执业务。
			_, err := s.wakeup.NotifyCommitted(original)
			return err
		}); err != nil {
			return err
		}
	}
	entry := s.channelWakeups[channel]
	if entry == nil {
		return nil
	}
	// 每个原lane使用独立稳定身份；部分登记后超限仍必须回滚，不能提交一个被截断的通知集合。
	_, err := natx.AfterCommitOnce(ctx, entry, func(original context.Context) error {
		_, err := entry.wakeup.NotifyCommitted(original)
		return err
	})
	return err
}

// SubscribeCommittedAppendsChannel 业务作用：只借出原store已配置lane实例的观察权，不授予发布、关闭或SQL资格。
// 参数说明：
// - channel：符合核心名称边界的精确lane。
// 返回：原实例的只读包装；非法名称或零store拒绝，未配置返回ErrWakeupUnavailable，不惰性创建实例。
func (o *PostgreSQLOutbox) SubscribeCommittedAppendsChannel(channel string) (naoutbox_core.CommitWakeupReader, error) {
	if o == nil || o.state == nil || !naoutbox_core.ValidChannelName(channel) {
		return nil, ErrInvalid
	}
	entry := o.state.channelWakeups[channel]
	if entry == nil {
		return nil, naoutbox_core.ErrWakeupUnavailable
	}
	return entry.wakeup.Reader(), nil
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
