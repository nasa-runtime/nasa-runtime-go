package nasched

import (
	"context"
	"errors"
	"time"

	"nasa/natelemetry"
)

var ErrLeaderGate = errors.New("nasched: invalid or missing leader gate")

// LeaderGate 读取本节点当前领导资格。调用须并发安全、无远程 I/O，true 只提供本地准入证据。
type LeaderGate func() bool

// SchedulerOptions 选择独立调度实例的遥测以及 leader 任务使用的本地资格来源。
type SchedulerOptions struct {
	SpanRecorder         natelemetry.SpanRecorder
	DefaultLeader        LeaderGate
	GroupLeaders         map[string]LeaderGate
	Recorder             ExecutionRecorder
	NodeID               string
	FireLog              FireLog
	MisfireSweepInterval time.Duration  // 零值使用三十秒，最大三百六十五天。
	MisfireTolerance     *time.Duration // nil 使用五秒，指向零值可关闭容差。
}

// RegisterLeader 业务作用：为必须有领导资格的计划冻结确切分组或默认资格来源。
// 参数说明：
// - name：本调度实例内唯一的业务任务名。
// - key：交给 Runner 的分区路由键。
// - group：用于精确选择门禁的组名，空或未配置的组使用默认候选。
// - schedule：已经明确选择的值计划。
// - task：取得当次本地资格后启动的业务正文。
// 返回：完整登记成功。分组和默认门禁都不可用时拒绝，不把任务降为本地执行。
func (s *Scheduler) RegisterLeader(name, key, group string, schedule Schedule, task func(context.Context) error) error {
	return s.RegisterWithOptions(name, key, schedule, task, TaskOptions{
		Leader: true,
		Group:  group,
	})
}

// allows 业务作用：观察当前拍点的真实本地资格，门禁异常时保护业务执行。
// 参数说明: 无。
// 返回：普通本地任务或当前持有资格时为真；不可用或门禁 panic 时拒绝本次触发。
func (gate LeaderGate) allows() (allowed bool) {
	if gate == nil {
		return true
	}
	defer func() {
		if recover() != nil {
			allowed = false
		}
	}()
	return gate()
}

// recordLeaderSkip 业务作用：记录一次因该任务缺少本地资格而跳过的实际触发。
// 参数说明：
// - task：本次被拒绝的原冻结任务。
// 返回：无返回值；只累计统计，不补跑或创建业务跨度。
func (s *Scheduler) recordLeaderSkip(task *managedTask) {
	s.mu.Lock()
	task.stats.LeaderSkipped++
	s.mu.Unlock()
}
