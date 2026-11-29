package nasched

import (
	"time"

	"github.com/robfig/cron/v3"
)

const (
	defaultMisfireSweep     = 30 * time.Second
	maxMisfireSweep         = 365 * 24 * time.Hour
	defaultMisfireTolerance = 5 * time.Second
	maxCronHistory          = 1830 * 24 * time.Hour
	maxCronHistorySteps     = 100_001
)

// freezeMisfireOptions 业务作用：固定巡检频率与时钟容差，确保调用方修改原指针不会改变运行裁决。
// 参数说明：
// - options：本调度实例启动时复制的独立选项。
// 返回：周期和容差在支持范围内时为真，采用默认值或原显式值的独立副本。
func freezeMisfireOptions(options *SchedulerOptions) bool {
	if options.MisfireSweepInterval == 0 {
		options.MisfireSweepInterval = defaultMisfireSweep
	}
	if options.MisfireSweepInterval < 0 || options.MisfireSweepInterval > maxMisfireSweep {
		return false
	}
	tolerance := defaultMisfireTolerance
	if options.MisfireTolerance != nil {
		tolerance = *options.MisfireTolerance
		if tolerance < 0 {
			return false
		}
	}
	options.MisfireTolerance = &tolerance
	return true
}

// runMisfire 业务作用：在共享开放后周期检查需要 FireOnce 的 leader cron。
// 参数说明：
// - activation：应用原开放通知，独立调度为空。
// - tasks：启动时冻结的补偿任务集合。
// 返回：原调度停止后退出，正在进行的检查与已受理工作仍属于实际排干。
func (s *Scheduler) runMisfire(activation <-chan struct{}, tasks []*managedTask) {
	defer s.loops.Done()
	if activation != nil {
		select {
		case <-activation:
		case <-s.ctx.Done():
			return
		}
	}
	ticker := time.NewTicker(s.options.MisfireSweepInterval)
	defer ticker.Stop()
	for s.ctx.Err() == nil {
		s.sweepMisfires(tasks)
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// sweepMisfires 业务作用：核对每个 FireOnce 任务最近遗失拍点，只把新证据交给共享认领与 Runner。
// 参数说明：
// - tasks：已经冻结且明确需要补偿的 leader cron。
// 返回：无返回值；读错或不再拥有资格时保护本拍，原子写入仍由实际执行阶段复验。
func (s *Scheduler) sweepMisfires(tasks []*managedTask) {
	toleranceMS := s.options.MisfireTolerance.Milliseconds()
	for _, task := range tasks {
		if s.ctx.Err() != nil {
			return
		}
		// 只为当前组的 leader 读取原账本，跟随节点不能构造持久补偿责任。
		if !task.leader.allows() {
			continue
		}
		nominal := latestCronOccurrence(task.cron, time.Now())
		if nominal.IsZero() {
			continue
		}
		threshold := nominal.UnixMilli() - toleranceMS
		last, present, err := s.options.FireLog.LastFire(s.ctx, task.identity)
		s.observeMisfire(task, err)
		// 读取仅用于跳过已有拍点，真实认领仍在执行阶段原子比较，避免多节点重复补偿。
		if err == nil && s.ctx.Err() == nil && (!present || last < threshold) {
			s.fireWithClaimThreshold(task, nominal, threshold)
		}
	}
}

// latestCronOccurrence 业务作用：在有界历史中找最近已经到达的名义时刻，复用与正常触发相同的时区计算。
// 参数说明：
// - plan：已校验的秒级 cron 和时区。
// - now：本次巡检使用的日期和时刻。
// 返回：不晚于 now 的最近拍点。历史窗口最多 1830 天，每个窗口最多枚举 100001 次。
func latestCronOccurrence(plan *cron.SpecSchedule, now time.Time) time.Time {
	for window := 2 * time.Minute; ; window = min(window*2, maxCronHistory) {
		// Next 是严格后继，从窗口左端之前一纳秒开始，保留刚好落在巡检边缘的拍点。
		current := plan.Next(now.Add(-window).Add(-time.Nanosecond))
		var last time.Time
		for range maxCronHistorySteps {
			if current.IsZero() || current.After(now) {
				break
			}
			last = current
			current = plan.Next(current)
		}
		if !last.IsZero() || window == maxCronHistory {
			return last
		}
	}
}

// observeMisfire 业务作用：按实际任务有限观察巡检读失败及恢复，保留原账本错误对补偿的保护。
// 参数说明：
// - task：原 FireOnce 任务及其限频状态。
// - err：本轮读取已确认的结果。
// 返回：无返回值；不输出 Redis 键、字段或任务参数。
func (s *Scheduler) observeMisfire(task *managedTask, err error) {
	if err != nil {
		if decision := task.sweepFault.Failure(); decision.Emit {
			s.logger.Warn("scheduler misfire lookup unavailable", "operation", "misfire_lookup", "task_id", task.stats.TaskID,
				"reason", "lookup_failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := task.sweepFault.Recovery(); decision.Emit {
		s.logger.Info("scheduler misfire lookup resumed", "operation", "misfire_lookup", "task_id", task.stats.TaskID,
			"result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
