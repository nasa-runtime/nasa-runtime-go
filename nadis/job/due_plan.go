package job

import (
	"context"
	"errors"
)

var (
	ErrDuePlanInput   = errors.New("nadis/job: due plan declaration rejected")
	ErrDuePlanLimit   = errors.New("nadis/job: due plan budget exceeded")
	ErrDuePlanTime    = errors.New("nadis/job: due plan successor unavailable")
	ErrDuePlanUnknown = errors.New("nadis/job: due plan calculation unknown")
)

type duePlanBuilder struct {
	ctx        context.Context
	definition *Definition
	advances   int
}

// PlanDue 业务作用：在原私有来源内根据冻结策略和显式Redis观察时刻计算有限误触发链，为批量连续CAS保留中间项与未来尾项的区别。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的计算调用，共享来源额度保留至计算与日志真实结束。
// - definition：原Keyspace的不可变自动定义，持久字段和逻辑时刻须符合共同精确整数域。
// - logicalFireAt：扫描观测的原score，仅作为计算输入，不代表当前持久授权。
// - redisNow：调用方提供的Redis观察毫秒；本入口不读取本地时钟、不证明时间来源或新鲜度。
// 返回：不可变计划且无Redis命令；输出最多4096项，整次计算最多推进一百万个Cron刻度，预算、取消、时刻越界或无后继均整体拒绝，不隐式跳过积压或交付部分链。
func (p *RuntimeProfile) PlanDue(ctx context.Context, definition *Definition, logicalFireAt, redisNow int64) (plan *DuePlan, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := p.state
	if logicalFireAt <= 0 || logicalFireAt > MaxPersistentInteger || redisNow <= 0 || redisNow > MaxPersistentInteger {
		return nil, ErrDuePlanInput
	}
	// 相同可见声明不能替代原私有来源；登记门禁同时约束所有持久数值和Cron锚点。
	if _, err := s.layout.registrationPlan(definition, logicalFireAt); err != nil {
		return nil, ErrDuePlanInput
	}
	kind := definition.state.description.ScheduleType
	if kind != ScheduleFixedRate && kind != ScheduleFixedDelay && kind != ScheduleCron {
		return nil, ErrDuePlanInput
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		if decision := s.planBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob due plan capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "plan_due",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return nil, ErrSourceBusy
	}
	// 取消不等于计算或日志已退出，CPU工作和终态观察完成前仍占用来源额度。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			plan, err = nil, ErrDuePlanUnknown
		}
		s.observeDuePlan(plan, err)
	}()
	if decision := s.planBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob due plan capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "plan_due",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	builder := duePlanBuilder{
		ctx:        ctx,
		definition: definition,
	}
	items, err := builder.requests(logicalFireAt, redisNow, s.description.Config)
	// 计算期间取消不能交付一条看似完整的新计划，仍须等真实计算返回后再归还额度。
	if err == nil {
		err = layoutCallContext(ctx)
	}
	if err == nil {
		plan = &DuePlan{
			state: &duePlanState{
				keyspace:   s.layout.keyspace,
				config:     s.description.Config,
				definition: definition.state,
				description: DuePlanDescription{
					LogicalFireAt: logicalFireAt,
					RedisNow:      redisNow,
					Items:         items,
				},
			},
		}
	}
	completed = true
	return plan, err
}

// requests 业务作用：按冻结误触发策略选择执行、跳过或追赶，固定延迟执行等待完成时重建锚点。
// 参数说明：
// - expected：原权威逻辑时刻的本地观察值。
// - now：显式Redis观察时刻。
// - config：原运行参数中的容忍间隔、追赶数量和窗口。
// 返回：完整有序链；计算、预算或取消不成立时不交付任何项。
func (b *duePlanBuilder) requests(expected, now int64, config RuntimeConfig) ([]DuePlanItem, error) {
	if err := layoutCallContext(b.ctx); err != nil {
		return nil, err
	}
	d := &b.definition.state.description
	missed := now-expected > config.ScheduleRTTAllowanceMillis
	if d.ScheduleType == ScheduleFixedDelay && !(missed && d.Misfire == MisfireDoNothing) {
		return []DuePlanItem{newDuePlanItem(expected, 0, false, missed, false)}, nil
	}
	if !missed {
		next, err := b.advance(expected)
		if err != nil {
			return nil, err
		}
		return []DuePlanItem{newDuePlanItem(expected, next, false, false, true)}, nil
	}
	if d.Misfire != MisfireCatchUp || d.ScheduleType == ScheduleFixedDelay {
		next, err := b.definition.FirstFireAtAfter(expected, now)
		if err != nil || next <= now || next <= expected || next > MaxPersistentInteger {
			return nil, ErrDuePlanTime
		}
		return []DuePlanItem{newDuePlanItem(expected, next, d.Misfire == MisfireDoNothing, true, true)}, nil
	}
	return b.catchUp(expected, now, config)
}

// catchUp 业务作用：只保留窗口内最近的有限逻辑刻度，并用同一CAS链的首项跳过更早积压。
// 参数说明：
// - expected：原逻辑网格锚点。
// - now：追赶计算的Redis观察时刻。
// - config：显式窗口和最多执行项数，不因输出预算而悄悄缩小配置。
// 返回：可连续CAS的完整链；数量、计算或时刻超出边界时整体拒绝。
func (b *duePlanBuilder) catchUp(expected, now int64, config RuntimeConfig) ([]DuePlanItem, error) {
	cutoff := max(int64(0), now-config.MaxCatchUpWindowMillis)
	first, err := b.firstAtOrAfter(expected, cutoff)
	if err != nil {
		return nil, err
	}
	limit := min(int(config.MaxCatchUpRuns), MaxDuePlanItems)
	times := make([]int64, 0, limit)
	head, cursor := 0, first
	if b.definition.state.description.ScheduleType == ScheduleFixedRate && first <= now {
		interval := b.definition.state.description.IntervalMillis
		total := (now-first)/interval + 1
		retained := min(total, int64(config.MaxCatchUpRuns))
		if retained > MaxDuePlanItems {
			return nil, ErrDuePlanLimit
		}
		selected, err := duePlanAddMul(first, total-retained, interval)
		if err != nil {
			return nil, err
		}
		cursor, err = duePlanAddMul(first, total, interval)
		if err != nil {
			return nil, err
		}
		for index := int64(0); index < retained; index++ {
			times = append(times, selected+index*interval)
		}
	} else {
		for cursor <= now {
			if len(times) < limit {
				times = append(times, cursor)
			} else if config.MaxCatchUpRuns > MaxDuePlanItems {
				return nil, ErrDuePlanLimit
			} else {
				times[head] = cursor
				head = (head + 1) % limit
			}
			cursor, err = b.advance(cursor)
			if err != nil {
				return nil, err
			}
		}
	}
	if len(times) == 0 {
		return []DuePlanItem{newDuePlanItem(expected, cursor, true, true, true)}, nil
	}
	items := make([]DuePlanItem, 0, min(len(times)+1, MaxDuePlanItems))
	firstSelected := times[head]
	if firstSelected != expected {
		items = append(items, newDuePlanItem(expected, firstSelected, true, true, false))
	}
	// 跳过项也占一个提交项，不能为了挤入预算丢弃一段CAS链或少执行一个配置要求的Run。
	if len(items)+len(times) > MaxDuePlanItems {
		return nil, ErrDuePlanLimit
	}
	for index := range times {
		current := times[(head+index)%len(times)]
		next := cursor
		if index+1 < len(times) {
			next = times[(head+index+1)%len(times)]
		}
		items = append(items, newDuePlanItem(current, next, false, true, index+1 == len(times)))
	}
	return items, nil
}

// firstAtOrAfter 业务作用：定位追赶窗口的首个合法逻辑刻度，固定速率用精确算术跨越旧网格。
// 参数说明：
// - expected：原逻辑网格锚点。
// - cutoff：允许补偿的最早时刻，含边界。
// 返回：不早于窗口的刻度；Cron逐格推进与后续枚举共享整次工作预算。
func (b *duePlanBuilder) firstAtOrAfter(expected, cutoff int64) (int64, error) {
	if expected >= cutoff {
		return expected, nil
	}
	if b.definition.state.description.ScheduleType == ScheduleFixedRate {
		interval := b.definition.state.description.IntervalMillis
		distance := cutoff - expected
		steps := distance / interval
		if distance%interval != 0 {
			steps++
		}
		return duePlanAddMul(expected, steps, interval)
	}
	cursor := expected
	for cursor < cutoff {
		var err error
		cursor, err = b.advance(cursor)
		if err != nil {
			return 0, err
		}
	}
	return cursor, nil
}

// advance 业务作用：在共享计算预算内推进一个合法后继，使Cron积压和取消无法形成无界CPU责任。
// 参数说明：
// - current：本轮已验证的正逻辑时刻。
// 返回：共同精确整数域内严格向前的后继；取消、预算耗尽、无后继或越界固定拒绝。
func (b *duePlanBuilder) advance(current int64) (int64, error) {
	if err := layoutCallContext(b.ctx); err != nil {
		return 0, err
	}
	if b.advances == MaxDuePlanAdvances {
		return 0, ErrDuePlanLimit
	}
	b.advances++
	next, err := b.definition.NextFireAt(current)
	if err != nil || next <= current || next > MaxPersistentInteger {
		return 0, ErrDuePlanTime
	}
	return next, nil
}

// duePlanAddMul 业务作用：在共同精确整数域内完成固定网格乘加，防止超大间隔或追赶距离形成不可持久化的score。
// 参数说明：
// - base：正逻辑网格基准。
// - count：非负推进格数。
// - interval：正毫秒间隔。
// 返回：可精确持久化的后继；乘加超出共同域时拒绝，不产生环绕值。
func duePlanAddMul(base, count, interval int64) (int64, error) {
	if count < 0 || interval <= 0 || count > (MaxPersistentInteger-base)/interval {
		return 0, ErrDuePlanTime
	}
	return base + count*interval, nil
}

// newDuePlanItem 业务作用：集中保持有序请求和尾项约束，使中间追赶后继不会被当作必须已在未来的单项请求。
// 参数说明：
// - logical：本项需要复验的逻辑score。
// - next：本项提交后的后继；固定延迟执行为0。
// - skip：只推进而不创建Run。
// - misfire：来自误触发策略的明确选择。
// - future：本项结束后是否必须严格晚于脚本权威时间。
// 返回：独立数据项，不授予执行权或持久化事实。
func newDuePlanItem(logical, next int64, skip, misfire, future bool) DuePlanItem {
	return DuePlanItem{
		Request: DueFireRequest{
			LogicalFireAt:      logical,
			ProposedNextFireAt: next,
			SkipRun:            skip,
			Misfire:            misfire,
		},
		MustEndInFuture: future,
	}
}
