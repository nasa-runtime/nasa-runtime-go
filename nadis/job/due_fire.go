package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

var (
	ErrDueFireInput    = errors.New("nadis/job: due fire declaration rejected")
	ErrDueFireRejected = errors.New("nadis/job: due fire refused")
	ErrDueFireUnknown  = errors.New("nadis/job: due fire outcome unknown")
)

//go:embed lua/fire_due.lua
var fireDueScript string

type dueFirePlan struct {
	keys       []string
	args       []any
	runID      string
	request    DueFireRequest
	visibility int64
	fixedDelay bool
	mustFuture bool
}

// FireDue 业务作用：在原来源内复验单个自动调度时刻与冻结定义，明确创建普通Run或跳过该项，不把扫描值当作当前触发授权。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用，真实写入、解释与日志退出前保留来源额度。
// - definition：原私有Keyspace形成的自动定义，当前持久修订及完整语义仍须相同。
// - request：调用方明确选择的逻辑时刻、后继及误触发标志；本入口不读取本地时钟或自动构造追赶链。
// 返回：完整创建、采用或跳过回执；已知拒绝携带类别与ErrDueFireRejected，未知写入返回零结果与Unknown。正常重放可因score已推进而STALE，不能据此判断此前没有创建；不启动Handler或取得执行租约。
func (p *RuntimeProfile) FireDue(ctx context.Context, definition *Definition, request DueFireRequest) (result DueFireResult, err error) {
	if p == nil || p.state == nil {
		return DueFireResult{}, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return DueFireResult{}, err
	}
	s := p.state
	plan, err := s.dueFirePlan(definition, request)
	if err != nil {
		return DueFireResult{}, err
	}
	// 先确认原基础布局与运行参数，未知或不相容的来源声明不能继续推进调度状态。
	bound := &RuntimeProfile{
		state: s,
	}
	if err := bound.Confirm(ctx); err != nil {
		return DueFireResult{}, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return DueFireResult{}, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		if decision := s.dueBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob due fire capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fire_due",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return DueFireResult{}, ErrSourceBusy
	}
	// 取消不能释放仍在执行的CAS和消息写入责任，原命令及终态日志结束后才归还来源额度。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = DueFireResult{}, ErrDueFireUnknown
		}
		s.observeDueFire(result, err)
	}()
	if decision := s.dueBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob due fire capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fire_due",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 确认与恢复日志可能耗尽期限，发送前最后复验，取消不能成为开启新写入的许可。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return DueFireResult{}, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, fireDueScript, plan.keys, plan.args...).Result()
	if commandErr != nil {
		result, err = DueFireResult{}, ErrDueFireUnknown
	} else {
		result, err = parseDueFireReply(raw, plan)
	}
	completed = true
	return result, err
}

// dueFirePlan 业务作用：在任何持久副作用前固定自动触发的时刻域、完整声明、原分片键与稳定运行身份。
// 参数说明：
// - definition：来自原私有Keyspace的不可变自动定义。
// - request：共同精确整数域内的明确单项请求；跳过必须明确标记误触发。
// 返回：六个同slot键和原十三项参数加二十五项冻结登记声明；身份、时间、网格或标志不成立时固定拒绝，不形成部分计划。
func (s *runtimeProfileState) dueFirePlan(definition *Definition, request DueFireRequest) (dueFirePlan, error) {
	if request.LogicalFireAt <= 0 || request.LogicalFireAt > MaxPersistentInteger || request.ProposedNextFireAt < 0 || request.ProposedNextFireAt > MaxPersistentInteger || request.SkipRun && !request.Misfire {
		return dueFirePlan{}, ErrDueFireInput
	}
	// 原登记门禁复验私有来源、全部持久数值及Cron逻辑时刻，不能把相同描述的外部定义改绑到当前来源。
	registration, err := s.layout.registrationPlan(definition, request.LogicalFireAt)
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	d := &definition.state.description
	if d.ScheduleType != ScheduleFixedRate && d.ScheduleType != ScheduleFixedDelay && d.ScheduleType != ScheduleCron {
		return dueFirePlan{}, ErrDueFireInput
	}
	if err := validateDueFireTimes(definition, request); err != nil {
		return dueFirePlan{}, err
	}
	keyspace := &Keyspace{
		state: s.layout.keyspace,
	}
	shard, err := keyspace.ScheduleShard(d.Name)
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	schedule, err := d.ScheduleType.WireName()
	if err != nil || len(d.Codecs) == 0 {
		return dueFirePlan{}, ErrDueFireInput
	}
	trigger := schedule
	if request.Misfire {
		trigger = "MISFIRE"
	}
	runID, err := keyspace.ScheduledRunID(d.Name, request.LogicalFireAt, trigger)
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	run, err := keyspace.Run(shard, runID)
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	dispatch, err := keyspace.Dispatch(shard, d.WorkerName)
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	codec, err := d.Codecs[0].WireName()
	if err != nil {
		return dueFirePlan{}, ErrDueFireInput
	}
	mode := "RUN"
	if request.SkipRun {
		mode = "SKIP"
	}
	visibility := s.description.Config.VisibilityTimeoutMillis
	args := []any{
		strconv.FormatInt(d.DefinitionRevision, 10),
		strconv.FormatInt(request.LogicalFireAt, 10),
		strconv.FormatInt(request.ProposedNextFireAt, 10),
		runID,
		schedule,
		strconv.FormatInt(visibility, 10),
		strconv.FormatUint(uint64(s.layout.description.ProtocolVersion), 10),
		d.Name,
		strconv.FormatUint(uint64(shard), 10),
		codec,
		schedule,
		mode,
		trigger,
	}
	args = append(args, registration.args...)
	return dueFirePlan{
		keys: []string{
			indexes.Schedule,
			registration.keys[2],
			run,
			indexes.Visible,
			dispatch,
			indexes.Control,
		},
		args:       args,
		runID:      runID,
		request:    request,
		visibility: visibility,
		fixedDelay: d.ScheduleType == ScheduleFixedDelay,
		mustFuture: true,
	}, nil
}

// validateDueFireTimes 业务作用：保持自动逻辑后继与冻结计划一致，区分固定延迟的完成锚点和误触发的明确跳跃。
// 参数说明：
// - definition：已复验私有来源与持久整数域的自动定义。
// - request：已明确的逻辑时刻、后继与标志，不用本地时钟推断误触发。
// 返回：正常请求恰好推进一格，误触发可推进到后续合法网格；固定延迟执行项只接受0等待完成，跳过项允许按权威时刻重建未来延迟。非法关系固定拒绝。
func validateDueFireTimes(definition *Definition, request DueFireRequest) error {
	d := &definition.state.description
	if d.ScheduleType == ScheduleFixedDelay && !request.SkipRun {
		if request.ProposedNextFireAt != 0 {
			return ErrDueFireInput
		}
		return nil
	}
	if request.ProposedNextFireAt <= request.LogicalFireAt {
		return ErrDueFireInput
	}
	if d.ScheduleType == ScheduleFixedRate {
		if d.IntervalMillis <= 0 || (request.ProposedNextFireAt-request.LogicalFireAt)%d.IntervalMillis != 0 {
			return ErrDueFireInput
		}
	} else if d.ScheduleType == ScheduleCron {
		matching, err := definition.NextFireAt(request.ProposedNextFireAt - 1)
		if err != nil || matching != request.ProposedNextFireAt {
			return ErrDueFireInput
		}
	}
	if !request.Misfire {
		next, err := definition.NextFireAt(request.LogicalFireAt)
		if err != nil || next != request.ProposedNextFireAt {
			return ErrDueFireInput
		}
	}
	return nil
}

// parseDueFireReply 业务作用：按原请求复验到期回执的完整形状与因果关系，未知材料不能冒充Run、跳过或重算事实。
// 参数说明：
// - raw：脚本真实原始响应，不调用任意对象方法。
// - plan：本次不可变运行身份、逻辑时刻、后继、可见性及是否必须结束于未来的约束。
// 返回：完整成功或已知拒绝；结构、身份、整数或时刻关系不成立时全零Unknown，不输出部分副作用证据。
func parseDueFireReply(raw any, plan dueFirePlan) (DueFireResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 1 || len(fields) > 3 {
		return DueFireResult{}, ErrDueFireUnknown
	}
	name, ok := fields[0].(string)
	if !ok {
		return DueFireResult{}, ErrDueFireUnknown
	}
	code, err := ParseDueFireCode(name)
	if err != nil {
		return DueFireResult{}, ErrDueFireUnknown
	}
	result := DueFireResult{
		Code: code,
	}
	switch code {
	case DueFireStateMismatch, DueFireStale, DueFireSourceMismatch, DueFireDefinitionMismatch, DueFireStorageMismatch, DueFireClockMismatch:
		if len(fields) != 1 {
			return DueFireResult{}, ErrDueFireUnknown
		}
		return result, ErrDueFireRejected
	case DueFireAdopted:
		if len(fields) != 2 || plan.request.SkipRun {
			return DueFireResult{}, ErrDueFireUnknown
		}
		id, ok := fields[1].(string)
		if !ok || id != plan.runID {
			return DueFireResult{}, ErrDueFireUnknown
		}
		result.RunID = plan.runID
		return result, nil
	}
	length := 3
	if code == DueFireNotDue || code == DueFireNeedRecompute {
		length = 2
	}
	if len(fields) != length {
		return DueFireResult{}, ErrDueFireUnknown
	}
	text, ok := fields[1].(string)
	if !ok || len(text) == 0 || len(text) > 16 {
		return DueFireResult{}, ErrDueFireUnknown
	}
	now, err := runRecordInteger(text)
	if err != nil || now <= 0 {
		return DueFireResult{}, ErrDueFireUnknown
	}
	result.RedisNow = now
	if code == DueFireNotDue {
		if now >= plan.request.LogicalFireAt {
			return DueFireResult{}, ErrDueFireUnknown
		}
		return result, ErrDueFireRejected
	}
	if now < plan.request.LogicalFireAt {
		return DueFireResult{}, ErrDueFireUnknown
	}
	if code == DueFireNeedRecompute {
		if !plan.mustFuture || plan.fixedDelay && !plan.request.SkipRun || plan.request.ProposedNextFireAt > now {
			return DueFireResult{}, ErrDueFireUnknown
		}
		return result, ErrDueFireRejected
	}
	if code == DueFireSkipped {
		if !plan.request.SkipRun || plan.mustFuture && plan.request.ProposedNextFireAt <= now {
			return DueFireResult{}, ErrDueFireUnknown
		}
		next, ok := fields[2].(string)
		if !ok || next != strconv.FormatInt(plan.request.ProposedNextFireAt, 10) {
			return DueFireResult{}, ErrDueFireUnknown
		}
		result.NextFireAt = plan.request.ProposedNextFireAt
		return result, nil
	}
	message, ok := fields[2].(string)
	if code != DueFireCreated || plan.request.SkipRun || plan.mustFuture && !plan.fixedDelay && plan.request.ProposedNextFireAt <= now || plan.visibility > MaxPersistentInteger-now || !ok || !manualFireStreamID(message) {
		return DueFireResult{}, ErrDueFireUnknown
	}
	result.RunID, result.NextFireAt, result.MessageID = plan.runID, plan.request.ProposedNextFireAt, message
	return result, nil
}
