package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

const MaxDueBatchItems = 256

var (
	ErrDueBatchInput    = errors.New("nadis/job: due batch declaration rejected")
	ErrDueBatchRejected = errors.New("nadis/job: due batch contains refused items")
	ErrDueBatchUnknown  = errors.New("nadis/job: due batch outcome unknown")
)

//go:embed lua/fire_due_batch.lua
var fireDueBatchScript string

type DueBatchResult struct {
	RedisNow int64
	Items    []DueFireResult
}

type dueBatchPlan struct {
	keys  []string
	args  []any
	items []dueFirePlan
}

// FireDueBatch 业务作用：将原不可变误触发计划的显式连续片段提交为同slot、同Redis时间的逐项CAS，保留历史中间后继与未来尾项的区别。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用，确认、写入、解释和日志退出前持续占用来源额度。
// - plan：原私有Keyspace和完全相同RuntimeConfig形成的不可变本地计划，不采纳外部可变描述。
// - offset：片段在原请求链中的零基起点，调用方明确选择，不自动跳过已有或拒绝项。
// - count：连续片段项数，1至256且不得越过计划末尾；不自动拆批或重试。
// 返回：完整同序回执；含已知拒绝时仍保留全部事实并返回ErrDueBatchRejected。命令或协议未知时全零Unknown，可能已有部分写入；Lua串行执行不提供运行时错误回滚，不启动Handler或授予租约。
func (p *RuntimeProfile) FireDueBatch(ctx context.Context, plan *DuePlan, offset, count uint32) (result DueBatchResult, err error) {
	if p == nil || p.state == nil {
		return DueBatchResult{}, ErrRuntimeProfile
	}
	if err := layoutCallContext(ctx); err != nil {
		return DueBatchResult{}, err
	}
	s := p.state
	batch, err := s.dueBatchPlan(plan, offset, count)
	if err != nil {
		return DueBatchResult{}, err
	}
	return s.submitDueBatch(ctx, batch)
}

// submitDueBatch 业务作用：对已完整冻结的同槽批次保留单次提交及真实来源责任，使单任务和多任务入口共享同一发布边界。
// 参数说明：
// - ctx：已经过入口核对的最多30秒总预算，发送前仍须复验。
// - batch：全部键、参数与同序解释条件都已固定的私有批次。
// 返回：完整同序事实及已知拒绝；命令、异常或畸形回执为Unknown，不重发或丢弃可能已发生的部分副作用。
func (s *runtimeProfileState) submitDueBatch(ctx context.Context, batch dueBatchPlan) (result DueBatchResult, err error) {
	return s.submitObservedDueBatch(ctx, batch, nil)
}

// submitObservedDueBatch 业务作用：在低层终态日志前通知原受管调用者发布结局，使未知或持久门禁可以先关闭外层准入。
// 参数说明：
// - ctx：本次已核对的总预算。
// - batch：全部键、参数和解释条件已经冻结的原同槽批次。
// - observe：内部责任通知，仅更新原调用者状态，不调用业务或输出日志；空值保持普通单次提交语义。
// 返回：完整已知回执或Unknown；通知与日志均真实退出前持续保留来源额度，不重发命令。
func (s *runtimeProfileState) submitObservedDueBatch(ctx context.Context, batch dueBatchPlan, observe func(DueBatchResult, error)) (result DueBatchResult, err error) {
	// 计划只提供计算证据；当前基础布局和运行参数仍须确认，不能把本地绑定提升为持久授权。
	if err := (&RuntimeProfile{
		state: s,
	}).Confirm(ctx); err != nil {
		return DueBatchResult{}, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return DueBatchResult{}, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		if decision := s.batchBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob due batch capacity refused",
				"source_id", s.layout.source.id,
				"layout_id", s.layout.id,
				"operation", "fire_due_batch",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return DueBatchResult{}, ErrSourceBusy
	}
	// 调用方取消不能释放仍可能写入的脚本责任，真实命令与终态日志结束后才归还额度。
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = DueBatchResult{}, ErrDueBatchUnknown
		}
		// 外层撤权先于可能阻塞的日志，通知只传递已核对的封闭事实，不在控制锁内输出。
		if observe != nil {
			observe(result, err)
		}
		s.observeDueBatch(result, err)
	}()
	if decision := s.batchBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob due batch capacity recovered",
			"source_id", s.layout.source.id,
			"layout_id", s.layout.id,
			"operation", "fire_due_batch",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 恢复日志可能阻塞到期限结束，发送前最后复验，失效调用不能开启新写入。
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return DueBatchResult{}, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, fireDueBatchScript, batch.keys, batch.args...).Result()
	if commandErr != nil {
		result, err = DueBatchResult{}, ErrDueBatchUnknown
	} else {
		result, err = parseDueBatchReply(raw, batch)
	}
	completed = true
	return result, err
}

// dueBatchPlan 业务作用：复验计划的原私有来源与全部运行参数，将显式片段冻结为原批量键序和有界请求。
// 参数说明：
// - plan：只能由原PlanDue产生的不可变计划。
// - offset：片段首项索引。
// - count：最多256个连续项，不能越过末尾。
// 返回：三个共同键、每项三个键和原十三参数加完整冻结登记声明；绑定或范围不成立时无副作用拒绝。
func (s *runtimeProfileState) dueBatchPlan(plan *DuePlan, offset, count uint32) (dueBatchPlan, error) {
	if plan == nil || plan.state == nil || plan.state.keyspace != s.layout.keyspace || plan.state.config != s.description.Config || count == 0 || count > MaxDueBatchItems || uint64(offset)+uint64(count) > uint64(len(plan.state.description.Items)) {
		return dueBatchPlan{}, ErrDueBatchInput
	}
	definition := &Definition{
		state: plan.state.definition,
	}
	batch := dueBatchPlan{
		keys:  make([]string, 0, 3+int(count)*3),
		args:  make([]any, 1, 1+int(count)*38),
		items: make([]dueFirePlan, 0, count),
	}
	batch.args[0] = strconv.FormatUint(uint64(count), 10)
	for _, item := range plan.state.description.Items[offset : offset+count] {
		entry, err := s.dueFirePlan(definition, item.Request)
		if err != nil {
			return dueBatchPlan{}, ErrDueBatchInput
		}
		entry.mustFuture = item.MustEndInFuture
		if len(batch.keys) == 0 {
			batch.keys = append(batch.keys, entry.keys[0], entry.keys[3], entry.keys[5])
		}
		batch.keys = append(batch.keys, entry.keys[1], entry.keys[2], entry.keys[4])
		batch.args = append(batch.args, entry.args[:10]...)
		future := "0"
		if item.MustEndInFuture {
			future = "1"
		}
		batch.args = append(batch.args, entry.args[11], entry.args[12], future)
		batch.args = append(batch.args, entry.args[13:]...)
		batch.items = append(batch.items, entry)
	}
	return batch, nil
}

// parseDueBatchReply 业务作用：完整复验共享权威时间、原序项数和逐项因果关系，任何未知字段不能变成部分已知提交证据。
// 参数说明：
// - raw：真实脚本回复，不执行任意对象方法。
// - plan：本次已冻结的有界连续片段。
// 返回：完整成功或含已知拒绝的同序结果；未知形状、消息、时刻或因果关系整体返回零结果。
func parseDueBatchReply(raw any, plan dueBatchPlan) (DueBatchResult, error) {
	fields, ok := raw.([]any)
	if !ok {
		return DueBatchResult{}, ErrDueBatchUnknown
	}
	if len(fields) == 1 && fields[0] == "CLOCK_MISMATCH" {
		result := DueBatchResult{
			Items: make([]DueFireResult, len(plan.items)),
		}
		for index := range result.Items {
			result.Items[index].Code = DueFireClockMismatch
		}
		return result, ErrDueBatchRejected
	}
	if len(fields) != 1+len(plan.items)*2 {
		return DueBatchResult{}, ErrDueBatchUnknown
	}
	nowText, ok := fields[0].(string)
	if !ok || len(nowText) == 0 || len(nowText) > 16 {
		return DueBatchResult{}, ErrDueBatchUnknown
	}
	now, err := runRecordInteger(nowText)
	if err != nil || now <= 0 {
		return DueBatchResult{}, ErrDueBatchUnknown
	}
	result := DueBatchResult{
		RedisNow: now,
		Items:    make([]DueFireResult, 0, len(plan.items)),
	}
	var resultErr error
	for index, entry := range plan.items {
		name, ok := fields[1+index*2].(string)
		if !ok {
			return DueBatchResult{}, ErrDueBatchUnknown
		}
		message, ok := fields[2+index*2].(string)
		if !ok || name != "OK" && message != "" {
			return DueBatchResult{}, ErrDueBatchUnknown
		}
		itemReply := []any{name}
		switch name {
		case "OK":
			itemReply = append(itemReply, nowText, message)
		case "SKIPPED":
			itemReply = append(itemReply, nowText, strconv.FormatInt(entry.request.ProposedNextFireAt, 10))
		case "ADOPTED":
			itemReply = append(itemReply, entry.runID)
		case "NOT_DUE", "NEED_RECOMPUTE":
			itemReply = append(itemReply, nowText)
		}
		item, err := parseDueFireReply(itemReply, entry)
		if err != nil && err != ErrDueFireRejected {
			return DueBatchResult{}, ErrDueBatchUnknown
		}
		if err != nil {
			resultErr = ErrDueBatchRejected
		}
		result.Items = append(result.Items, item)
	}
	return result, resultErr
}

// String 业务作用：默认格式化不自动展开批量Run、消息或时刻。
// 参数说明: 无。
// 返回：固定结果类别，具体事实只能显式读取字段。
func (r DueBatchResult) String() string {
	return "job.DueBatchResult"
}

// GoString 业务作用：详细格式化仍保持批量回执材料不透明。
// 参数说明: 无。
// 返回：固定摘要，不读取或打印内部逐项字段。
func (r DueBatchResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开批量回执或底层身份。
// 参数说明: 无。
// 返回：固定字符串属性，不包含Run、消息或时刻。
func (r DueBatchResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
