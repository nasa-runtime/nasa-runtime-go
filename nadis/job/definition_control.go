package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

var (
	ErrDefinitionControlInput    = errors.New("nadis/job: definition control declaration rejected")
	ErrDefinitionControlRejected = errors.New("nadis/job: definition control refused")
	ErrDefinitionControlUnknown  = errors.New("nadis/job: definition control outcome unknown")
)

//go:embed lua/job_pause.lua
var pauseDefinitionScript string

//go:embed lua/job_resume.lua
var resumeDefinitionScript string

//go:embed lua/job_resolve_conflict.lua
var resolveConflictScript string

type definitionControlAction uint8

const (
	definitionPause definitionControlAction = iota
	definitionResume
	definitionResolveConflict
)

type definitionControlPlan struct {
	action   definitionControlAction
	script   string
	keys     []string
	args     []any
	revision int64
}

// 定义快照只提供期望条件，实际来源、修订、摘要与保护态必须在原暂停主体之前原子复验。
const pauseDefinitionGuard = `
if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'NOT_FOUND'}
end
if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[3] then
    return {'SOURCE_MISMATCH'}
end
if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[2]
        or redis.call('HGET', KEYS[2], 'definitionDigest') ~= ARGV[4] then
    return {'DEFINITION_MISMATCH'}
end
local currentState = redis.call('HGET', KEYS[2], 'state')
if currentState ~= 'DISABLED' and currentState ~= 'ENABLED' and currentState ~= 'PAUSED' then
    -- 普通暂停不能将冲突或删除保护改写为随后可普通恢复的状态。
    return {'STATE_MISMATCH'}
end
`

// 恢复前复验完整期望条件与索引类型，避免可预见的存储拒绝发生在解除保护之后。
const resumeDefinitionGuard = `
if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'NOT_FOUND'}
end
if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[4] then
    return {'SOURCE_MISMATCH'}
end
if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[3]
        or redis.call('HGET', KEYS[2], 'definitionDigest') ~= ARGV[5] then
    return {'DEFINITION_MISMATCH'}
end
local currentState = redis.call('HGET', KEYS[2], 'state')
if currentState ~= 'DISABLED' and currentState ~= 'ENABLED' and currentState ~= 'PAUSED' then
    -- 冲突与删除必须由各自的显式协议处理，普通恢复不能解除这些保护。
    return {'STATE_MISMATCH'}
end
local scheduleType = redis.call('TYPE', KEYS[1]).ok
if scheduleType ~= 'none' and scheduleType ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
if ARGV[2] == '0' and redis.call('ZSCORE', KEYS[1], ARGV[1]) ~= false then
    -- 无自动时刻的定义不能带着既有调度成员重新开放，也不能在此静默删除异常证据。
    return {'STORAGE_MISMATCH'}
end
`

// 显式冲突选择只能释放仍匹配的持久定义，索引可预见的失败必须在解除CONFLICT前拒绝。
const resolveConflictGuard = `
if redis.call('EXISTS', KEYS[2]) == 0 then
    return {'NOT_FOUND'}
end
if redis.call('HGET', KEYS[2], 'schedulerQualifier') ~= ARGV[6] then
    return {'SOURCE_MISMATCH'}
end
if redis.call('HGET', KEYS[2], 'state') ~= 'CONFLICT' then
    return {'STATE_MISMATCH'}
end
if redis.call('HGET', KEYS[2], 'definitionRevision') ~= ARGV[2]
        or redis.call('HGET', KEYS[2], 'definitionDigest') ~= ARGV[3] then
    return {'STALE'}
end
local scheduleType = redis.call('TYPE', KEYS[1]).ok
if scheduleType ~= 'none' and scheduleType ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
if ARGV[5] == '0' and redis.call('ZSCORE', KEYS[1], ARGV[1]) ~= false then
    return {'STORAGE_MISMATCH'}
end
`

// Pause 业务作用：以原只读快照的修订与摘要为期望条件暂停定义的新自动触发，同时保留已取得的attempt责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的显式管理调用。
// - expected：本Layout.ReadDefinition形成的原快照，仅作为CAS前提；管理权限来自宿主对Layout与来源的显式接线。
// 返回：完整OK表示定义为PAUSED且已移出schedule；明确拒绝返回已知code与ErrDefinitionControlRejected。命令或异常为零code与Unknown，可能已经进入PAUSED；不取消、结束或释放任何Handler、租约或外部责任。
func (l *Layout) Pause(ctx context.Context, expected *DefinitionRecord) (code DefinitionControlCode, err error) {
	if l == nil || l.state == nil {
		return 0, ErrLayout
	}
	// 公开描述或相同字段不能替代原布局的私有快照身份，防止跨source、namespace或布局改绑动作。
	if expected == nil || expected.state == nil || expected.state.origin != l.state.keyspace {
		return 0, ErrDefinitionControlInput
	}
	state := l.state
	description := &expected.state.description
	keyspace := &Keyspace{
		state: state.keyspace,
	}
	indexes, err := keyspace.Shard(description.Shard)
	if err != nil {
		return 0, ErrDefinitionControlInput
	}
	record, err := keyspace.Job(description.Shard, description.Name)
	if err != nil {
		return 0, ErrDefinitionControlInput
	}
	return l.executeDefinitionControl(ctx, definitionControlPlan{
		action: definitionPause,
		script: pauseDefinitionGuard + pauseDefinitionScript,
		keys: []string{
			indexes.Schedule,
			record.Definition,
		},
		args: []any{
			description.Name,
			strconv.FormatInt(description.Revision, 10),
			state.source.qualifier,
			description.Digest,
		},
		revision: description.Revision,
	})
}

// Resume 业务作用：以原不可变声明的修订与摘要恢复新触发资格，并原子设置宿主明确选择的下一逻辑时刻。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的显式管理调用。
// - definition：本Layout.Keyspace形成的原声明，提供期望修订与摘要；管理权限仍由宿主确认。
// - nextFireAt：手工和定向必须为0，自动调度为共同精确整数域内的正毫秒，Cron还须匹配原计划。
// 返回：完整OK表示该修订已为ENABLED且下一时刻已设置；来源、版本、保护态或索引门禁拒绝不写入。命令或异常为零code与Unknown，可能已有写入；不证明旧Handler已退出或新attempt已经执行。
func (l *Layout) Resume(
	ctx context.Context,
	definition *Definition,
	nextFireAt int64,
) (DefinitionControlCode, error) {
	if l == nil || l.state == nil {
		return 0, ErrLayout
	}
	// 完整声明与登记使用相同的私有来源和调度语义，不能用只读核心快照推断Cron或契约。
	registration, err := l.state.registrationPlan(definition, nextFireAt)
	if err != nil {
		return 0, ErrDefinitionControlInput
	}
	description := &definition.state.description
	return l.executeDefinitionControl(ctx, definitionControlPlan{
		action: definitionResume,
		script: resumeDefinitionGuard + resumeDefinitionScript,
		keys: []string{
			registration.keys[1],
			registration.keys[2],
		},
		args: []any{
			description.Name,
			strconv.FormatInt(nextFireAt, 10),
			strconv.FormatInt(description.DefinitionRevision, 10),
			description.Qualifier,
			description.DefinitionDigest,
		},
		revision: description.DefinitionRevision,
	})
}

// ResolveConflict 业务作用：由宿主显式选择仍与持久定义一致的原声明，解除当前CONFLICT并设置新的触发基准。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的显式管理调用。
// - definition：本Layout.Keyspace的原完整声明；只有修订与摘要都匹配当前持久定义才可选择，不能用竞争声明覆盖它。
// - nextFireAt：解除后的明确时刻，手工和定向为0，自动为共同精确域内正毫秒，Cron须匹配原计划。
// 返回：完整OK表示当前CONFLICT已按所选声明变为ENABLED；STALE表示选择已过期，保护态保持。其它已知拒绝附固定错误，命令或异常为零code与Unknown，可能已开放；不证明Handler退出或外部作用完成。
func (l *Layout) ResolveConflict(
	ctx context.Context,
	definition *Definition,
	nextFireAt int64,
) (DefinitionControlCode, error) {
	if l == nil || l.state == nil {
		return 0, ErrLayout
	}
	// 冲突选择仍须满足原声明来源和调度计划，显式管理不能把错误的时刻或契约带入开放路径。
	registration, err := l.state.registrationPlan(definition, nextFireAt)
	if err != nil {
		return 0, ErrDefinitionControlInput
	}
	description := &definition.state.description
	return l.executeDefinitionControl(ctx, definitionControlPlan{
		action: definitionResolveConflict,
		script: resolveConflictGuard + resolveConflictScript,
		keys: []string{
			registration.keys[1],
			registration.keys[2],
		},
		args: []any{
			description.Name,
			strconv.FormatInt(description.DefinitionRevision, 10),
			description.DefinitionDigest,
			"ENABLED",
			strconv.FormatInt(nextFireAt, 10),
			description.Qualifier,
		},
		revision: description.DefinitionRevision,
	})
}

// executeDefinitionControl 业务作用：在既有来源内执行冻结管理计划，容量责任覆盖命令、解释与终态日志的真实退出。
// 参数说明：
// - ctx：显式管理调用期限，不用等待取消替代底层退出。
// - plan：私有入口完成语义校验的固定脚本、同slot键及期望修订。
// 返回：完整已知回执或固定拒绝；异常与不可解释回复为Unknown，不推断没有副作用。
func (l *Layout) executeDefinitionControl(
	ctx context.Context,
	plan definitionControlPlan,
) (code DefinitionControlCode, err error) {
	state := l.state
	operation := "definition_pause"
	if plan.action == definitionResume {
		operation = "definition_resume"
	} else if plan.action == definitionResolveConflict {
		operation = "definition_resolve_conflict"
	}
	// 既有共同布局不成立时不能继续管理定义；确认不是租约，真正写入仍在脚本内复验版本与来源。
	if err := l.Confirm(ctx); err != nil {
		return 0, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return 0, err
	}
	select {
	case state.source.slots <- struct{}{}:
	default:
		if decision := state.definitionControlBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob definition control capacity refused",
				"source_id", state.source.id,
				"layout_id", state.id,
				"operation", operation,
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return 0, ErrSourceBusy
	}
	// 容量覆盖动作、解释与终态日志的真实退出，不以等待取消或收到部分回复代替完成。
	defer func() {
		<-state.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			code, err = 0, ErrDefinitionControlUnknown
		}
		state.observeDefinitionControl(plan.action, plan.revision, code, err)
	}()
	if decision := state.definitionControlBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob definition control capacity recovered",
			"source_id", state.source.id,
			"layout_id", state.id,
			"operation", operation,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 来源、版本与保护态门禁和原动作主体处于同一EVAL，检查与写入之间不能插入另一节点的登记。
	raw, commandErr := state.source.client.Eval(
		ctx,
		plan.script,
		plan.keys,
		plan.args...,
	).Result()
	if commandErr != nil {
		code, err = 0, ErrDefinitionControlUnknown
	} else {
		code, err = parseDefinitionControlReply(raw, plan.action)
	}
	completed = true
	return code, err
}

// parseDefinitionControlReply 业务作用：只接受完整的单项管理结局，未知材料不能形成保护态已生效的回执。
// 参数说明：
// - raw：真实EVAL回复，不调用其中任意对象的方法。
// - action：本次私有动作类别，禁止把其它动作专属结局作为本次回执。
// 返回：已知OK成功；已知未执行的拒绝附固定错误；错误形状、类型或名称返回零code与Unknown。
func parseDefinitionControlReply(raw any, action definitionControlAction) (DefinitionControlCode, error) {
	values, ok := raw.([]any)
	if !ok || len(values) != 1 {
		return 0, ErrDefinitionControlUnknown
	}
	text, ok := values[0].(string)
	if !ok {
		return 0, ErrDefinitionControlUnknown
	}
	code, err := ParseDefinitionControlCode(text)
	if err != nil {
		return 0, ErrDefinitionControlUnknown
	}
	if code == ControlStorageMismatch && action == definitionPause {
		return 0, ErrDefinitionControlUnknown
	}
	if code == ControlStale && action != definitionResolveConflict {
		return 0, ErrDefinitionControlUnknown
	}
	if code == ControlDefinitionMismatch && action == definitionResolveConflict {
		return 0, ErrDefinitionControlUnknown
	}
	if code != ControlApplied {
		return code, ErrDefinitionControlRejected
	}
	return code, nil
}

// observeDefinitionControl 业务作用：分别记录显式定义管理的实际回执与有限故障恢复，不将回执包装成Handler退出。
// 参数说明：
// - action：私有封闭动作类别，隔离各动作的故障与恢复门禁。
// - revision：原声明或快照期望修订，使动作回执不被误读为后续定义仍保持该状态。
// - code：完整封闭动作结局，未知时为0。
// - err：本次动作的固定成功、拒绝或Unknown。
// 返回：锁外组件日志只带本地来源和布局关联；正常未命中不升级错误，不输出任务、摘要或任意错误正文。
func (s *layoutState) observeDefinitionControl(
	action definitionControlAction,
	revision int64,
	code DefinitionControlCode,
	err error,
) {
	operation, success := "definition_pause", "RedisJob definition paused"
	if action == definitionResume {
		operation, success = "definition_resume", "RedisJob definition resumed"
	} else if action == definitionResolveConflict {
		operation, success = "definition_resolve_conflict", "RedisJob definition conflict resolved"
	}
	gates := &s.definitionControl[action]
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrDefinitionControlRejected {
			switch code {
			case ControlNotFound:
				return
			case ControlSourceMismatch:
				index, reason = 1, "source_mismatch"
			case ControlDefinitionMismatch:
				index, reason, level = 2, "definition_mismatch", slog.LevelWarn
			case ControlStale:
				index, reason, level = 2, "stale", slog.LevelWarn
			case ControlStateMismatch:
				index, reason, level = 3, "state_mismatch", slog.LevelWarn
			case ControlStorageMismatch:
				index, reason = 4, "storage_mismatch"
			}
		}
		if decision := gates[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(),
				level,
				"RedisJob definition control refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", operation,
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob definition control receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", operation,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		success,
		"source_id", s.source.id,
		"layout_id", s.id,
		"operation", operation,
		"revision", revision,
	)
}
