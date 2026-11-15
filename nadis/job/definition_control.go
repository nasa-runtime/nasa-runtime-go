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
				"operation", "definition_pause",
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
		state.observeDefinitionControl(description.Revision, code, err)
	}()
	if decision := state.definitionControlBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob definition control capacity recovered",
			"source_id", state.source.id,
			"layout_id", state.id,
			"operation", "definition_pause",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 来源、版本与保护态门禁和原暂停主体处于同一EVAL，检查与写入之间不能插入另一节点的登记。
	raw, commandErr := state.source.client.Eval(
		ctx,
		pauseDefinitionGuard+pauseDefinitionScript,
		[]string{
			indexes.Schedule,
			record.Definition,
		},
		description.Name,
		strconv.FormatInt(description.Revision, 10),
		state.source.qualifier,
		description.Digest,
	).Result()
	if commandErr != nil {
		code, err = 0, ErrDefinitionControlUnknown
	} else {
		code, err = parseDefinitionControlReply(raw)
	}
	completed = true
	return code, err
}

// parseDefinitionControlReply 业务作用：只接受完整的单项管理结局，未知材料不能形成保护态已生效的回执。
// 参数说明：
// - raw：真实EVAL回复，不调用其中任意对象的方法。
// 返回：已知OK成功；已知未执行的拒绝附固定错误；错误形状、类型或名称返回零code与Unknown。
func parseDefinitionControlReply(raw any) (DefinitionControlCode, error) {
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
	if code != ControlApplied {
		return code, ErrDefinitionControlRejected
	}
	return code, nil
}

// observeDefinitionControl 业务作用：记录显式暂停的实际回执与有限故障恢复，未知或拒绝不被日志包装成Handler退出。
// 参数说明：
// - revision：原快照期望的定义修订，使动作回执不被误读为后续定义仍处于暂停态。
// - code：完整封闭动作结局，未知时为0。
// - err：本次动作的固定成功、拒绝或Unknown。
// 返回：锁外组件日志只带本地来源和布局关联；正常未命中不升级错误，不输出任务、摘要或任意错误正文。
func (s *layoutState) observeDefinitionControl(revision int64, code DefinitionControlCode, err error) {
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
			case ControlStateMismatch:
				index, reason, level = 3, "state_mismatch", slog.LevelWarn
			}
		}
		if decision := s.definitionControl[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(),
				level,
				"RedisJob definition pause refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "definition_pause",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.definitionControl {
		if decision := s.definitionControl[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob definition control receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "definition_pause",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob definition paused",
		"source_id", s.source.id,
		"layout_id", s.id,
		"operation", "definition_pause",
		"revision", revision,
	)
}
