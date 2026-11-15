package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

var (
	ErrDefinitionDeletionInput    = errors.New("nadis/job: definition deletion declaration rejected")
	ErrDefinitionDeletionRejected = errors.New("nadis/job: definition deletion refused")
	ErrDefinitionDeletionUnknown  = errors.New("nadis/job: definition deletion outcome unknown")
)

//go:embed lua/job_delete.lua
var deleteDefinitionScript string

type DefinitionDeletionResult struct {
	Code           DefinitionControlCode
	Revision       int64
	RedisNow       int64
	TombstoneUntil int64
}

// Delete 业务作用：以原快照为期望条件建立单调删除fence与tombstone，将定义移出自动调度并标记待收敛责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的显式管理调用。
// - expected：本Layout.ReadDefinition形成的原快照，只提供来源、修订与摘要的CAS条件，不提供管理授权。
// - deletionRevision：不低于原快照修订且在共同精确整数域内的正删除修订。
// - tombstoneRetentionMillis：正保留毫秒，与脚本内同一个Redis权威时刻相加仍须可精确表示。
// 返回：完整OK提供删除修订、Redis权威时刻和保留截止；已知拒绝附固定错误。命令、异常或畸形回复为零结果与Unknown，可能已有删除fence；不强杀Handler或完成存量Run回收。
func (l *Layout) Delete(
	ctx context.Context,
	expected *DefinitionRecord,
	deletionRevision int64,
	tombstoneRetentionMillis int64,
) (result DefinitionDeletionResult, err error) {
	if l == nil || l.state == nil {
		return DefinitionDeletionResult{}, ErrLayout
	}
	// 删除不能凭相同描述跨布局改绑，也不能降低快照修订或把非精确数字带入永久fence。
	if expected == nil || expected.state == nil || expected.state.origin != l.state.keyspace ||
		deletionRevision < expected.state.description.Revision || deletionRevision > MaxPersistentInteger ||
		tombstoneRetentionMillis <= 0 || tombstoneRetentionMillis > MaxPersistentInteger {
		return DefinitionDeletionResult{}, ErrDefinitionDeletionInput
	}
	state := l.state
	description := &expected.state.description
	keyspace := &Keyspace{
		state: state.keyspace,
	}
	indexes, err := keyspace.Shard(description.Shard)
	if err != nil {
		return DefinitionDeletionResult{}, ErrDefinitionDeletionInput
	}
	record, err := keyspace.Job(description.Shard, description.Name)
	if err != nil {
		return DefinitionDeletionResult{}, ErrDefinitionDeletionInput
	}
	// 原共同布局不成立时不能继续落删除fence；真正写入还须在脚本内复验原快照。
	if err := l.Confirm(ctx); err != nil {
		return DefinitionDeletionResult{}, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return DefinitionDeletionResult{}, err
	}
	select {
	case state.source.slots <- struct{}{}:
	default:
		if decision := state.definitionDeletionBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob definition deletion capacity refused",
				"source_id", state.source.id,
				"layout_id", state.id,
				"operation", "definition_delete",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return DefinitionDeletionResult{}, ErrSourceBusy
	}
	// 删除命令、解析与终态日志真实退出前保留容量，等待取消不能丢弃尚在执行的永久副作用责任。
	defer func() {
		<-state.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = DefinitionDeletionResult{}, ErrDefinitionDeletionUnknown
		}
		state.observeDefinitionDeletion(result, err)
	}()
	if decision := state.definitionDeletionBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob definition deletion capacity recovered",
			"source_id", state.source.id,
			"layout_id", state.id,
			"operation", "definition_delete",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	// 来源、期望条件、永久fence和权威时刻界限与删除处于同一EVAL，避免检查之后被新修订穿插。
	raw, commandErr := state.source.client.Eval(
		ctx,
		deleteDefinitionScript,
		[]string{
			indexes.Jobs,
			indexes.Schedule,
			record.Definition,
			indexes.Reaping,
		},
		description.Name,
		strconv.FormatInt(deletionRevision, 10),
		strconv.FormatInt(tombstoneRetentionMillis, 10),
		state.source.qualifier,
		strconv.FormatInt(description.Revision, 10),
		description.Digest,
	).Result()
	if commandErr != nil {
		result, err = DefinitionDeletionResult{}, ErrDefinitionDeletionUnknown
	} else {
		result, err = parseDefinitionDeletionReply(raw, deletionRevision, tombstoneRetentionMillis)
	}
	completed = true
	return result, err
}

// parseDefinitionDeletionReply 业务作用：只交付完整且满足本次删除数字因果关系的回执，不将部分回复当成fence已建立。
// 参数说明：
// - raw：脚本真实回复，不调用其中任意对象方法。
// - revision：本次冻结的删除修订。
// - retention：与权威时刻相加不得超过共同精确整数域的保留毫秒。
// 返回：完整OK附时刻与截止；已知拒绝附固定错误；形状、编码、界限或因果异常为零结果与Unknown。
func parseDefinitionDeletionReply(raw any, revision, retention int64) (DefinitionDeletionResult, error) {
	values, ok := raw.([]any)
	if !ok || len(values) == 0 || len(values) > 2 {
		return DefinitionDeletionResult{}, ErrDefinitionDeletionUnknown
	}
	name, ok := values[0].(string)
	if !ok {
		return DefinitionDeletionResult{}, ErrDefinitionDeletionUnknown
	}
	code, err := ParseDefinitionControlCode(name)
	if err != nil {
		return DefinitionDeletionResult{}, ErrDefinitionDeletionUnknown
	}
	switch code {
	case ControlNotFound, ControlSourceMismatch, ControlDefinitionMismatch, ControlStateMismatch, ControlStorageMismatch:
		if len(values) == 1 {
			return DefinitionDeletionResult{
				Code: code,
			}, ErrDefinitionDeletionRejected
		}
	case ControlApplied, ControlStale:
		if len(values) != 2 {
			break
		}
		text, ok := values[1].(string)
		if !ok {
			break
		}
		value, err := definitionRecordInteger(text, false)
		if err != nil {
			break
		}
		if code == ControlStale {
			if value > revision {
				return DefinitionDeletionResult{
					Code:     code,
					Revision: value,
				}, ErrDefinitionDeletionRejected
			}
			break
		}
		if value <= MaxPersistentInteger-retention {
			return DefinitionDeletionResult{
				Code:           code,
				Revision:       revision,
				RedisNow:       value,
				TombstoneUntil: value + retention,
			}, nil
		}
	}
	return DefinitionDeletionResult{}, ErrDefinitionDeletionUnknown
}

// observeDefinitionDeletion 业务作用：记录删除回执与有限故障恢复，不将删除门禁或回执恢复包装成存量责任已回收。
// 参数说明：
// - result：完整删除回执，未知时为零值。
// - err：固定成功、拒绝或Unknown，不输出任意底层错误。
// 返回：锁外日志仅含本地关联和成功删除修订，正常未命中不升级ERROR，恢复不撤销历史未知事实。
func (s *layoutState) observeDefinitionDeletion(result DefinitionDeletionResult, err error) {
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrDefinitionDeletionRejected {
			switch result.Code {
			case ControlNotFound:
				return
			case ControlSourceMismatch:
				index, reason = 1, "source_mismatch"
			case ControlDefinitionMismatch, ControlStale:
				index, reason, level = 2, "definition_mismatch", slog.LevelWarn
			case ControlStateMismatch:
				index, reason, level = 3, "state_mismatch", slog.LevelWarn
			case ControlStorageMismatch:
				index, reason = 4, "storage_mismatch"
			}
		}
		if decision := s.definitionDeletion[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(),
				level,
				"RedisJob definition deletion refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "definition_delete",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.definitionDeletion {
		if decision := s.definitionDeletion[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob definition deletion receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "definition_delete",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob definition deleted",
		"source_id", s.source.id,
		"layout_id", s.id,
		"operation", "definition_delete",
		"revision", result.Revision,
	)
}
