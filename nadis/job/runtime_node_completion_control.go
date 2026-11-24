package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
	"time"
)

const maxCompletionTrimBatch = 4096

var (
	ErrCompletionTrimRejected = errors.New("nadis/job: completion trim rejected")
	ErrCompletionTrimUnknown  = errors.New("nadis/job: completion trim outcome unknown")
	errCompletionTrimRead     = errors.New("nadis/job: completion trim marker observation unavailable")
)

//go:embed lua/trim_completion.lua
var trimCompletionScript string

type completionTrimScope struct {
	keys   []string
	role   string
	prefix string
	cursor string
}

// runRuntimeCompletionControl 业务作用：节点就绪后独立接续墓碑索引退出与完成事件保留，空闲流也按周期清理。
// 参数说明：
// - ctx：携带原节点准入和排干责任的工作上下文。
// 返回：正常停止或固定失败，已发送而结果未知时保留原责任。
func (s *runtimeNodeState) runRuntimeCompletionControl(ctx context.Context) error {
	scopes, err := runtimeCompletionTrimScopes(&Keyspace{state: s.profile.layout.keyspace})
	if err != nil {
		return err
	}
	period := time.Duration(s.profile.description.Config.MaxScanIntervalMillis) * time.Millisecond
	return s.runRuntimeSourceControl(ctx, period, "completion_control", func(ctx context.Context) (bool, error) {
		tombstonesComplete, err := s.runRuntimeTombstoneRound(ctx)
		if err != nil {
			return false, err
		}
		streamsComplete, err := s.runRuntimeCompletionTrimRound(ctx, scopes)
		return tombstonesComplete && streamsComplete, err
	})
}

// runtimeCompletionTrimScopes 业务作用：只从原布局派生掌握完成流及保护索引的同槽坐标，游标与节点生命期共存。
// 参数说明：
// - keyspace：已确认的节点私有布局，提供普通分片与 Fanout 桶。
// 返回：各普通分片与各 Fanout 桶的初始位置，布局边界非法则返回原错误。
func runtimeCompletionTrimScopes(keyspace *Keyspace) ([]completionTrimScope, error) {
	layout := keyspace.state.config
	scopes := make([]completionTrimScope, 0, int(layout.ShardCount)+int(layout.FanoutBucketCount))
	for shard := uint32(0); shard < layout.ShardCount; shard++ {
		keys, err := keyspace.Shard(shard)
		if err != nil {
			return nil, err
		}
		scopes = append(scopes, completionTrimScope{
			keys:   []string{keys.Completion, keys.Waiting},
			role:   "ORDINARY",
			prefix: keys.Prefix,
		})
	}
	for bucket := uint32(0); bucket < layout.FanoutBucketCount; bucket++ {
		keys, err := keyspace.Fanout(bucket)
		if err != nil {
			return nil, err
		}
		scopes = append(scopes, completionTrimScope{
			keys:   []string{keys.Completion, keys.Roots, keys.GC},
			role:   "FANOUT",
			prefix: keys.Prefix,
		})
	}
	return scopes, nil
}

// runRuntimeCompletionTrimRound 业务作用：每轮对各原槽只推进一次有界保留，来源繁忙时保留该槽实际进度供续扫。
// 参数说明：
// - ctx：原节点工作责任。
// - scopes：只由本控制循环维护的固定槽及其已确认观察位置。
// 返回：全部坐标有已知结果时为 true；失败交付原固定错误，不丢弃已经确认的其它槽进度。
func (s *runtimeNodeState) runRuntimeCompletionTrimRound(ctx context.Context, scopes []completionTrimScope) (bool, error) {
	complete := true
	for index := range scopes {
		if s.admission.closed() || ctx.Err() != nil {
			return false, ctx.Err()
		}
		switch err := s.profile.trimRuntimeCompletion(ctx, &scopes[index]); err {
		case nil:
		case ErrSourceBusy:
			complete = false
		default:
			return false, err
		}
	}
	return complete && !s.admission.closed(), ctx.Err()
}

// trimRuntimeCompletion 业务作用：在原槽复验到期边界和证据后移除有限事件，只有完整回执才推进进程内观察位置。
// 参数说明：
// - parent：节点工作上下文；原合同、命令、解释与诊断共享同一次分片预算。
// - scope：当前原完成流、同槽保护索引与已确认的观察位置。
// 返回：已确认本轮结果或固定失败；未知写入先保护共同准入并持有来源容量至真实退出。
func (s *runtimeProfileState) trimRuntimeCompletion(parent context.Context, scope *completionTrimScope) (err error) {
	ctx, cancel := context.WithTimeout(parent, MaxLayoutCallTimeout)
	defer cancel()
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			err = errCompletionTrimRead
			if sent {
				err = ErrCompletionTrimUnknown
			}
		}
		if err == ErrCompletionTrimUnknown {
			// 事件可能已退出，不能用重放保护结果；先关闭当前节点的新准入。
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			return errCompletionTrimRead
		}
		return err
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return err
	}
	if fanoutControlContextClosed(ctx) {
		// 只读复验期间可能进入排干，退出前不能发起新的删除命令。
		completed = true
		return ErrRuntimeNodeStopped
	}
	cfg := s.description.Config
	limit := min(cfg.CompletionTrimBatchSize, maxCompletionTrimBatch)
	// 裁剪和证据复验必须在原槽一次完成，发送后未知回执须保留可能已经删除的事实。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, trimCompletionScript, scope.keys, scope.role, scope.prefix,
		strconv.FormatInt(cfg.CompletionRetentionMillis, 10), strconv.FormatInt(cfg.CompletionMaxLen, 10),
		strconv.FormatInt(int64(limit), 10), scope.cursor).Result()
	if commandErr != nil {
		completed = true
		return ErrCompletionTrimUnknown
	}
	removed, cursor, err := parseCompletionTrimReply(raw, limit, scope.cursor)
	if err == nil {
		scope.cursor = cursor
		if removed != 0 {
			jobLogger.Info("RedisJob completion entries retired", "source_id", s.layout.source.id,
				"layout_id", s.layout.id, "operation", "completion_trim", "removed", removed)
		}
	}
	completed = true
	return err
}

// parseCompletionTrimReply 业务作用：只接受本批原上限内的完整结果和有效观察位置，保留畸形回执的未决责任。
// 参数说明：
// - raw：一次同槽命令的实际答复。
// - limit：本批冻结的观察和移除上限。
// - previous：已经用过的续扫位置，非空新位置必须确实前进。
// 返回：实际移除数及已确认位置，或整批固定拒绝或未知。
func parseCompletionTrimReply(raw any, limit int32, previous string) (int64, string, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return 0, "", ErrCompletionTrimUnknown
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "INPUT_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH":
			return 0, "", ErrCompletionTrimRejected
		}
	}
	if len(fields) != 3 || fields[0] != "OK" {
		return 0, "", ErrCompletionTrimUnknown
	}
	count, countOK := fields[1].(string)
	cursor, cursorOK := fields[2].(string)
	if !countOK || count == "" || !cursorOK || cursor != "" && !completionTrimPositionAdvanced(previous, cursor) {
		return 0, "", ErrCompletionTrimUnknown
	}
	removed, err := runRecordInteger(count)
	if err != nil || removed > int64(limit) {
		return 0, "", ErrCompletionTrimUnknown
	}
	return removed, cursor, nil
}

// completionTrimPositionAdvanced 业务作用：只采用向前的规范 Stream 位置，防止损坏回执反复跳回已观察的条目。
// 参数说明：
// - previous：此前已经确认的非负 Stream ID，首次观察为空。
// - cursor：本轮待采用的非空 Stream ID。
// 返回：本轮位置合法且严格晚于非空旧位置时为 true。
func completionTrimPositionAdvanced(previous, cursor string) bool {
	if !manualFireStreamID(cursor) {
		return false
	}
	if previous == "" {
		return true
	}
	oldMillis, oldSequence, _ := strings.Cut(previous, "-")
	millis, sequence, _ := strings.Cut(cursor, "-")
	if len(millis) != len(oldMillis) {
		return len(millis) > len(oldMillis)
	}
	if millis != oldMillis {
		return millis > oldMillis
	}
	if len(sequence) != len(oldSequence) {
		return len(sequence) > len(oldSequence)
	}
	return sequence > oldSequence
}
