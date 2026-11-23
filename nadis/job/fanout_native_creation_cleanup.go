package job

import (
	"context"
	"strconv"
)

// cleanupNativeFanoutCreation 业务作用：原生提交前终态已对账后，回收原桶当前范围内的未运行分片和旧占位。
// 参数说明：
// - ctx：同一 GC 轮次的剩余期限。
// - root：本次 GC 到期索引对应的原根投影。
// 返回：已确认的物理删除数及当前游标，或到期、责任或持久事实变化的固定结果。
func (p *RuntimeProfile) cleanupNativeFanoutCreation(ctx context.Context, root FanoutRootRecordDescription) (result FanoutCleanupResult, err error) {
	s := p.state
	if (root.State != FanoutRootFailed && root.State != FanoutRootCancelled) ||
		root.ShardTotal <= 0 || root.ShardTotal > s.description.Config.FanoutMaxMembers ||
		root.CleanupCursor < 0 || root.CleanupCursor > root.ShardTotal {
		return result, ErrFanoutTerminalCoordination
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCleanup(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutCleanupResult{}, ErrFanoutCleanupRead
			if sent {
				err = ErrFanoutCleanupUnknown
			}
		}
		if err == ErrFanoutCleanupUnknown || err == ErrFanoutCleanupUnsettled {
			// 本批可能已删除部分分片。先保护新入口，再保留游标和原责任供协调。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutCleanup(err)
	}()
	result, err = s.runNativeFanoutCreationCleanup(ctx, root, &sent)
	completed = true
	return result, err
}

// runNativeFanoutCreationCleanup 业务作用：刷新原生提交前终态的完成和对账证明，并只发送当前有界删除批。
// 参数说明：
// - ctx：已占用来源额度的原期限。
// - root：冻结初始到期观察和清理游标。
// - sent：一次删除已送出的边界，异常退出后用于保留未决责任。
// 返回：当前批完整回执，或旧游标、未到期、未对账和不能确认的固定结果。
func (s *runtimeProfileState) runNativeFanoutCreationCleanup(ctx context.Context, root FanoutRootRecordDescription, sent *bool) (FanoutCleanupResult, error) {
	var empty FanoutCleanupResult
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return empty, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	terminal, err := s.readNativeFanoutCreationTerminal(ctx, k, &root)
	if err == ErrFanoutRootWatchUnknown {
		return empty, ErrFanoutCleanupUnsettled
	}
	if err != nil {
		return empty, err
	}
	v := terminal.description
	if v.ReconciledAt == 0 {
		return empty, ErrFanoutCleanupNotReconciled
	}
	if v.ReconciledAt != root.ReconciledAt {
		return empty, ErrFanoutCleanupStale
	}
	if v.RedisNow < v.ExpireAt {
		return empty, ErrFanoutCleanupNotDue
	}
	count := min(s.description.Config.FanoutCleanupBatchSize, root.ShardTotal-root.CleanupCursor)
	keys, args, err := s.nativeFanoutCreationCleanupPacket(k, root, terminal, count)
	if err != nil {
		return empty, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return empty, err
	}
	if fanoutControlContextClosed(ctx) {
		return empty, ErrFanoutCleanupClosed
	}
	script := nativeFanoutCreationTerminalScript
	if v.CreationCancelled {
		script = nativeFanoutCreationCancelTerminalScript
	}
	// 普通根的对账只提供原责任定位；删除前在桶内再次核对实际截止、完整事件和最新游标。
	*sent = true
	raw, err := s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if err != nil {
		return empty, ErrFanoutCleanupUnknown
	}
	return parseNativeFanoutCreationCleanup(raw, root, count, v.RedisNow)
}

// nativeFanoutCreationCleanupPacket 业务作用：派生同桶准确删除范围及原分片核对坐标，提交前取消须复验原生占位和缺席位置。
// 参数说明：
// - k：原私有 Keyspace。
// - root：清理前冻结的游标及分片范围。
// - terminal：已经核验的原生提交前终态与普通根对账事实。
// - count：当前有界范围的长度，可能包含从未建立的分片。
// 返回：同槽键和用于复验的固定参数，原物理坐标无法派生时拒绝。
func (s *runtimeProfileState) nativeFanoutCreationCleanupPacket(k *Keyspace, root FanoutRootRecordDescription,
	terminal *FanoutTerminalRecord, count int32,
) ([]string, []any, error) {
	v, proof := terminal.description, terminal.creation
	keys, args, err := s.nativeFanoutCreationTerminalPacket(k, v, "CLEANUP")
	if err != nil {
		return nil, nil, err
	}
	if v.CreationCancelled {
		args = append(args, v.CancelReason)
	}
	args = append(args, strconv.FormatInt(v.FinishedAt, 10), proof.snapshotID, proof.eventID, strconv.FormatInt(proof.built, 10),
		strconv.FormatInt(int64(root.CleanupCursor), 10), strconv.FormatInt(int64(count), 10),
		strconv.FormatInt(v.ReconciledAt, 10), strconv.FormatInt(v.RedisNow, 10))
	if v.CreationCancelled {
		return appendNativeCreationCancelRange(k, v, keys, args)
	}
	indexes, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutCleanupInput
	}
	keys = append(keys, indexes.Receipts, indexes.Ready, indexes.Leases)
	end := root.CleanupCursor + count
	for seq := root.CleanupCursor; seq < end; seq++ {
		shard, shardErr := k.FanoutShard(root.FanoutID, int64(seq))
		execution, executionErr := k.ExecutionKey(root.FanoutID, int64(seq))
		if shardErr != nil || executionErr != nil {
			return nil, nil, ErrFanoutCleanupInput
		}
		keys = append(keys, shard)
		args = append(args, execution)
	}
	if end == root.ShardTotal {
		for seq := int32(0); seq < root.CleanupCursor; seq++ {
			shard, err := k.FanoutShard(root.FanoutID, int64(seq))
			if err != nil {
				return nil, nil, ErrFanoutCleanupInput
			}
			keys = append(keys, shard)
		}
	}
	return keys, args, nil
}

// parseNativeFanoutCreationCleanup 业务作用：区分当前范围经过的空位置和真正删除的分片，保持固定游标与关闭责任。
// 参数说明：
// - raw：实际同槽清理回复。
// - root：冻结待清理的原根及当前游标。
// - count：本批有界位置数，包含干净缺席位置。
// - observed：删除前核对原完成证据的时刻。
// 返回：真实删除数与经过的当前位置，确定拒绝或可能部分写入时保留相应责任。
func parseNativeFanoutCreationCleanup(raw any, root FanoutRootRecordDescription, count int32, observed int64) (FanoutCleanupResult, error) {
	var empty FanoutCleanupResult
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return empty, ErrFanoutCleanupUnknown
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "STALE":
			return empty, ErrFanoutCleanupStale
		case "NOT_DUE":
			return empty, ErrFanoutCleanupNotDue
		case "NOT_RECONCILED":
			return empty, ErrFanoutCleanupNotReconciled
		case "UNSETTLED":
			return empty, ErrFanoutCleanupUnsettled
		case "COORDINATION", "CLOCK_MISMATCH", "INTENT_MISMATCH", "LIMIT", "INDEX_MISMATCH", "STORAGE_MISMATCH":
			return empty, ErrFanoutCleanupRecord
		}
	}
	code, valid := fields[0].(string)
	if !valid || len(fields) != 4 || (code != "OK" && code != "COMPLETED") {
		return empty, ErrFanoutCleanupUnknown
	}
	deleted, deletedErr := fanoutDueNumber(fields[1])
	cursor, cursorErr := fanoutDueNumber(fields[2])
	now, clockErr := fanoutDueNumber(fields[3])
	if deletedErr != nil || cursorErr != nil || clockErr != nil || deleted > int64(count) || cursor != int64(root.CleanupCursor+count) ||
		now < observed || (code == "COMPLETED") != (cursor == int64(root.ShardTotal)) {
		return empty, ErrFanoutCleanupUnknown
	}
	return FanoutCleanupResult{
		Code:       code,
		Deleted:    int32(deleted),
		NextCursor: int32(cursor),
		RedisNow:   now,
	}, nil
}
