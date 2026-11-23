package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"
)

//go:embed lua/advance_native_fanout_cancellation.lua
var advanceNativeFanoutCancellationScript string

//go:embed lua/advance_native_fanout_creation_cancel.lua
var advanceNativeFanoutCreationCancelTemplate string

//go:embed lua/read_uncommitted_fanout_cancel_shards.lua
var readUncommittedFanoutCancelShardsScript string

var advanceNativeFanoutCreationCancelScript = strings.Replace(advanceNativeFanoutCreationCancelTemplate,
	"-- UNCOMMITTED_CANCEL_SHARDS", readUncommittedFanoutCancelShardsScript, 1)

// sweepNativeFanoutCancellation 业务作用：按原生根关闭后的当前游标执行一个到期批次，保留其它取消合同。
// 参数说明：
// - ctx：当前根看门的剩余期限。
// - layout：当前根所属的原私有布局。
// - watched：已经核对的关闭状态、原身份及确切到期位置。
// - result：本轮已确认的取消与陈旧结果累计。
// 返回：已处置当前责任时为真；独立取消合同由其自身流程推进，未决时返回固定错误。
func (s *fanoutMonitorState) sweepNativeFanoutCancellation(ctx context.Context, layout *Layout, watched FanoutRootWatchDescription,
	result *FanoutRootSweepResult,
) (bool, error) {
	root, err := layout.ReadFanoutRoot(ctx, watched.FanoutID)
	if err != nil {
		return false, err
	}
	if root == nil {
		result.Stale++
		return true, nil
	}
	v := *root.description
	if v.State != FanoutRootCancelling || v.RootRunID != watched.RootRunID || v.RootAttempt != watched.RootAttempt ||
		v.RootJobName != watched.RootJobName || v.RootScheduleShard != watched.RootScheduleShard || v.CancelReason != watched.CancelReason {
		result.Stale++
		return true, nil
	}
	finished, err := s.profile.advanceNativeFanoutCancellation(ctx, v, watched)
	switch err {
	case nil:
		result.NativeCancellationBatches++
		if finished {
			result.NativeCancellationsCompleted++
		}
		return true, nil
	case ErrFanoutCancelBatchStale:
		result.Stale++
		return true, nil
	case ErrFanoutTerminalCoordination:
		return false, nil
	default:
		return false, err
	}
}

// advanceNativeFanoutCancellation 业务作用：持有来源额度，用同一原预算对当前关闭根确认并执行一批取消。
// 参数说明：
// - ctx：两个同槽操作共用的有效期限。
// - root：当前原生已关闭根与待取消范围。
// - watched：当前看门事实。
// 返回：完整结束时为真，活动 owner 或剩余分片的批次返回假，未知结果封闭后续新动作。
func (p *RuntimeProfile) advanceNativeFanoutCancellation(ctx context.Context, root FanoutRootRecordDescription,
	watched FanoutRootWatchDescription,
) (finished bool, err error) {
	s := p.state
	if root.ShardTotal <= 0 || root.ShardTotal > s.description.Config.FanoutMaxMembers ||
		root.CancelCursor < 0 || root.CancelCursor > root.ShardTotal {
		return false, ErrFanoutTerminalCoordination
	}
	if err := layoutCallContext(ctx); err != nil {
		return false, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return false, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			finished, err = false, ErrFanoutCancelBatchRead
			if sent {
				err = ErrFanoutCancelApplyUnknown
			}
		}
		if err == ErrFanoutCancelApplyUnknown {
			// 部分取消可能已改变收件或协作信号；保护受管入口，避免重复发起新取消范围。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	finished, err = s.runNativeFanoutCancellation(ctx, root, watched, &sent)
	completed = true
	return finished, err
}

// runNativeFanoutCancellation 业务作用：先读本批当前目标，再在同一桶复验其 inbox 和精确取消游标。
// 参数说明：
// - ctx：已持有来源额度的原期限。
// - root：关闭根的原身份、游标和完整物理范围。
// - watched：本轮确切的看门分数和 Redis 时刻。
// - sent：写入开始后的可能持久责任。
// 返回：一批已确认进度，或持久身份、游标或权限已经变化的固定结果。
func (s *runtimeProfileState) runNativeFanoutCancellation(ctx context.Context, root FanoutRootRecordDescription,
	watched FanoutRootWatchDescription, sent *bool,
) (bool, error) {
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return false, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	config := s.description.Config
	count := min(config.FanoutCleanupBatchSize, root.ShardTotal-root.CancelCursor)
	keys, args, err := s.nativeFanoutCancellationPacket(k, root, watched, count)
	if err != nil {
		return false, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return false, err
	}
	raw, err := s.layout.source.client.Eval(ctx, advanceNativeFanoutCancellationScript, keys, args...).Result()
	if ctx.Err() != nil {
		return false, ErrLayoutContext
	}
	if err != nil {
		return false, ErrFanoutCancelBatchRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return false, ErrFanoutCancelBatchRecord
	}
	script := advanceNativeFanoutCancellationScript
	if len(fields) == 1 {
		if fields[0] != "UNCOMMITTED" {
			return false, nativeFanoutCancellationRefusal(fields[0], ErrFanoutCancelBatchRecord)
		}
		// 未提交取消没有发布收件的资格，同桶只复验初始物理记录和未建位置。
		script = advanceNativeFanoutCreationCancelScript
	} else {
		if len(fields) != 2 || fields[0] != "TARGETS" {
			return false, ErrFanoutCancelBatchRecord
		}
		targets, ok := fields[1].([]any)
		if !ok || len(targets) != int(count) {
			return false, ErrFanoutCancelBatchRecord
		}
		args[15] = "APPLY"
		for _, value := range targets {
			target, ok := value.(string)
			if !ok {
				return false, ErrFanoutCancelBatchRecord
			}
			inbox := keys[0]
			if target != "" {
				inbox, err = k.FanoutInbox(root.FanoutID, target)
				if err != nil {
					return false, ErrFanoutCancelBatchRecord
				}
			}
			keys = append(keys, inbox)
			args = append(args, target)
		}
	}
	if err := layoutCallContext(ctx); err != nil {
		return false, err
	}
	if fanoutControlContextClosed(ctx) {
		return false, ErrFanoutMonitorClosed
	}
	// 目标只用于派生明确的同桶 inbox；删除前再次核对持久归属、实际消息和当前 owner。
	*sent = true
	raw, err = s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if err != nil {
		return false, ErrFanoutCancelApplyUnknown
	}
	return parseNativeFanoutCancellation(raw, root, count, watched.RedisNow, config.FanoutRetentionMillis)
}

// nativeFanoutCancellationPacket 业务作用：派生一个原桶的根、各分片和持久索引，用于当前实际聚合及取消复验。
// 参数说明：
// - k：原私有 Keyspace。
// - root：原生已关闭根的同一身份和取消游标。
// - watched：原看门截止及观察时刻。
// - count：本次取消范围数。
// 返回：同槽键与参数，无法派生稳定分片或执行身份时拒绝调用。
func (s *runtimeProfileState) nativeFanoutCancellationPacket(k *Keyspace, root FanoutRootRecordDescription,
	watched FanoutRootWatchDescription, count int32,
) ([]string, []any, error) {
	rootKey, rootErr := k.FanoutRoot(root.FanoutID)
	indexes, indexErr := k.Fanout(root.Bucket)
	if rootErr != nil || indexErr != nil {
		return nil, nil, ErrFanoutCancelBatchRecord
	}
	keys := []string{rootKey, indexes.Roots, indexes.Completion, indexes.GC, indexes.Receipts, indexes.Ready, indexes.Leases}
	config := s.description.Config
	args := []any{
		root.FanoutID, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10), root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10), root.SchedulerQualifier,
		strconv.FormatInt(int64(root.ShardTotal), 10), strconv.FormatInt(int64(root.CancelCursor), 10), strconv.FormatInt(int64(count), 10),
		root.CancelReason, strconv.FormatInt(watched.DueAt, 10), strconv.FormatInt(watched.RedisNow, 10),
		strconv.FormatInt(config.FanoutRetentionMillis, 10), strconv.FormatInt(config.MinScanIntervalMillis, 10), fanoutInboxGroup, "OBSERVE",
	}
	runs := make([]any, 0, root.ShardTotal)
	for seq := int64(0); seq < int64(root.ShardTotal); seq++ {
		key, keyErr := k.FanoutShard(root.FanoutID, seq)
		execution, executionErr := k.ExecutionKey(root.FanoutID, seq)
		run, runErr := ShardRunID(root.FanoutID, seq)
		if keyErr != nil || executionErr != nil || runErr != nil {
			return nil, nil, ErrFanoutCancelBatchRecord
		}
		keys = append(keys, key)
		args = append(args, execution)
		runs = append(runs, run)
	}
	return keys, append(args, runs...), nil
}

// nativeFanoutCancellationRefusal 业务作用：保留当前取消权威变化、其它合同和未决写入各自的失败语义。
// 参数说明：
// - raw：原同槽脚本的单字段拒绝。
// - unknown：当前只读或已送达动作的缺省错误。
// 返回：固定业务错误，未知线值不作为已确认。
func nativeFanoutCancellationRefusal(raw any, unknown error) error {
	switch raw {
	case "STALE":
		return ErrFanoutCancelBatchStale
	case "CONTRACT":
		return ErrFanoutTerminalCoordination
	case "UNSETTLED":
		return ErrFanoutCancelApplyUnknown
	case "RECORD":
		return ErrFanoutCancelBatchRecord
	default:
		return unknown
	}
}

// parseNativeFanoutCancellation 业务作用：只确认范围、真实时刻及状态一致的原生取消回执。
// 参数说明：
// - raw：当前桶的一次写入响应。
// - root：写入前的原根身份和精确范围起点。
// - count：当前取消窗口上限。
// - observed：本轮原时钟观察。
// - retention：根终态保留毫秒。
// 返回：全部关闭或继续协调的确认；畸形回执保留未决。
func parseNativeFanoutCancellation(raw any, root FanoutRootRecordDescription, count int32, observed, retention int64) (bool, error) {
	fields, ok := raw.([]any)
	if ok && len(fields) == 1 {
		return false, nativeFanoutCancellationRefusal(fields[0], ErrFanoutCancelApplyUnknown)
	}
	if !ok || len(fields) != 7 || fields[0] != "OK" {
		return false, ErrFanoutCancelApplyUnknown
	}
	var values [5]int64
	for i := range values {
		value, err := fanoutDueNumber(fields[i+2])
		if err != nil {
			return false, ErrFanoutCancelApplyUnknown
		}
		values[i] = value
	}
	next, expiry, cancelled, signals, now := values[0], values[1], values[2], values[3], values[4]
	end := int64(root.CancelCursor + count)
	if now < observed || cancelled > int64(count) || signals > int64(count)-cancelled {
		return false, ErrFanoutCancelApplyUnknown
	}
	switch fields[1] {
	case "CANCELLING":
		if expiry == 0 && (end < int64(root.ShardTotal) && next == end || end == int64(root.ShardTotal) && next == 0) {
			return false, nil
		}
	case "CANCELLED":
		if next == end && next == int64(root.ShardTotal) && expiry-now == retention {
			return true, nil
		}
	}
	return false, ErrFanoutCancelApplyUnknown
}
