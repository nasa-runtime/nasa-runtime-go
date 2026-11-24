package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/protect_native_fanout_cancellation.lua
var protectNativeFanoutCancellationScript string

type nativeFanoutCancellationScope struct {
	run      RunRecordDescription
	total    int64
	due      int64
	observed int64
	budget   int64
	reason   string
}

// protectNativeFanoutCancellation 业务作用：用当前原生普通尝试的到期或协作信号关闭同一桶的新执行权。
// 参数说明：
// - ctx：已占用来源额度的原两槽期限。
// - k：原桶键派生入口。
// - scope：普通尝试的身份、原范围、已核对当前 Redis 时刻、原截止、剩余跨槽间隔和取消原因。
// - pending：实际写入送出后保留未决责任。
// 返回：已确认的保护类别和桶内时刻，或当前持久责任的固定错误。缺席、已结束或其它合同保持原协调入口。
func (s *runtimeProfileState) protectNativeFanoutCancellation(ctx context.Context, k *Keyspace,
	scope nativeFanoutCancellationScope, pending *error,
) (string, int64, error) {
	run := scope.run
	key, keyErr := k.FanoutRoot(run.FanoutID)
	bucket, bucketErr := k.FanoutBucket(run.FanoutID)
	indexes, indexErr := k.Fanout(bucket)
	if keyErr != nil || bucketErr != nil || indexErr != nil {
		return "", 0, ErrFanoutInitialDeliveryInput
	}
	drift := s.description.Config.ClockDriftAllowanceMillis
	keys := []string{key, indexes.Roots, indexes.Completion}
	args := []any{
		run.FanoutID, run.RunID, strconv.FormatInt(int64(run.RootAttempt), 10), run.JobName, strconv.FormatUint(uint64(run.Shard), 10),
		run.Qualifier, strconv.FormatInt(scope.total, 10), run.SnapshotID, strconv.FormatInt(scope.due, 10), strconv.FormatInt(scope.observed, 10),
		strconv.FormatInt(drift, 10), strconv.FormatInt(scope.budget, 10),
	}
	if scope.reason != "WAIT_TIMEOUT" {
		args = append(args, scope.reason)
	}
	if err := layoutCallContext(ctx); err != nil {
		return "", 0, err
	}
	if fanoutControlContextClosed(ctx) {
		return "", 0, ErrFanoutMonitorClosed
	}
	// 各桶按当前创建或提交事实关闭执行权，再由已受保护的原范围完成撤销。
	*pending = ErrFanoutRootWaitingUnknown
	raw, err := s.layout.source.client.Eval(ctx, protectNativeFanoutCancellationScript, keys, args...).Result()
	if err != nil {
		return "", 0, *pending
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		return "", 0, *pending
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "MISSING":
			if scope.reason == "JOB_DELETED" {
				*pending = nil
				return "MISSING", 0, nil
			}
			return "", 0, *pending
		case "COORDINATION":
			*pending = nil
			return "", 0, ErrFanoutTerminalCoordination
		case "STALE", "CONTRACT", "RECORD":
			*pending = nil
			return "", 0, initialDeliveryReadRejection(fields[0])
		default:
			return "", 0, *pending
		}
	}
	code, valid := fields[0].(string)
	now, timeErr := fanoutDueNumber(fields[1])
	if !valid || code != "OK" && code != "ADOPTED" || timeErr != nil || now <= 0 ||
		scope.observed-now > drift || now-scope.observed > scope.budget+drift {
		return "", 0, *pending
	}
	*pending = nil
	return code, now, nil
}

// startNativeFanoutCancellation 业务作用：普通协作信号或删除约束确定后关闭其原生桶，并提交首个有界取消范围。
// 参数说明：
// - ctx：普通和桶动作共用的原期限与来源额度。
// - scope：刚在普通槽确认的同一尝试、范围、时刻和取消原因。
// 返回：首次保护或沿用原保护的类别；缺席和终态交还原协调入口，写入未确认时保留持久责任。
func (s *runtimeProfileState) startNativeFanoutCancellation(ctx context.Context, scope nativeFanoutCancellationScope) (string, error) {
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return "", err
	}
	var pending error
	sent, batchReturned := false, false
	defer func() {
		if pending == nil && sent && !batchReturned {
			pending = ErrFanoutCancelApplyUnknown
		}
		if pending != nil {
			// 执行权可能已部分关闭或首批可能已撤销收件，未决状态先保护受管入口，再由原控制责任核对。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, pending)
		}
	}()
	k := &Keyspace{state: s.layout.keyspace}
	code, observed, err := s.protectNativeFanoutCancellation(ctx, k, scope, &pending)
	if pending != nil {
		return "", ErrRunCancelUnknown
	}
	if err != nil || code != "OK" {
		return code, err
	}
	run := scope.run
	bucket, err := k.FanoutBucket(run.FanoutID)
	if err != nil {
		return "", ErrRunCancelInput
	}
	// 只对本次确定开启的游标发送首批，已有取消采用发起者的原因和当前游标。
	_, err = s.runNativeFanoutCancellation(ctx, FanoutRootRecordDescription{
		Bucket:             bucket,
		FanoutID:           run.FanoutID,
		State:              FanoutRootCancelling,
		RootRunID:          run.RunID,
		RootAttempt:        run.RootAttempt,
		RootJobName:        run.JobName,
		RootScheduleShard:  run.Shard,
		ShardTotal:         int32(scope.total),
		CancelReason:       scope.reason,
		SchedulerQualifier: run.Qualifier,
	}, FanoutRootWatchDescription{
		DueAt:    observed,
		RedisNow: observed,
	}, &sent)
	batchReturned = true
	if err == ErrFanoutCancelApplyUnknown {
		pending = err
		return "", ErrRunCancelUnknown
	}
	if err == ErrFanoutCancelBatchStale {
		return code, nil
	}
	return code, err
}
