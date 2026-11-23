package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/protect_expired_native_fanout_wait.lua
var protectExpiredNativeFanoutWaitScript string

// protectExpiredNativeFanoutWait 业务作用：确认当前桶仍属于已经到期的同一原生普通等待，并持久关闭新分片执行。
// 参数说明：
// - ctx：已占用来源额度的原两槽期限。
// - k：原桶键派生入口。
// - run：原普通等待的身份、快照与尝试。
// - proof：普通槽刚确认的完整等待证据与时刻。
// - due：普通等待的原固定截止。
// - budget：取得普通证据前剩余的最大跨槽间隔。
// - pending：实际写入送出后保留未决责任。
// 返回：本次保护或完整采用的固定类别。桶已终态、缺席或持有其它合同则保留原处理入口。
func (s *runtimeProfileState) protectExpiredNativeFanoutWait(ctx context.Context, k *Keyspace, run RunRecordDescription,
	proof *nativeFanoutWaitingProof, due, budget int64, pending *error,
) (string, error) {
	key, keyErr := k.FanoutRoot(run.FanoutID)
	bucket, bucketErr := k.FanoutBucket(run.FanoutID)
	indexes, indexErr := k.Fanout(bucket)
	if keyErr != nil || bucketErr != nil || indexErr != nil {
		return "", ErrFanoutInitialDeliveryInput
	}
	drift := s.description.Config.ClockDriftAllowanceMillis
	keys := []string{key, indexes.Roots, indexes.Completion}
	args := []any{
		run.FanoutID, run.RunID, strconv.FormatInt(int64(run.RootAttempt), 10), run.JobName, strconv.FormatUint(uint64(run.Shard), 10),
		run.Qualifier, strconv.FormatInt(proof.shardTotal, 10), run.SnapshotID, strconv.FormatInt(due, 10), strconv.FormatInt(proof.ordinaryAt, 10),
		strconv.FormatInt(drift, 10), strconv.FormatInt(budget, 10),
	}
	if err := layoutCallContext(ctx); err != nil {
		return "", err
	}
	if fanoutControlContextClosed(ctx) {
		return "", ErrFanoutMonitorClosed
	}
	// 同一桶用当前原提交事实关闭分片执行权，普通槽和物理取消仍保留各自的当前责任。
	*pending = ErrFanoutRootWaitingUnknown
	raw, err := s.layout.source.client.Eval(ctx, protectExpiredNativeFanoutWaitScript, keys, args...).Result()
	if err != nil {
		return "", *pending
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 2 {
		return "", *pending
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "COORDINATION":
			return "", ErrFanoutTerminalCoordination
		case "STALE", "CONTRACT", "RECORD":
			return "", initialDeliveryReadRejection(fields[0])
		default:
			return "", *pending
		}
	}
	code, valid := fields[0].(string)
	now, timeErr := fanoutDueNumber(fields[1])
	if !valid || code != "OK" && code != "ADOPTED" || timeErr != nil || now <= 0 ||
		proof.ordinaryAt-now > drift || now-proof.ordinaryAt > budget+drift {
		return "", *pending
	}
	*pending = nil
	return code, nil
}
