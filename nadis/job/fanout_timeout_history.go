package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"strings"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/read_completed_native_timeout.lua
var readCompletedNativeTimeoutScript string

// recoverCompletedNativeTimeout 业务作用：把普通事件、完成标记和桶首次保护核对为同一意图后，补登记跨槽公布责任。
// 参数说明：
// - ctx：本页扫描的真实期限。
// - k：原任务所在布局。
// - due：已核对的普通分片与当前时钟。
// - shard：普通完成责任所在的分片键。
// - event：同一普通流中的事件 ID、运行 ID 和完整意图摘要。
// - budget：两槽时钟的共同预算。
// - pending：跨槽确认未知时的保护责任。
// 返回：完整证据才可公布，已清除或不匹配的历史不能重建普通结果。
func (s *runtimeProfileState) recoverCompletedNativeTimeout(ctx context.Context, k *Keyspace, due *RunDueDescription,
	shard ShardKeys, event []string, budget int64, pending *error,
) error {
	client := s.layout.source.client
	key, err := k.Run(due.Shard, event[1])
	if err != nil {
		return err
	}
	fields, err := client.Eval(ctx, readCompletedNativeTimeoutScript, []string{key}, event[0], event[1], event[2], due.Qualifier).StringSlice()
	if err != nil {
		return ErrFanoutInitialDeliveryRead
	}
	if len(fields) == 0 {
		return nil
	}
	if len(fields) != 6 || !canonicalRunID(fields[5]) {
		return ErrFanoutInitialDeliveryRecord
	}
	root, err := k.FanoutRoot(fields[5])
	if err != nil {
		return err
	}
	guard, err := client.HMGet(ctx, root, "nativeAbsentCreationIntent", "nativeAbsentCreationSealedAt").Result()
	if err != nil || len(guard) != 2 {
		return ErrFanoutInitialDeliveryRead
	}
	if guard[1] == nil {
		return nil
	}
	intent, ok := guard[0].(string)
	protected, hasTime := guard[1].(string)
	if !ok || !hasTime {
		return ErrFanoutInitialDeliveryRecord
	}
	payload := strings.Join([]string{event[1], fields[0], fields[1], fields[2], fields[3], fields[4], intent, protected}, "\n")
	member := nativeTimeoutChecksum(due.Qualifier, due.Namespace, due.Shard, payload) + "\n" + payload
	run, proof, err := s.nativeTimeoutPublication(k, due, member)
	if err != nil || run.FanoutID != fields[5] {
		return ErrFanoutInitialDeliveryRecord
	}
	terminal := protectedNativeAbsenceTerminal(run, proof)
	_, args, _, err := s.fanoutRootFinishPacket(k, terminal, budget)
	if err != nil {
		return err
	}
	digest := framedJobDigest(args[12].(string), intent)
	if hex.EncodeToString(digest[:]) != event[2] {
		// 保护摘要或首次封桶时刻与原普通完成意图不符，不能从中性记录推断业务终态。
		return ErrFanoutInitialDeliveryUnsettled
	}
	if fanoutControlContextClosed(ctx) {
		return ErrFanoutRootWatchClosed
	}
	// 先持久保存已经核验的普通证明，避免公布中断后原运行或完成事件到期。
	*pending = ErrFanoutRootWatchUnknown
	if err := client.ZAddNX(ctx, shard.Waiting+nativeTimeoutPublicationSuffix, redis.Z{
		Score:  float64(due.RedisNow),
		Member: member,
	}).Err(); err != nil {
		return *pending
	}
	*pending = nil
	return s.publishNativeTimeout(ctx, k, run, proof, budget, pending)
}
