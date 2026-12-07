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

// recoverCompletedNativeTimeout 业务作用：核对普通完成事件、原尝试的终态和首次封桶证据，为尚未公布的超时补登记跨槽责任。
// 参数说明：
// - ctx：本页扫描的真实期限。
// - k：原任务所在布局。
// - due：已核对的普通分片与当前时钟。
// - shard：普通完成责任所在的分片键。
// - event：同一普通流中的事件 ID、运行 ID，以及完成摘要或原生超时标记。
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
	fields, err := client.Eval(ctx, readCompletedNativeTimeoutScript, []string{key, shard.Completion}, event[0], event[1], event[2], due.Qualifier).StringSlice()
	if err != nil {
		return ErrFanoutInitialDeliveryRead
	}
	if len(fields) == 0 {
		return nil
	}
	native := event[2] == "NATIVE"
	if (!native && len(fields) != 6) || (native && len(fields) != 7) || !canonicalRunID(fields[5]) {
		return ErrFanoutInitialDeliveryRecord
	}
	if native {
		count, err := fanoutDueNumber(fields[2])
		if err != nil || count == 0 {
			return ErrFanoutInitialDeliveryRecord
		}
		if count > int64(s.description.Config.FanoutMaxMembers) {
			// 超过本布局成员上限的原生尝试由原生公布队列接续，不能阻塞同一完成流中后续的共同布局事件。
			return nil
		}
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
	if native {
		// 原生旧事件没有 Go 完成摘要。保留的普通终态与精确事件已同槽验证，首次封桶必须先于该次完成。
		finished, err := fanoutDueNumber(fields[6])
		if err != nil || finished < proof.due || proof.protected-finished > s.description.Config.ClockDriftAllowanceMillis {
			return ErrFanoutInitialDeliveryUnsettled
		}
	} else {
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
