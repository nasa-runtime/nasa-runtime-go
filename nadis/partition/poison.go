package partition

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// poison.go —— 毒消息处置(对照 Rust runtime/retry.rs 的 handle_poison / fetch_pel_records /
// javav1_guarded_xack)。retryRedeliver 判出毒子集后调 handlePoison,按 cfg.Poison 策略处置。
//
// 三策略(默认 Park,fail-closed):
//   - PoisonDrop:fenced ACK(V2)/ holds-守门裸 XACK(V1)把 poison 子集清出 PEL,分区继续消费;
//   - PoisonDlq :fenced park 转存(payload 落 quarantine + 源 XACK)+ 立即发 DLQ stream;
//     park 后用稳定 auto:{p}:{park_id} op 续作 dlqFromParked;发布失败回退 Frozen(可经管理 API 续作);
//   - PoisonPark:fenced park 转存并冻结整分区(等管理 resume/drop)。
//
// 所有处置**只作用于传入的 poison 子集**,绝不连坐 retryable(R5 P0)。

// poisonOutcome 毒消息处置结果(对照 Rust PoisonOutcome)。
type poisonOutcome int

const (
	// poisonCleared Drop/Dlq 已把 poison 子集清出 PEL,分区继续消费 retryable。
	poisonCleared poisonOutcome = iota
	// poisonFrozen Park(或 Dlq 发布失败回退)冻结整分区:retryable 留 PEL 待 resume 后由 recovery 收编。
	poisonFrozen
	// poisonRetry 处置未确认(fenced ACK/park 失败):调用方保留全部 ids 下轮重试。
	poisonRetry
)

// handlePoison 处置毒消息**子集**(poisonIDs):Drop=fenced ACK 清 PEL;Dlq=park 转存+发 DLQ;
// Park=park 转存并冻结分区。不设置 slot.state(调用方按 poisonOutcome 决定),仅读取 slot 的
// guard/stamp。对照 Rust handle_poison。
func (c *PollCoordinator) handlePoison(ctx context.Context, s *claimSlot, p uint32, poisonIDs []string) poisonOutcome {
	switch c.cfg.Poison {
	case PoisonDrop:
		// V2:fenced ACK(原子校验 holder+fence+任期);V1:holds-守门裸 XACK(对齐 worker ACK-前复核)。
		if c.dropPoisonAck(ctx, s, p, poisonIDs) {
			return poisonCleared
		}
		// ACK 未确认:保留重试(不回 Ready)。
		return poisonRetry

	case PoisonDlq:
		// Dlq = fenced park 转存(payload 落 quarantine + 源 XACK)+ 立即发 DLQ stream。
		records, err := c.fetchPELRecords(ctx, p, poisonIDs)
		if err != nil {
			return poisonRetry // 取 PEL 原文失败:保留重试(不当已清理)。
		}
		if len(records) == 0 {
			return poisonCleared // 确证已不在 PEL。
		}
		parkID, perr := park(ctx, c.client, c.layout, p, s.guard.LockKey(), s.guard.Holder(), records)
		if perr != nil {
			return poisonRetry // 前置 park 失败:保持重投退避。
		}
		// owner-fenced:用稳定 auto:{p}:{park_id} op(接管方据 auto: 前缀自动续作到终态)。
		autoOp := autoOpID(p, parkID)
		fk, round, nonce := c.fenceFields()
		counter := uint64(0)
		if s.stamp != nil {
			counter = s.stamp.counter
		}
		lease := &ownerLease{
			partition: p, operationID: autoOp, holder: s.guard.Holder(), lockKey: s.guard.LockKey(),
			fenceKey: fk, round: round, nonce: nonce, counter: counter,
		}
		if _, derr := dlqFromParked(ctx, c.client, c.layout, p, lease); derr != nil {
			// 发布失败:已 park,回退冻结(可经管理 API 续作/resume/drop)。
			return poisonFrozen
		}
		return poisonCleared

	default: // PoisonPark(默认,fail-closed)
		records, err := c.fetchPELRecords(ctx, p, poisonIDs)
		if err != nil {
			return poisonRetry
		}
		if len(records) == 0 {
			return poisonCleared // 确证已不在 PEL,无可 Park。
		}
		if _, perr := park(ctx, c.client, c.layout, p, s.guard.LockKey(), s.guard.Holder(), records); perr != nil {
			return poisonRetry // park 失败:保持重投退避。
		}
		return poisonFrozen
	}
}

// dropPoisonAck Drop 策略的 ACK(V2 fenced / V1 holds-守门裸 XACK);返回 true=已确认清出 PEL。
func (c *PollCoordinator) dropPoisonAck(ctx context.Context, s *claimSlot, p uint32, ids []string) bool {
	if c.fenceMeta != nil && s.stamp != nil {
		res, ferr := fencedAck(ctx, c.client, c.layout, c.fenceMeta, s.stamp, s.guard.LockKey(), s.guard.Holder(), ids)
		if ferr != nil || res.rejected {
			return false
		}
		return true
	}
	// V1:裸 XACK 前补 holder 二次校验(非 Held 一律不 ACK)。
	if holdsStatus(ctx, c.client, s.guard.LockKey(), s.guard.Holder()) != holdHeld {
		return false
	}
	return c.client.XAck(ctx, c.layout.Stream(p), c.layout.Group(), ids...).Err() == nil
}

// fetchPELRecords 取回指定 ID 的 entry 原文(对照 Rust fetch_pel_records,改用 XRANGE)。
// XRANGE 只读 stream entry,**不需要 PEL 所有权、不带外递增 delivery count**——此前若用 XCLAIM
// 既要求本节点是 PEL owner(跨 owner 改 PEL 风险),又会把 delivery count +1(污染毒消息判定)。
// fail-closed:Redis 错误上抛(调用方 → poisonRetry);entry 不存在(已 XDEL/trim)= 自然缺席,不算错误。
func (c *PollCoordinator) fetchPELRecords(ctx context.Context, p uint32, ids []string) ([]record, error) {
	stream := c.layout.Stream(p)
	out := make([]record, 0, len(ids))
	for _, id := range ids {
		rows, err := c.client.XRangeN(ctx, stream, id, id, 1).Result()
		if err != nil {
			return nil, wrapRedis(err, "fetchPELRecords XRANGE 失败(分区 %d id=%s)", p, id)
		}
		if len(rows) == 0 {
			continue // entry 不存在(已删/trim):自然缺席。
		}
		// 取 data field 原文(缺 field → 空 body tombstone,park 会按 NOT_IN_PEL 守门,不入此处)。
		if v, ok := rows[0].Values[dataField]; ok {
			out = append(out, record{id: rows[0].ID, body: asBytes(v)})
		} else {
			out = append(out, record{id: rows[0].ID, body: nil})
		}
	}
	return out, nil
}

// 确保 go-redis 被引用(XRangeN 等已用;此声明仅防御未来重构误删 import)。
var _ = redis.Nil
