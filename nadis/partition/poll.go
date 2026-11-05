package partition

import (
	"context"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// pollAndDispatch 业务作用：在已预留容量内批量读取多个 Stream，再按物理分区移交执行责任。
// 参数说明：
// - ctx：协调任务的取消信号。
// - slots：当前任期状态表。
// - polled：已分别取得批次与来源额度的分区。
// 返回：无返回值；读取不确定进入恢复，超量或无法绑定的响应进入保护，空轮归还预留。
func (c *PollCoordinator) pollAndDispatch(ctx context.Context, slots map[uint32]*claimSlot, polled []polledSlot) {
	defer func() {
		for _, ps := range polled {
			ps.reservation.release()
		}
	}()
	streams := make([]string, 0, len(polled)*2)
	for _, ps := range polled {
		streams = append(streams, c.layout.Stream(ps.p))
	}
	for range polled {
		streams = append(streams, ">")
	}
	// NOBLOCK：必须 Block=-1。go-redis 对 Block>=0 会发 `BLOCK <ms>`，Block=0(零值)= `BLOCK 0`
	// = **永久阻塞**！只有 Block<0 才省略 BLOCK 选项得到真正的非阻塞 XREADGROUP。
	// （若误用零值，无消息的分区会让 XREADGROUP 永久卡住整个 coordinator goroutine。）
	res, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    c.layout.Group(),
		Consumer: c.nodeID,
		Count:    int64(c.cfgBatch()),
		Streams:  streams,
		Block:    -1,
	}).Result()

	got := make(map[uint32][]record)
	protocolErr := make(map[uint32]bool)
	protected := false

	switch {
	case err == redis.Nil:
		// NOBLOCK 无新消息：正常空轮，不写任何 entries、不判协议错误。
	case err != nil:
		if isRedisIOError(err) {
			// 传输错误：`>` 可能已在服务端执行（消息已进 PEL）→ 全 polled 转 Recovering 收编。
			for _, ps := range polled {
				protocolErr[ps.p] = true
			}
		} else if strings.Contains(err.Error(), "NOGROUP") {
			// NOGROUP 自愈：重建各 polled 分区的 consumer group，下轮重拉。
			for _, ps := range polled {
				_ = c.client.XGroupCreateMkStream(ctx, c.layout.Stream(ps.p), c.layout.Group(), "0").Err()
				releaseSlot(slots[ps.p])
				ps.release()
			}
			return
		} else {
			// 确定性错误：退回 Ready 重试。
			for _, ps := range polled {
				releaseSlot(slots[ps.p])
				ps.release()
			}
			return
		}
	default:
		expected := make(map[uint32]bool, len(polled))
		for _, ps := range polled {
			expected[ps.p] = true
		}
		for _, st := range res {
			p, ok := c.parseStreamKey(st.Stream)
			if !ok || !expected[p] || got[p] != nil || len(st.Messages) > c.cfgBatch() {
				protected = true
				break
			}
			recs := make([]record, 0, len(st.Messages))
			for _, m := range st.Messages {
				if v, ok := m.Values[dataField]; ok {
					if !c.wireBodyWithinBudget(v) {
						protected = true
						break
					}
					recs = append(recs, record{
						id:   m.ID,
						body: asBytes(v),
					})
				} else {
					// data field 缺失 → 空 body tombstone（worker ACK 清 PEL）。
					recs = append(recs, record{
						id:   m.ID,
						body: nil,
					})
				}
			}
			got[p] = recs
			if !c.recordsWithinBudget(recs) {
				protected = true
			}
		}
	}

	backoff := time.Now().Add(time.Duration(maxU64(c.cfg.PollTimeoutMs, 1)) * time.Millisecond)
	for _, ps := range polled {
		p := ps.p
		s, ok := slots[p]
		if !ok {
			ps.release()
			continue
		}
		if protected {
			// 一个合批响应无法安全绑定或超出预留时，不执行其中任何后缀；全部原记录仍留 PEL。
			protectSlot(s)
			ps.release()
			continue
		}
		if protocolErr[p] {
			// 协议错误分区：转 Recovering 经 PEL 收编。
			s.generation++
			s.state = stateRecovering
			c.spawnRecovery(slots, p, s.generation)
			ps.release()
			continue
		}
		recs := got[p]
		if len(recs) > 0 {
			// 有数据：进 InFlight，批次连同 permit 移交 worker（容量 1，必成功）。
			s.generation++
			s.state = stateInFlight
			batch := workBatch{
				generation:    s.generation,
				records:       recs,
				releasePermit: ps.release,
				reservation:   s.reservation.retain(),
			}
			select {
			case s.workCh <- batch:
			default:
				batch.reservation.release()
				// mailbox 未接受记录，但远端已经进入 PEL，须保留本批责任进入重投。
				ids := make([]string, 0, len(recs))
				for _, r := range recs {
					ids = append(ids, r.id)
				}
				s.state = stateRetryBackoff
				s.retryIDs = ids
				s.until = time.Now().Add(500 * time.Millisecond)
				ps.release()
			}
		} else {
			releaseSlot(s)
			// 空轮：冷流 Backoff（permit 立即归还）。
			s.state = stateBackoff
			s.until = backoff
			ps.release()
		}
	}
}

// parseStreamKey 业务作用：将响应 Stream 精确绑定到当前消费组的物理分区。
// 参数说明：
// - key：Redis 响应中的原始 Stream 名称。
// 返回：前缀和分区范围合法时返回编号；溢出、别名或其它来源拒绝。
func (c *PollCoordinator) parseStreamKey(key string) (uint32, bool) {
	prefix := c.layout.Prefix + ":"
	if !strings.HasPrefix(key, prefix) {
		return 0, false
	}
	n, err := parseUint(key[len(prefix):])
	if err != nil || n >= uint64(c.count) || key != c.layout.Stream(uint32(n)) {
		return 0, false
	}
	return uint32(n), true
}
