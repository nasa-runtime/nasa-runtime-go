package partition

import (
	"context"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// poll.go —— 合批 NOBLOCK XREADGROUP + demux（对照 Rust runtime/poll.rs）。

// pollAndDispatch 一条多 stream XREADGROUP NOBLOCK，按分区 demux 派发 worker。
func (c *PollCoordinator) pollAndDispatch(ctx context.Context, slots map[uint32]*claimSlot, polled []polledSlot) {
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
				ps.release()
			}
			return
		} else {
			// 确定性错误：退回 Ready 重试。
			for _, ps := range polled {
				ps.release()
			}
			return
		}
	default:
		for _, st := range res {
			p, ok := c.parseStreamKey(st.Stream)
			if !ok {
				continue
			}
			recs := make([]record, 0, len(st.Messages))
			for _, m := range st.Messages {
				if v, ok := m.Values[dataField]; ok {
					recs = append(recs, record{id: m.ID, body: asBytes(v)})
				} else {
					// data field 缺失 → 空 body tombstone（worker ACK 清 PEL）。
					recs = append(recs, record{id: m.ID, body: nil})
				}
			}
			got[p] = recs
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
			batch := workBatch{generation: s.generation, records: recs, releasePermit: ps.release}
			select {
			case s.workCh <- batch:
			default:
				// mailbox 满/关闭 = 状态机 bug，但消息已进 PEL → 转 RetryBackoff 找回。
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
			// 空轮：冷流 Backoff（permit 立即归还）。
			s.state = stateBackoff
			s.until = backoff
			ps.release()
		}
	}
}

// parseStreamKey 把 stream key 反解分区号（布局：prefix:p）。
func (c *PollCoordinator) parseStreamKey(key string) (uint32, bool) {
	prefix := c.layout.Prefix + ":"
	if !strings.HasPrefix(key, prefix) {
		return 0, false
	}
	n, err := parseUint(key[len(prefix):])
	if err != nil {
		return 0, false
	}
	return uint32(n), true
}

var _ = context.Background
