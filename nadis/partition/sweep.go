package partition

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// sweep.go —— 运行期 orphan sweep（对照 Rust runtime/retry.rs::sweep_partition + control.rs::sweep_loop）。
//
// 兜住「旧 owner 丢锁后、其看门狗尚未判定 Lost 前的迟到 `>` 把消息拉进死 consumer PEL」这种一次性
// takeover recovery（recoverPEL，min-idle=0）覆盖不到的残留：周期对本节点持有的 Ready/Backoff 分区
// 做 XAUTOCLAIM min-idle JUSTID 收编，经 evOrphansClaimed 回灌 coordinator（Redis I/O 不在 coordinator
// 主循环上）。min-idle 过滤本方刚拉取的新条目，不误抢。

// sweepMaxPages 单轮单分区 XAUTOCLAIM 页上限（剩余 backlog 下一轮再收；对照 Rust MAX_PAGES=64）。
const sweepMaxPages = 64

// sweepPartition 单分区 orphan 收编：XAUTOCLAIM stream group consumer minIdle "0-0" COUNT n JUSTID
// 游标分页（MAX_PAGES 上限），返回收编到的 claimed ID（对照 Rust sweep_partition）。
// 与 recoverPEL/scanPELOnce 同构，但带 min-idle（只收滞留过久的）。每页前重校验本节点仍持有该分区。
func (c *PollCoordinator) sweepPartition(ctx context.Context, p uint32, minIdleMs uint64) []string {
	stream := c.layout.Stream(p)
	group := c.layout.Group()
	count := int64(c.cfgBatch())
	var out []string
	cursor := "0-0"
	for pages := 0; pages < sweepMaxPages; pages++ {
		// 停机/取消即止。
		if ctx.Err() != nil {
			break
		}
		// 每页前校验本节点仍持有该分区（owner_ctx 在失锁/让出/停机时移除）——一旦失去所有权立即停，
		// 不再对它的 PEL 做 XAUTOCLAIM 改 owner/idle（缩窄迟到副作用窗口）。
		if !c.hasOwnerCtx(p) {
			break
		}
		ids, next, err := c.client.XAutoClaimJustID(ctx, &redis.XAutoClaimArgs{
			Stream:   stream,
			Group:    group,
			Consumer: c.nodeID,
			MinIdle:  time.Duration(minIdleMs) * time.Millisecond,
			Start:    cursor,
			Count:    count,
		}).Result()
		if err != nil {
			break // XAUTOCLAIM 失败/响应异常：本轮中止（非「无孤儿」，下轮再扫）。
		}
		out = append(out, ids...)
		if next == "0-0" || next == "0" {
			break // 扫完。
		}
		cursor = next
	}
	return out
}

// sweepLoop orphan sweep 周期任务（对照 Rust sweep_loop）。
// ticker(max(MinIdleMs,1000ms))；读 c.sweepable 票据（Ready/Backoff + generation）；执行前重校验
// 票据仍有效（仍在 sweepable 同代 + owner_ctx 含 p）；sweepPartition → 非空且仍持有 → 发
// evOrphansClaimed{p,generation,ids}。bgCtx 取消即退出。入 bgWG。
func (c *PollCoordinator) sweepLoop(ctx context.Context) {
	defer c.bgWG.Done()
	interval := time.Duration(maxU64(c.cfg.MinIdleMs, 1000)) * time.Millisecond
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		// 只扫 coordinator 发布的 Ready/Backoff 票据（带 claim generation），不扫全部 claimed——避免对
		// InFlight/Recovering/RetryBackoff/Parked 分区 XAUTOCLAIM 改 PEL owner/idle；收编结果带 generation
		// 回灌，coordinator 换代/换态即作废。
		tickets := c.snapshotSweepable()
		for _, ti := range tickets {
			if ctx.Err() != nil {
				return
			}
			// 执行前重校验票据仍有效：slot 仍在 sweepable 同代（未转 InFlight/Recovering/Parked/换代）
			// 且本节点仍持有（owner_ctx）。否则跳过，不动其 PEL。
			if !c.sweepTicketValid(ti) || !c.hasOwnerCtx(ti.p) {
				continue
			}
			ids := c.sweepPartition(ctx, ti.p, c.cfg.MinIdleMs)
			// 回灌前再确认本节点仍持有（缩窄 XAUTOCLAIM 后→回灌前的窗口；generation 仍由 coordinator 二次校验）。
			if len(ids) > 0 && c.hasOwnerCtx(ti.p) {
				select {
				case c.eventCh <- event{kind: evOrphansClaimed, p: ti.p, generation: ti.generation, ids: ids}:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// snapshotSweepable 拷贝当前 sweep 票据（coordinator loop 周期发布）。
func (c *PollCoordinator) snapshotSweepable() []sweepTicket {
	c.sweepableMu.Lock()
	defer c.sweepableMu.Unlock()
	return append([]sweepTicket(nil), c.sweepable...)
}

// sweepTicketValid 票据是否仍有效：当前 sweepable 中存在同 (p, generation)。
func (c *PollCoordinator) sweepTicketValid(ti sweepTicket) bool {
	c.sweepableMu.Lock()
	defer c.sweepableMu.Unlock()
	for _, t := range c.sweepable {
		if t.p == ti.p && t.generation == ti.generation {
			return true
		}
	}
	return false
}
