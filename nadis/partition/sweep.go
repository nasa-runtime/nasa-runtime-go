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

// sweepPartition 业务作用: 按冻结任期票据分页收编过久滞留的 PEL，不沿用后来任期的资格。
// 参数说明:
//   - ctx: 后台扫描取消信号。
//   - ticket: 原始分区、holder 与批次代际。
//   - minIdleMs: 允许收编的最短闲置时间。
//
// 返回: 返回最多 BatchSize 个已收编 ID；取消、票据失效或 I/O 错误停止分页，后续历史记录经恢复屏障续扫。
func (c *PollCoordinator) sweepPartition(ctx context.Context, ticket sweepTicket, minIdleMs uint64) []string {
	stream := c.layout.Stream(ticket.p)
	group := c.layout.Group()
	limit := c.cfgBatch()
	var out []string
	cursor := "0-0"
	for pages := 0; pages < sweepMaxPages; pages++ {
		// 停机/取消即止。
		if ctx.Err() != nil {
			break
		}
		// 每页前校验本节点仍持有该分区（owner_ctx 在失锁/让出/停机时移除）——一旦失去所有权立即停，
		// 不再对它的 PEL 做 XAUTOCLAIM 改 owner/idle（缩窄迟到副作用窗口）。
		if !c.sweepTicketValid(ticket) {
			break
		}
		remaining := limit - len(out)
		ids, next, err := c.client.XAutoClaimJustID(ctx, &redis.XAutoClaimArgs{
			Stream:   stream,
			Group:    group,
			Consumer: c.nodeID,
			MinIdle:  time.Duration(minIdleMs) * time.Millisecond,
			Start:    cursor,
			Count:    int64(remaining),
		}).Result()
		if err != nil {
			break // XAUTOCLAIM 失败/响应异常：本轮中止（非「无孤儿」，下轮再扫）。
		}
		if len(ids) > remaining {
			// 超过请求上限的页面不扩大本地责任，已知部分交后续恢复，不推断本轮扫描完成。
			break
		}
		out = append(out, ids...)
		if len(out) == limit {
			break
		}
		if next == "0-0" || next == "0" {
			break // 扫完。
		}
		cursor = next
	}
	return out
}

// sweepLoop 业务作用: 定期扫描当前空闲任期的孤立消息，并将结果绑定原始任期回灌。
// 参数说明:
//   - ctx: 后台协调取消信号。
//
// 返回: 关闭后结束并归还后台责任；票据失效时不推进该票据的后续扫描或结果发布。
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
			if !c.sweepTicketValid(ti) {
				continue
			}
			reservation := c.sourceBudget.reserve(c.cfgBatch())
			if reservation == nil {
				continue
			}
			ids := c.sweepPartition(ctx, ti, c.cfg.MinIdleMs)
			// 回灌前再确认本节点仍持有（缩窄 XAUTOCLAIM 后→回灌前的窗口；generation 仍由 coordinator 二次校验）。
			if len(ids) > 0 && c.sweepTicketValid(ti) {
				select {
				case c.eventCh <- event{
					kind:        evOrphansClaimed,
					p:           ti.p,
					holder:      ti.holder,
					generation:  ti.generation,
					ids:         ids,
					reservation: reservation,
				}:
					reservation = nil
				case <-ctx.Done():
					reservation.release()
					return
				}
			}
			reservation.release()
		}
	}
}

// snapshotSweepable 业务作用: 提供 coordinator 发布的空闲任期扫描票据副本。
// 参数说明: 无。
// 返回: 返回独立切片；快照只是候选，执行与结果发布前必须再次验证。
func (c *PollCoordinator) snapshotSweepable() []sweepTicket {
	c.sweepableMu.Lock()
	defer c.sweepableMu.Unlock()
	return append([]sweepTicket(nil), c.sweepable...)
}

// sweepTicketValid 业务作用: 同时检查原 holder、本地空闲代际与消费准入，拒绝跨任期沿用扫描资格。
// 参数说明:
//   - ti: 需要复验的冻结票据。
//
// 返回: 仅当前登记与票据完全匹配时返回 true；该本地检查不是 XAUTOCLAIM 的原子远端 fencing。
func (c *PollCoordinator) sweepTicketValid(ti sweepTicket) bool {
	if c.closing.Load() || ti.holder == "" {
		return false
	}
	c.ownerCtxMu.Lock()
	owner, exists := c.ownerCtxs[ti.p]
	c.ownerCtxMu.Unlock()
	if !exists || owner.holder != ti.holder {
		return false
	}
	c.sweepableMu.Lock()
	defer c.sweepableMu.Unlock()
	for _, current := range c.sweepable {
		if current.p == ti.p && current.holder == ti.holder && current.generation == ti.generation {
			return true
		}
	}
	return false
}
