package partition

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"nasa/nadis"
)

// rebalance.go —— 多节点公平再平衡 + wake 订阅（对照 Rust runtime/rebalance.rs + control.rs::wake_loop）。
//
// 单节点 owns-all 形态下 Start 一次性 claim 全部分区即可；多节点形态下必须按存活节点数把 count
// 个分区**公平分摊**：每节点目标 fair=ceil(count/alive)，欠额抢占未持有分区、超额让出多余分区。
// 心跳 ZADD + 清过期 + 抢/让全部折进 rebalanceOnce（取代旧 heartbeatLoop 的纯宣告心跳）。
//
// 两个驱动：① rebalanceLoop 周期兜底（RebalanceMs）；② wakeLoop 订阅 layout.Wake() 加速通道
//（兄弟让出锁后 pub wake → 本节点立即补一轮抢占，不必等下个周期）。两者都经 rebalanceMu single-flight
// 合并，避免并发心跳/抢锁/重复 ReleaseExcess。

// rebalanceLoop 业务作用: 周期宣告节点存活并按存活节点数协调分区配额。
// 参数说明:
//   - ctx: 后台协调取消信号。
//
// 返回: 取消后结束并归还后台任务责任；单轮 Redis 失败由后续周期重新取得证据。
func (c *PollCoordinator) rebalanceLoop(ctx context.Context) {
	defer c.bgWG.Done()
	period := time.Duration(maxU64(c.cfg.RebalanceMs, 1)) * time.Millisecond
	// 启动立即跑一轮（不等第一个 tick）——保证 Start 后尽快宣告心跳 + 抢到欠额分区。
	c.rebalanceOnce(ctx)
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.rebalanceOnce(ctx)
		}
	}
}

// rebalanceOnce 业务作用: 基于同一次存活证据计算配额，向 coordinator 移交独立持有任期。
// 参数说明:
//   - ctx: 本轮后台协调取消信号。
//
// 返回: 无返回值；证据不足则保留原状，成功抢占通过事件移交 guard。
//
//	① 心跳 ZADD nodes score=now+3*RebalanceMs（now：V2=Redis TIME、V1=墙钟，复用 heartbeatNowMs）；
//	② ZRemRangeByScore(nodes, -inf, now) 清过期成员；
//	③ alive = max(ZCard(nodes), 1)；
//	④ fair = max(ceil(count/alive), 1)；
//	⑤ 欠额（owned<fair）：从 0..count 扫未持有分区 tryLock 抢占（锁互斥保证全集群唯一 owner），
//	   抢到即发 evClaimAcquired（由 onClaimAcquired 建 slot），最多补到 fair；
//	⑥ 超额（owned>fair）：发 evReleaseExcess{n:owned-fair}（**wake 由 onReleaseExcess 在真正
//	   unlock 后发，本函数不发 wake**——否则锁还没释放就唤醒兄弟，抢锁必失败）。
func (c *PollCoordinator) rebalanceOnce(ctx context.Context) {
	// single-flight：周期任务与 wake 任务都会调本函数，拿不到守卫说明已有一轮在跑，本次合并跳过
	// （避免并发心跳/抢锁/重复 ReleaseExcess）。对照 Rust rebalance_lock.try_lock。
	if !c.rebalanceMu.TryLock() {
		return
	}
	defer c.rebalanceMu.Unlock()

	nodesKey := c.layout.Nodes()
	period := time.Duration(maxU64(c.cfg.RebalanceMs, 1)) * time.Millisecond

	// ① 时基：V2 用 Redis TIME（全集群同源），V1 用墙钟（与 Java 混跑）。取时基失败跳过本轮。
	nowMs := c.heartbeatNowMs(ctx)
	if nowMs == 0 {
		return
	}
	score := float64(nowMs) + float64(heartbeatExpireFactor)*float64(period.Milliseconds())

	// ① 心跳 ZADD：宣告本节点存活（score 为过期阈值，3*period 后视为死）。
	if err := c.client.ZAdd(ctx, nodesKey, redis.Z{
		Score:  score,
		Member: c.nodeID,
	}).Err(); err != nil {
		return // 心跳失败：本轮不做配额决策（避免据残缺 alive 误抢/误让）。
	}
	// ② 清过期成员（score <= now 的节点视为死）。
	if err := c.client.ZRemRangeByScore(ctx, nodesKey, "-inf", itoa(nowMs)).Err(); err != nil {
		return
	}
	// ③ alive = 存活节点数（至少 1=本节点）。
	aliveN, err := c.client.ZCard(ctx, nodesKey).Result()
	if err != nil {
		return
	}
	alive := uint32(aliveN)
	if alive < 1 {
		alive = 1
	}

	// ④ fair = ceil(count/alive)（至少 1）。
	fair := ceilDiv(c.count, alive)
	if fair < 1 {
		fair = 1
	}

	owned := c.snapshotClaimed()
	ownedN := uint32(len(owned))

	switch {
	case ownedN < fair:
		// ⑤ 欠额抢占：从 0..count 顺扫未持有分区，tryLock 成功即移交 coordinator 建 slot，
		//    最多补 need 个（锁互斥天然防双持：他人持有的分区 TryLock 返 (nil,nil) 跳过）。
		ownedSet := make(map[uint32]bool, len(owned))
		for _, p := range owned {
			ownedSet[p] = true
		}
		need := fair - ownedN
		acquired := uint32(0)
		for p := uint32(0); p < c.count; p++ {
			if acquired >= need || ctx.Err() != nil {
				break
			}
			if ownedSet[p] {
				continue
			}
			// 节点身份可跨任期存在，锁 holder 必须逐次唯一；迟到释放只能匹配旧任期。
			guard, terr := c.lock.TryLock(ctx, c.layout.LockBusinessKey(p), c.nodeID+":"+randToken())
			if terr != nil {
				continue // 抢锁基础设施错误：跳过该分区，下轮再试。
			}
			if guard == nil {
				continue // 他人持有（兄弟节点）。
			}
			// 在事件移交前登记，停机与发送竞争也不能遗失已经领取的锁。
			c.trackGuard(guard)
			acquired++
			// 不在此预登记 ownerCtx：onClaimAcquired 才是 ownerCtx 的唯一权威写入点（用真实 fence
			// stamp，对齐 Rust——Rust 抢锁后只发 ClaimAcquired、绝不写 owner_ctx）。预登记会制造两个隐患：
			// ①占位 counter=0 与真实 stamp 不符的错误凭据窗口；②本 select 落 bgCtx.Done 或 onClaimAcquired
			// 走 fail-closed 时 ownerCtx 残留泄漏。删除后两者皆无。
			select {
			case c.eventCh <- event{
				kind:  evClaimAcquired,
				p:     p,
				guard: guard,
			}:
			case <-c.bgCtx.Done():
				go releaseGuard(guard)
				return
			}
		}
	case ownedN > fair:
		// ⑥ 超额让出：只把 ReleaseExcess 交 coordinator；**wake 由 onReleaseExcess 在 victim 真正
		//    unlock 后发布**（见 events.go），本函数不发 wake。
		excess := int(ownedN - fair)
		select {
		case c.eventCh <- event{
			kind: evReleaseExcess,
			n:    excess,
		}:
		case <-c.bgCtx.Done():
		}
	}
}

// ceilDiv 业务作用: 计算公平分配时每个节点的最大分区配额。
// 参数说明:
//   - a: 待分配的分区总数。
//   - b: 存活节点数。
//
// 返回: 向上取整的配额；节点数为零时保持分区总数。
func ceilDiv(a, b uint32) uint32 {
	if b == 0 {
		return a
	}
	return (a + b - 1) / b
}

// wakeLoop 业务作用: 接收分区让出通知以加速再平衡，周期协调仍提供无通知时的进展。
// 参数说明:
//   - ctx: 后台协调取消信号。
//
// 返回: 取消后关闭订阅并归还后台任务责任；连接失败时退避重建订阅。
func (c *PollCoordinator) wakeLoop(ctx context.Context) {
	defer c.bgWG.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		// 复用 nadis.Subscribe（内置就绪确认 + 自动重连重放订阅）。建订阅失败退避重建。
		sub, err := nadis.Subscribe(ctx, c.client, c.layout.Wake())
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		msgs := sub.Messages()
		// 内层循环消费消息；msgs 关闭（Close/底层断不可恢复）→ 跳出重建。
	inner:
		for {
			select {
			case <-ctx.Done():
				_ = sub.Close()
				return
			case _, ok := <-msgs:
				if !ok {
					break inner // 订阅通道关闭：重建。
				}
				// 收到 wake：立即补一轮再平衡（single-flight 合并并发轮）。
				c.rebalanceOnce(ctx)
			}
		}
		_ = sub.Close()
	}
}
