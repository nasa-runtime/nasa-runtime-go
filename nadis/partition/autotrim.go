package partition

import (
	"context"
	"time"

	"nasa/nadis"
)

// autotrim.go —— stream auto-trim（对照 Rust runtime/autotrim.rs；leader-only XTRIM）。
//
// 问题：partition stream 的 ACK 只移 PEL、不删 entry，长跑节点 stream 单调增长 → OOM。
// 解法：leader 每 AutoTrimRateMs（默认禁用，配 60s 常用）对所有分区 stream 跑 XTRIM MINID ~ {保留边界}，
// 保留 DataExpireMs（默认 1h）时间窗。
//
// 为何 leader-only：避免每节点重复 XTRIM（无害但浪费）；leader-local-once + XTRIM 幂等，短暂双主无害。
// 保留边界取 min(时间边界, 本分区 PEL 最老 id)，**永不裁掉仍被 PEL 引用的 entry**（Park/RetryBackoff/
// DLQ-pending 消息可在 PEL 滞留超过 data_expire，纯时间 MINID 会删它们的 entry → 取 payload 失败=丢消息体）。
// AutoTrimRateMs==0 → 禁用。

// autoTrimLoop leader 周期 XTRIM（对照 Rust auto_trim_loop）。
// AutoTrimRateMs==0 直接返回（禁用）；用 nadis.Elect 选主（复刻 Rust 用 DistributedLock 选主，
// 已验证跨语言互斥）；ticker(AutoTrimRateMs) 首跳跳过；每拍 RunIfLeaderCancellable(trimRound)；
// 退出 leader.Shutdown。入 bgWG。
func (c *PollCoordinator) autoTrimLoop(ctx context.Context) {
	defer c.bgWG.Done()
	rate := c.cfg.AutoTrimRateMs
	if rate == 0 {
		return // 禁用：不裁剪（回退旧行为）。
	}
	// leader 选举：全集群仅 leader 跑 XTRIM。leader 锁 key 与分区锁（`:lock:{p}`）区分，用 `:leader`。
	// 复用 nadis.NewLocker（与 Java/Rust 同前缀 DISTRIBUTED-LOCK: → 跨语言互斥）。period 用 RebalanceMs。
	locker := nadis.NewLocker(c.client, c.cfg.LockPrefix)
	period := time.Duration(maxU64(c.cfg.RebalanceMs, 1)) * time.Millisecond
	leader := nadis.Elect(locker, c.layout.Prefix+":leader", period)
	// graceful 停机经下方退出 → leader.Shutdown 干净退位（别的节点立即接任，不必等 lease 过期）。
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		leader.Shutdown(sctx)
		cancel()
	}()

	tick := time.NewTicker(time.Duration(rate) * time.Millisecond)
	defer tick.Stop()
	// 首跳跳过（避免启动即 trim）：ticker 首次触发才跑——Go 的 Ticker 本就不立即触发，等价于 Rust 的
	// 「首 tick 立即完成后丢弃」。直接进循环即可。
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			// 经 RunIfLeaderCancellable 跑整轮 XTRIM（失主即中断本轮）；非 leader 直接跳过。
			leader.RunIfLeaderCancellable(func(tctx context.Context) {
				c.trimRound(tctx, ctx)
			})
		}
	}
}

// trimRound 跑一轮全分区 XTRIM（leader 任内；termCtx=本任期失主信号，bgCtx=停机信号，任一取消即中断本轮）。
func (c *PollCoordinator) trimRound(termCtx, bgCtx context.Context) {
	// 保留边界 = now - DataExpireMs（Redis TIME 毫秒 → MINID `{ms}-0`）。
	now, err := redisNowMs(termCtx, c.client)
	if err != nil {
		return // 取 Redis TIME 失败：跳过本轮。
	}
	timeMinID := itoa(saturatingSub(now, c.cfg.DataExpireMs)) + "-0"
	group := c.layout.Group()
	for p := uint32(0); p < c.count; p++ {
		// 停机或失主：提前中断本轮（XTRIM 幂等，半轮中断无害）。
		if termCtx.Err() != nil || bgCtx.Err() != nil {
			return
		}
		stream := c.layout.Stream(p)
		// 裁剪边界取 min(时间边界, 本分区 PEL 最老 id)，永不裁掉仍被 PEL 引用的 entry。
		minID := timeMinID
		pelOldest, perr := c.oldestPendingID(termCtx, stream, group)
		switch {
		case perr != nil:
			// 取不到 PEL 边界（形态异常）则不裁本分区（宁可不裁，绝不误删）。
			continue
		case pelOldest != "":
			minID = lesserStreamID(timeMinID, pelOldest)
		default:
			// 真·空 PEL：仅时间边界。
		}
		// XTRIM stream MINID ~ minID（~ = 近似裁剪，按宏块整删，低成本）。NOGROUP/不存在 stream 等
		// 非致命：跳过该分区，不中断整轮。
		_ = c.client.XTrimMinIDApprox(termCtx, stream, minID, 0).Err()
	}
}

// oldestPendingID 取消费组 PEL 中最老的 pending 消息 id（XPENDING summary 的 min-id）。
// fail-closed（对照 Rust oldest_pending_id）：count==0（真·空 PEL）返 ("",nil)；count>0 返 (min-id,nil)；
// 形态异常返 err 让调用方保守跳过该分区（绝不退化成纯时间裁剪而误删 PEL 中 Park/DLQ-pending 的 entry）。
func (c *PollCoordinator) oldestPendingID(ctx context.Context, stream, group string) (string, error) {
	summary, err := c.client.XPending(ctx, stream, group).Result()
	if err != nil {
		return "", wrapRedis(err, "XPENDING summary 失败")
	}
	if summary == nil || summary.Count == 0 {
		return "", nil // 真·空 PEL：调用方仅按时间裁剪。
	}
	// count>0：Lower 必为有效最老 id。
	if summary.Lower == "" {
		return "", errProtocol("XPENDING count>0 但 min-id 为空")
	}
	return summary.Lower, nil
}

// lesserStreamID 比较两个 stream id（`ms-seq`），返回**较小**者（数值比较，非字典序——
// "100-0" < "99-0" 字典序会错判）。解析失败的一方视为较大（保守不参与压低边界）。
// 对照 Rust lesser_stream_id。
func lesserStreamID(a, b string) string {
	ams, aseq, aok := parseSID(a)
	bms, bseq, bok := parseSID(b)
	switch {
	case aok && bok:
		if ams < bms || (ams == bms && aseq <= bseq) {
			return a
		}
		return b
	case aok && !bok:
		return a
	case !aok && bok:
		return b
	default:
		return a
	}
}
