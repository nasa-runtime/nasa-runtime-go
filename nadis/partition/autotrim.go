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

// autoTrimLoop 业务作用: 在当前裁剪领导任期内按保留策略清理 Stream 已完成数据。
// 参数说明:
//   - ctx: 后台消费关闭信号。
//
// 返回: 禁用时立即返回；关闭时等待选举循环及其看门狗退出后归还后台责任。
// 选举锁沿用普通锁的释放语义，释放响应未知时由租约到期解除远端占用。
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
	// 后台任务的退出信号必须覆盖选举循环和其普通锁看门狗，外层调用期限只约束等待者。
	defer leader.Shutdown(context.Background())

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

// trimRound 业务作用: 在当前领导任期内按最老 PEL 与保留时间的保守边界裁剪数据。
// 参数说明:
//   - termCtx: 领导任期撤销信号。
//   - bgCtx: 消费后台关闭信号。
//
// 返回: 无返回值；证据不足则跳过对应分区，任一信号取消后不开始下一分区。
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

// oldestPendingID 业务作用: 读取仍承担业务责任的最老消息以保护其正文不被裁剪。
// 参数说明:
//   - ctx: 查询期限。
//   - stream: 物理 Stream 键。
//   - group: 消费组身份。
//
// 返回: 真正空 PEL 返回空字符串；非空返回最老 ID；缺少最老 ID 等异常返回错误，禁止按空 PEL 裁剪。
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

// lesserStreamID 业务作用: 以数值顺序选择更早的 Stream 保留边界。
// 参数说明:
//   - a: 第一条候选消息 ID。
//   - b: 第二条候选消息 ID。
//
// 返回: 可解析候选中的较小 ID；仅一个可解析时返回该值，两者均不可解析时返回 a。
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
