package partition

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/semaphore"
)

// runtime.go —— PollCoordinator 的运行时装配:构造(New)/启动(Start)/发布(Publish)/停机(Shutdown)
// + 公开管理方法(ResumeParked/DropParked/DlqParked/ParkedID/ForceRepublish/ForceTakeover)。
// 对照 Rust runtime/mod.rs(GroupRuntime::start/publish/shutdown + 各 *_parked 公开方法)。
//
// ─── 形态:多节点公平再平衡(对照 Rust 全功能运行时)──────────────────────────
//
// 本文件实现**多节点形态**:Start 起 5 个后台任务驱动整个集群协作,把 count 个分区按存活节点数
// 公平分摊(fair=ceil(count/alive)),欠额抢占、超额让出,故障节点的分区被兄弟接管。Count=1 时
// fair=count,单节点照常 claim 全部(向后兼容旧单节点测试)。
//
// 5 个后台任务(全部挂 bgCtx,阶段① bgCancel 一并停;入 bgWG):
//   - rebalanceLoop(rebalance.go):周期心跳 ZADD + 清过期 + fair 计算 + 欠额抢/超额让;
//   - wakeLoop(rebalance.go):订阅 layout.Wake(),兄弟让出后加速本节点补抢(周期兜底正确性);
//   - controlLoop(control.go):消费本节点持有分区的 command stream,owner-fenced 执行管理命令;
//   - sweepLoop(sweep.go):周期 XAUTOCLAIM min-idle 收编迟到 `>` 落入死 consumer 的残留 PEL;
//   - autoTrimLoop(autotrim.go):leader-only 周期 XTRIM 裁剪 stream(永不裁 PEL 引用的 entry)。
//
// 心跳折进 rebalanceOnce(不再有独立 heartbeatLoop):ZADD layout.Nodes() member=nodeID
// score=now+3*RebalanceMs;Shutdown 时 ZREM。心跳同时驱动 fair 配额计算(alive 数)。
//
// 无 Drop / 无强杀:全靠 ctx 取消 + bgWG/coordWG 等待 + 锁 lease 兜底(见 loop.go/worker.go 注释)。

// heartbeatExpireFactor 心跳 score 的过期系数(now + factor*period;对齐 Rust 的 3*period)。
const heartbeatExpireFactor = 3

// New 构造一个单节点分区组运行时(尚未启动;调用 Start 才开始消费)。
//
// 参数:
//   - client:go-redis UniversalClient(单机/集群皆可;集群下 layout 自动包 {base} hash-tag);
//   - cfg:PartitionCfg(DefaultGroup/Count 必填;其余零值走 withDefaults);
//   - handlers:(topic,event) → Handler 路由表(此后只读;worker 共享查表)。
//
// 这里只做配置 resolve + 资源初始化(maps/semaphore/eventCh),不碰 Redis(bootstrap/claim 在 Start)。
func New(client redis.UniversalClient, cfg PartitionCfg, handlers map[handlerKey]Handler) (*PollCoordinator, error) {
	// 总开关(对齐 Java partition.enabled;false 时 fail-fast,不构造运行时)。
	if !cfg.Enabled {
		return nil, errConfig("partition.enabled=false,拒绝构造运行时")
	}
	// 校验默认组名(cluster 下作 hash-tag,不得含 `{`/`}`/`:`)。
	if err := validateDefaultGroup(cfg.DefaultGroup); err != nil {
		return nil, err
	}
	if cfg.Count == 0 {
		return nil, errConfig("partition.count 必须 > 0")
	}
	// 填充零值默认(BatchSize/PollTimeoutMs/InflightMax/MaxRedeliver/LockPrefix/Namespace 等)。
	rc := cfg.withDefaults()

	// 单节点形态:整组就是默认组(隔离组 groups 是多 PollCoordinator 的装配关注点,
	// 由更上层为每个 group 各 New 一个;此处只 resolve 本组)。把组级覆盖合并掉(传 nil = 默认组)。
	resolved, count := rc.resolveGroup(nil)

	// 构造本组 KeyLayout(cluster 下包 {base} hash-tag 使同 slot)。
	layout := buildGroupLayout(client, resolved.DefaultGroup, resolved.Profile)

	// nodeID:本节点在 consumer group / 锁 holder / 心跳 ZSET member 的稳定标识。
	nodeID := "node-" + randToken()

	// 复制 handlers(防外部后续改动影响只读表)。
	h := make(map[handlerKey]Handler, len(handlers))
	for k, v := range handlers {
		h[k] = v
	}

	c := &PollCoordinator{
		client:    client,
		lock:      NewRedisLock(client, resolved.LockPrefix),
		layout:    layout,
		count:     count,
		cfg:       resolved,
		nodeID:    nodeID,
		eventCh:   make(chan event, int(count)*2+16),
		budget:    semaphore.NewWeighted(int64(resolved.InflightMax)),
		handlers:  h,
		ownerCtxs: make(map[uint32]ownerCtx),
	}
	return c, nil
}

// Start 启动运行时(多节点公平再平衡):bootstrap fence(V2)→ 起 coordinator + 5 个后台任务。
//
// 序(对照 Rust start):
//  1. started CAS 防重复启动;
//  2. 建两个 ctx——bgCtx(后台任务:5 个 bg loop)与 coordCtx(coordinator drain);
//     停机时**先**取消 bgCtx 停后台(coordinator 仍持锁),**再**取消 coordCtx drain(对照 shutdown 序);
//  3. V2 profile:fencing.bootstrap 注入 fenceMeta(失败 fail-closed 返回 err);
//  4. **先起 coordinator**(保证 eventCh 有消费者),再起 5 个后台任务;
//  5. 5 个后台任务全部 bgWG.Add(1) + 挂 bgCtx:
//     rebalanceLoop / wakeLoop / controlLoop / sweepLoop / autoTrimLoop。
//
// 多节点改造要点:**不再在 Start 里 claim 全部分区**——claim 改由 rebalanceLoop 按 fair 配额抢占
// (启动立即跑一轮 rebalanceOnce → 发 evClaimAcquired)。先起 coordinator 再起 rebalanceLoop,
// 确保 rebalanceOnce 发事件时 eventCh 已有消费者(否则阻塞)。
//
// 注意:worker/recovery 仍挂 context.Background()(在 onClaimAcquired/spawnRecovery 内),**不挂 bgCtx**——
// 两阶段停机阶段① bgCancel 停这 5 个 bg 任务,但 coordinator 仍须 drain 在途批次,worker 必须能跑完并
// 发 WorkFinished;若 worker 挂 bgCtx,阶段① 即杀 worker → drain 空等到 deadline。该修复保留不动。
func (c *PollCoordinator) Start(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return errConfig("partition 组已启动,拒绝重复 Start")
	}

	// 两阶段停机的两个 ctx:bgCtx 先停(后台副作用),coordCtx 后停(coordinator 仍持锁 drain)。
	bgCtx, bgCancel := context.WithCancel(context.Background())
	coordCtx, coordCancel := context.WithCancel(context.Background())
	c.bgCtx = bgCtx
	c.bgCancel = bgCancel
	c.cancel = coordCancel
	c.cancelCh = coordCtx.Done()

	// ── ① V2 fencing bootstrap(profile 驱动;JavaV1 无 fence,fenceMeta 留 nil)──
	if c.cfg.Profile == ProfileRustV2 {
		meta, err := bootstrap(ctx, c.client, c.layout, c.cfg.Namespace, 1)
		if err != nil {
			// fail-closed:fence 未就绪则不启动(已置 started,但未起任何 goroutine,直接返回)。
			return err
		}
		c.fenceMeta = meta
	}

	// ── ② 起 coordinator(必须先于发 claim 事件,确保 eventCh 有消费者)──
	c.coordWG.Add(1)
	go c.coordinatorLoop(coordCtx)

	// ── ③ 起 5 个后台任务(全挂 bgCtx,入 bgWG)──
	// rebalanceLoop 启动即跑一轮 rebalanceOnce(心跳 + fair 抢占),故必须在 coordinator 之后起。
	c.bgWG.Add(5)
	go c.rebalanceLoop(bgCtx) // 公平再平衡 + 心跳(取代旧 heartbeatLoop)
	go c.wakeLoop(bgCtx)      // wake 订阅:加速兄弟接管
	go c.controlLoop(bgCtx)   // 管理命令 control 回路(owner-fenced)
	go c.sweepLoop(bgCtx)     // orphan sweep:收编死 consumer 残留 PEL
	go c.autoTrimLoop(bgCtx)  // leader-only stream auto-trim
	return nil
}

// heartbeatNowMs 心跳/再平衡时基(RustV2=Redis TIME 全集群同源;JavaV1=本机墙钟,与 Java 混跑)。
// 由 rebalanceOnce 复用(心跳 ZADD score + 清过期边界共用此时基)。
// 失败返回 0(调用方跳过本轮)。
func (c *PollCoordinator) heartbeatNowMs(ctx context.Context) uint64 {
	if c.cfg.Profile == ProfileRustV2 {
		ms, err := redisNowMs(ctx, c.client)
		if err != nil {
			return 0
		}
		return ms
	}
	return uint64(time.Now().UnixMilli())
}

// Publish 发布一条消息到指定分区(对照 Rust publish)。
//   - 守门 topic/event 非空(不沿用 Java 静默 null);
//   - 组标准 JSON Envelope → XADD layout.Stream(p) * DATA_FIELD body;
//   - 返回服务端生成的 entry ID。
//
// data 为任意可 JSON 序列化值(已是 json.RawMessage / []byte 时按原文嵌入)。
func (c *PollCoordinator) Publish(ctx context.Context, topic, event string, p uint32, data any) (string, error) {
	if topic == "" || event == "" {
		return "", errConfig("InvalidPublish: topic/event 不得为空(topic=%q event=%q)", topic, event)
	}
	body, err := encodeEnvelope(topic, event, data)
	if err != nil {
		return "", err
	}
	c.pubSeq.Add(1)
	id, err := c.client.XAdd(ctx, &redis.XAddArgs{
		Stream: c.layout.Stream(p),
		ID:     "*",
		Values: map[string]interface{}{dataField: body},
	}).Result()
	if err != nil {
		return "", wrapRedis(err, "XADD 发布失败(分区 %d topic=%s event=%s)", p, topic, event)
	}
	return id, nil
}

// PublishRoundRobin 无路由 key 时全局轮转均摊到各分区(对照 Rust publish_round_robin)。
func (c *PollCoordinator) PublishRoundRobin(ctx context.Context, topic, event string, data any) (string, error) {
	p := uint32(c.rrCounter.Add(1)-1) % c.count
	return c.Publish(ctx, topic, event, p, data)
}

// ClaimedPartitions 诊断:当前本节点持有的分区列表(拷贝)。
func (c *PollCoordinator) ClaimedPartitions() []uint32 { return c.snapshotClaimed() }

// Shutdown 两阶段停机(对照 Rust shutdown 的所有权正确序):
//  1. **先停后台任务**(bgCancel:心跳 + 各 worker/recovery 用的是 bgCtx 派生)并在 deadline 内等
//     bgWG——此期间 coordinator **仍持锁运行、看门狗续租**;
//  2. **再**关 coordinator(cancel + 发 evShutdown):drain 在途批次 → 逐分区 unlock(loop.go
//     drainAndExit),deadline 内等 coordWG;
//  3. 摘心跳 ZREM(剩余 deadline 内,best-effort)。
//
// 全程绝对 deadline(cfg.DrainTimeoutMs);超时即返回,靠锁 lease + 心跳 TTL 兜底,不强杀 goroutine。
func (c *PollCoordinator) Shutdown(ctx context.Context) error {
	if !c.started.Load() {
		return nil // 未启动:幂等。
	}
	deadline := time.Now().Add(time.Duration(c.cfg.DrainTimeoutMs) * time.Millisecond)

	// ── ① 先停后台任务(心跳),等其退出(coordinator 此时仍持锁,管理/心跳副作用在持锁期内收尾)──
	if c.bgCancel != nil {
		c.bgCancel()
	}
	// 注意:worker/recovery 也挂在 bgCtx 上,bgCancel 会一并取消它们——这与 Rust 略有差异
	// (Rust worker 挂 cancel 而非 bg_cancel);但本 Go 实现里 onClaimAcquired 用 c.bgCtx 派生 worker
	// ctx,故 bgCancel 即停 worker。coordinator drainAndExit 仍会 waitChan 等 workerDone,语义自洽:
	// worker 收到 ctx 取消后不发终态、消息留 PEL,由重启/新 owner 收编(at-least-once)。
	waitWG(&c.bgWG, deadline)

	// ── ② 再关 coordinator → drain 在途批次 + 逐分区 unlock ──
	if c.cancel != nil {
		c.cancel()
	}
	done := make(chan struct{})
	// coordinator 可能已因 cancel 退出事件循环——send 失败(走 cancelCh)说明已在 drain。
	select {
	case c.eventCh <- event{kind: evShutdown, done: done}:
		// 等 coordinator drainAndExit 关闭 done(其在 deadline 内逐分区 unlock)。
		waitChanClose(done, deadline)
	case <-c.cancelCh:
		// coordinator 已收到 cancel,自行 drainAndExit;等 coordWG 即可。
	case <-time.After(time.Until(deadline)):
	}
	// 兜底等 coordinator goroutine 真正退出(deadline 内)。
	waitWG(&c.coordWG, deadline)

	// ── ③ 摘心跳 ZREM(剩余 deadline 内 best-effort)──
	if time.Now().Before(deadline) {
		rctx, cancel := context.WithDeadline(context.Background(), deadline)
		_ = c.client.ZRem(rctx, c.layout.Nodes(), c.nodeID).Err()
		cancel()
	}
	return nil
}

// ─────────────────────────────────────────────────────────────────────────
// 公开管理方法(单节点 owner 进程内直调;对照 Rust resume_parked/drop_parked/... )
//
// 流程一律:requireOwnerDirect(构造 owner-fenced 凭据;非 owner / 失锁 → 拒绝)→ disposition.X
//   → 发 evParkResolved(让 coordinator 把 Parked → Recovering 收编 retryable 再 Ready)。
// 跨节点路由(任意节点提交、owner 执行)是多节点 command outbox 形态(P2,见 command.go),
// 本单节点 owner==本节点,直调即可。
// ─────────────────────────────────────────────────────────────────────────

// ResumeParked 恢复 Park 消息回源 stream,并通知 coordinator 恢复消费。
func (c *PollCoordinator) ResumeParked(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := resume(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p)
	return ids, nil
}

// DropParked 放弃 Park 消息(payload 删除,marker 终态 Dropped 留审计),并通知 coordinator 恢复消费。
func (c *PollCoordinator) DropParked(ctx context.Context, p uint32) error {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return err
	}
	if err := dropParked(ctx, c.client, c.layout, p, of); err != nil {
		return err
	}
	c.notifyParkResolved(p)
	return nil
}

// DlqParked 把 Park 消息发布到 DLQ stream,并通知 coordinator 恢复消费。
func (c *PollCoordinator) DlqParked(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := dlqFromParked(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p)
	return ids, nil
}

// ParkedID 查询分区 Park 状态(nil = 未 Park;损坏态返回错误,不误报 None)。
func (c *PollCoordinator) ParkedID(ctx context.Context, p uint32) (*string, error) {
	return parkedID(ctx, c.client, c.layout, p)
}

// ForceRepublish 仅 ResumeIndeterminate 可调(显式接受重复/变序风险),成功后恢复消费。
func (c *PollCoordinator) ForceRepublish(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := forceRepublish(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p)
	return ids, nil
}

// ForceTakeover 强制接管卡死的在途 *Publishing/Dropping(原 op 已死),成功后恢复消费。
func (c *PollCoordinator) ForceTakeover(ctx context.Context, p uint32) ([]string, error) {
	of, err := c.requireOwnerDirect(ctx, p)
	if err != nil {
		return nil, err
	}
	ids, err := forceTakeover(ctx, c.client, c.layout, p, of)
	if err != nil {
		return nil, err
	}
	c.notifyParkResolved(p)
	return ids, nil
}

// notifyParkResolved 向 coordinator 发 evParkResolved(bgCtx 取消时丢弃无害)。
func (c *PollCoordinator) notifyParkResolved(p uint32) {
	select {
	case c.eventCh <- event{kind: evParkResolved, p: p}:
	case <-c.bgCtx.Done():
	}
}

// ─── 小工具 ───

// encodeEnvelope 组标准 JSON Envelope body(data 已是 json.RawMessage/[]byte 时原文嵌入,
// 否则 json.Marshal)。对照 Rust publish 的 serde_json::to_value + to_vec。
func encodeEnvelope(topic, event string, data any) ([]byte, error) {
	env := Envelope{Topic: topic, Event: event}
	switch d := data.(type) {
	case nil:
		// data 省略(omitempty)。
	case json.RawMessage:
		env.Data = d
	case []byte:
		env.Data = json.RawMessage(d)
	default:
		raw, err := json.Marshal(d)
		if err != nil {
			return nil, errCodec("Envelope.data 序列化失败: %v", err)
		}
		env.Data = json.RawMessage(raw)
	}
	body, err := json.Marshal(env)
	if err != nil {
		return nil, errCodec("Envelope 序列化失败: %v", err)
	}
	return body, nil
}

// waitWG 等 WaitGroup 归零,最多到 deadline(超时返回,不强杀)。
func waitWG(wg *sync.WaitGroup, deadline time.Time) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	waitChanClose(done, deadline)
}

// waitChanClose 等 ch 关闭,最多到 deadline。
func waitChanClose(ch chan struct{}, deadline time.Time) {
	d := time.Until(deadline)
	if d < 0 {
		d = 0
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
	case <-t.C:
	}
}
