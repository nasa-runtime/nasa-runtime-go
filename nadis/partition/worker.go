package partition

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// ackRetry ACK 重试次数(对照 Rust ACK_RETRY)。XACK/fenced-ack 幂等,可安全重试。
const ackRetry = 3

// ── 1. workerLoop ───────────────────────────────────────────────────────────

// workerLoop 业务作用: 串行推进一个分区的批次，并以真实退出信号结束该 worker 的执行责任。
// 参数说明:
//   - ctx: 当前分区任期的取消信号。
//   - p: 本 worker 的物理分区。
//   - holder: 分布式锁持有者身份。
//   - stamp: 当前任期的 fencing 凭据；兼容模式可为空。
//   - workCh: coordinator 独占投递的批次入口，取消前必须停止向该入口投递。
//   - workerDone: 在已进入的业务退出且剩余 mailbox 额度归还后关闭。
//
// 返回: 取消或入口关闭后退出；已完成批次通过事件返回 coordinator。
func (c *PollCoordinator) workerLoop(ctx context.Context, p uint32, holder string, stamp *fencingStamp, workCh chan workBatch, workerDone chan struct{}) {
	// 退出即关闭 done:coordinator 据此在 drain/让出时等 worker 退出(不强杀)。
	defer close(workerDone)
	defer func() {
		// 取消与接收同时就绪时可能留下尚未执行的批次；只归还额度，消息继续留在 PEL。
		for {
			select {
			case batch, ok := <-workCh:
				if !ok {
					return
				}
				if batch.releasePermit != nil {
					batch.releasePermit()
				}
				batch.reservation.release()
			default:
				return
			}
		}
	}()
	lockFull := c.lockKeyFull(p)
	for {
		select {
		case <-ctx.Done():
			// 取消(停机/让出/失锁):退出。在途批次若正卡在 select 接收前,消息留 PEL,
			// 由新 owner 的 recovery 收编。
			return
		case batch, ok := <-workCh:
			if !ok {
				return // mailbox 关闭:状态机正常收尾。
			}
			// 处理单批(permit 在 processBatch 内 defer 归还,确保任何出口都还预算)。
			completion := batch.reservation.retain()
			outcome, ids := c.processBatch(ctx, p, lockFull, holder, stamp, batch)
			if ctx.Err() != nil {
				completion.release()
				// 批处理过程中被取消:不发终态事件(coordinator 可能已 drain),消息留 PEL。
				return
			}
			// 终态回灌 coordinator。兜底用本 worker 自己的 ctx（drainAndExit/让出/失锁时取消）而非 bgCtx：
			// 停机阶段② drain 期间 coordinator 仍读 eventCh 等 WorkFinished，worker 必须能送达终态
			// （若兜底 bgCtx.Done，则阶段① bgCancel 后 worker 即便跑完批次也送不出 → drain 空等到 deadline）。
			ev := event{
				kind:        evWorkFinished,
				p:           p,
				holder:      holder,
				generation:  batch.generation,
				outcome:     outcome,
				ids:         ids,
				reservation: completion,
			}
			select {
			case c.eventCh <- ev:
			case <-ctx.Done():
				completion.release()
				return
			}
		}
	}
}

// processBatch 业务作用: 在持锁资格下解码、分桶执行和确认消息，批次额度保持到真实业务退出。
// 参数说明:
//   - ctx: 当前分区任期的取消信号。
//   - p: 消息所属物理分区。
//   - lockFull: 持有证明对应的完整 Redis 锁键。
//   - holder: 当前锁持有者身份。
//   - stamp: 原子 ACK 所需的任期凭据。
//   - batch: 已取得额度的一批消息，额度由本函数归还。
//
// 返回: 批次终态及仍需业务重投的消息 ID；失去所有权时不发起 ACK。
func (c *PollCoordinator) processBatch(ctx context.Context, p uint32, lockFull, holder string, stamp *fencingStamp, batch workBatch) (outcome workOutcomeKind, failedIDs []string) {
	defer batch.reservation.release()
	// permit 兜底归还:无论成功/失败/panic,本批占用的全局预算都必须还回(对应 Rust 的 batch drop)。
	if batch.releasePermit != nil {
		defer batch.releasePermit()
	}

	// 非业务 panic 无法证明整批未执行，撤销本地任期，不能把已成功的 ID 改成业务失败。
	// handler 自身的 panic/Goexit 由 invokeHandler 单独收集为该桶失败。
	defer func() {
		if rec := recover(); rec != nil {
			outcome = outcomeLostOwnership
			failedIDs = nil
		}
	}()

	// 已撤销的任期不能因 mailbox 接收竞争再次进入业务，也不能发起 Redis 写入。
	if ctx.Err() != nil {
		return outcomeLostOwnership, nil
	}
	// 强 fencing 的凭据不完整时不能退化成兼容 ACK，更不能先执行业务再发现无法提交。
	if c.cfg.Profile == ProfileRustV2 || c.fenceMeta != nil || stamp != nil {
		if c.fenceMeta == nil || stamp == nil || stamp.p != p {
			return outcomeLostOwnership, nil
		}
	}
	// 业务执行前需要正面的持有证明；证据缺失时保留 PEL，不能猜测仍持锁。
	if c.waitForHolder(ctx, lockFull, holder) != holdHeld {
		return outcomeLostOwnership, nil
	}

	// ── decode:逐 ID 分桶,**保持首见插入序**(对齐 Java RecycleLinkedMap;用切片而非 map)。
	//   坏信封只让该 ID 单独进重投,绝不连坐整批;空 body = tombstone,直接清 PEL。
	type bucket struct {
		key   handlerKey
		items []HandlerItem
	}
	var buckets []bucket
	ackIDs := make([]string, 0, len(batch.records)) // 成功/可清理 → ACK
	failed := make([]string, 0)                     // 坏信封/handler 失败 → 留 PEL 重投
	for _, r := range batch.records {
		if len(r.body) == 0 {
			ackIDs = append(ackIDs, r.id) // tombstone:只清 PEL。
			continue
		}
		env, derr := decodeEnvelope(r.body)
		if derr != nil {
			failed = append(failed, r.id) // 坏信封单独进重投。
			continue
		}
		hk := handlerKey{
			topic: env.Topic,
			event: env.Event,
		}
		idx := -1
		for i := range buckets {
			if buckets[i].key == hk {
				idx = i
				break
			}
		}
		item := HandlerItem{
			ID:   r.id,
			Data: env.Data,
		}
		if idx >= 0 {
			buckets[idx].items = append(buckets[idx].items, item)
		} else {
			buckets = append(buckets, bucket{
				key:   hk,
				items: []HandlerItem{item},
			})
		}
	}

	// ── handler:按 (topic,event) 查路由表,逐桶按插入序处理。
	//   handler 返回失败 ID 子集;超时 → 整桶进 failed(留 PEL);未知 event → 告警 ACK 丢弃。
	timeout := time.Duration(c.cfg.HandlerTimeoutMs) * time.Millisecond
	for _, b := range buckets {
		// 前一桶可能长时间运行；下一桶必须取得新的持有证据，查询未知时保留先前成功事实。
		if c.waitForHolder(ctx, lockFull, holder) != holdHeld {
			return outcomeLostOwnership, nil
		}
		bucketIDs := make([]string, 0, len(b.items))
		for _, it := range b.items {
			bucketIDs = append(bucketIDs, it.ID)
		}
		h, ok := c.handlers[b.key]
		if !ok {
			// 无 handler 注册:按未知 event ACK 丢弃(对齐 Java)。
			ackIDs = append(ackIDs, bucketIDs...)
			continue
		}
		bucketFailed := invokeHandler(ctx, timeout, h, b.items)
		// 把桶内 ID 分流到 ack / failed(failed 子集只影响相关 ID)。
		failSet := make(map[string]bool, len(bucketFailed))
		for _, id := range bucketFailed {
			failSet[id] = true
		}
		for _, id := range bucketIDs {
			if failSet[id] {
				failed = append(failed, id)
			} else {
				ackIDs = append(ackIDs, id)
			}
		}
	}

	// 成功子集进入独立确认责任；等待期间保留本批额度，失败子集不会带着成功 ID 重投。
	if len(ackIDs) > 0 {
		if c.commitAcknowledgements(ctx, p, stamp, holder, lockFull, ackIDs) != ackOK {
			return outcomeLostOwnership, nil
		}
	}

	if len(failed) == 0 {
		return outcomeAcked, nil
	}
	return outcomeFailed, failed
}

// ackResult ACK 子集结果。
type ackResult int

const (
	ackOK     ackResult = iota // 已确认。
	ackLost                    // fenced 拒绝:所有权丢失。
	ackFailed                  // 重试耗尽未确认。
)

// ackWithRetry 业务作用: 按兼容 profile 有限重试幂等 ACK，不重放业务回调。
// 参数说明:
//   - ctx: 本次确认的取消信号。
//   - p: 消息所在物理分区。
//   - stamp: RustV2 原子确认所需的任期凭据。
//   - holder: 锁持有者身份。
//   - lockFull: 完整锁键。
//   - ids: 已具备确认资格的消息 ID。
//
// 返回: 确认完成、明确失权或尝试耗尽后仍未确认；后者不证明 ACK 未执行。
func (c *PollCoordinator) ackWithRetry(ctx context.Context, p uint32, stamp *fencingStamp, holder, lockFull string, ids []string) ackResult {
	// 缺少任期凭据不能悄悄切换到无原子 fencing 的路径。
	if c.cfg.Profile == ProfileRustV2 || c.fenceMeta != nil || stamp != nil {
		if c.fenceMeta == nil || stamp == nil || stamp.p != p {
			return ackLost
		}
	}
	stream := c.layout.Stream(p)
	group := c.layout.Group()
	for retry := 0; retry <= ackRetry; retry++ {
		if ctx.Err() != nil {
			return ackFailed
		}
		if c.fenceMeta != nil && stamp != nil {
			// V2 fenced ACK:任期被取代/失锁/fence 失配 → rejected,按 LostOwnership 处理(绝不重试 ACK)。
			res, ferr := fencedAck(ctx, c.client, c.layout, c.fenceMeta, stamp, lockFull, holder, ids)
			if ferr == nil {
				if res.rejected {
					return ackLost
				}
				return ackOK
			}
			// ferr 为基础设施错误(网络等):落到下方退避重试。
		} else {
			// 兼容模式每次发送前都复验持有者；查询未知不能沿用上一次证据继续写入。
			switch holdsStatus(ctx, c.client, lockFull, holder) {
			case holdLost:
				return ackLost
			case holdHeld:
				if ctx.Err() == nil && c.client.XAck(ctx, stream, group, ids...).Err() == nil {
					return ackOK
				}
			case holdUnknown:
				// 保留成功事实，仅退避确认；检查与 XACK 之间仍由兼容 profile 的合同约束。
			}
			// aerr 非空:落到下方退避重试。
		}
		if retry < ackRetry {
			// 指数退避(50ms<<retry);ctx 取消立即放弃(留 PEL 交后续接管)。
			if !waitAckBackoff(ctx, time.Duration(50<<retry)*time.Millisecond) {
				return ackFailed
			}
		}
	}
	return ackFailed
}

// ── 2. recoverPEL ────────────────────────────────────────────────────────────

// recoverPEL 业务作用: 新 owner 按单批容量收编 PEL，扫描异常期间保持恢复状态。
// 参数说明:
//   - ctx: 当前恢复任务的取消信号。
//   - p: 待接管的物理分区。
//
// 返回: 最多 BatchSize 个待处理 ID；明确扫描到末尾且没有记录才返回空，取消由调用方保留取消语义。
//
// 职责:XAUTOCLAIM min-idle=0 JUSTID 游标分页,把本分区 stream 的 PEL 待处理消息认领回本
// consumer——旧 owner 已被分区锁 + fencing 排除,min-idle=0 可立即收编。返回认领到的 claimed
// ID 列表只保留本页额度，交 onRecoveryFinished 转 RetryBackoff，payload 在重投路径再取。
// 已接纳页完成后重新扫描，剩余积压留在 Redis，不把全部历史 ID 装入一个本地批次。
//
// fail-closed:一次扫描失败(传输/协议/游标停滞)退避后整轮重来,**绝不报假完成**(否则会被
// 归约成「空 PEL,切 Ready」丢消息);仅 ctx 取消(让出/停机)才结束(返回已收集到的部分)。
func (c *PollCoordinator) recoverPEL(ctx context.Context, p uint32) []string {
	for {
		if ctx.Err() != nil {
			return nil
		}
		ids, err := c.scanPELOnce(ctx, p)
		if err == nil {
			return ids
		}
		// 扫描异常:退避后整轮重试(保持 Recovering)。
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// scanPELOnce 业务作用: 以 XAUTOCLAIM JUSTID 收编最多一个业务批次的 PEL，不增加消息投递次数。
// 参数说明:
//   - ctx: 扫描取消信号。
//   - p: 待收编的物理分区。
//
// 返回: 最多 BatchSize 个消息 ID；协议、传输或游标停滞返回错误，取消时可返回部分 ID。
// 非空结果不表示恢复完成，调用方须处理完该批后续扫；只有完整扫描得到空集合才可解除屏障。
// 返回收编到的 claimed ID(deleted/tombstone ID 仅由 go-redis 内部计数,不进重投)。
// 传输/协议/游标停滞异常一律上抛由外层退避重试(不猜成空)。
func (c *PollCoordinator) scanPELOnce(ctx context.Context, p uint32) ([]string, error) {
	stream := c.layout.Stream(p)
	group := c.layout.Group()
	limit := c.cfgBatch()
	var claimedIDs []string
	cursor := "0-0"
	stall := 0
	for {
		if ctx.Err() != nil {
			return claimedIDs, nil
		}
		// XAUTOCLAIM <stream> <group> <consumer> 0 <cursor> COUNT n JUSTID
		//   JUSTID:只取 ID 不增 delivery count(payload 在重投路径再取);
		//   MinIdle=0:旧 owner 已被锁+fencing 排除,立即收编。
		remaining := limit - len(claimedIDs)
		ids, next, err := c.client.XAutoClaimJustID(ctx, &redis.XAutoClaimArgs{
			Stream:   stream,
			Group:    group,
			Consumer: c.nodeID,
			MinIdle:  0,
			Start:    cursor,
			Count:    int64(remaining),
		}).Result()
		if err != nil {
			return nil, wrapRedis(err, "XAUTOCLAIM 失败(分区 %d cursor=%s)", p, cursor)
		}
		if len(ids) > remaining {
			// 超出请求数量的结果不能成为更大的重投批次，也不能被解释为空 PEL。
			return nil, errProtocol("PEL recovery 返回记录超过请求上限")
		}
		progressed := len(ids) > 0
		claimedIDs = append(claimedIDs, ids...)
		if len(claimedIDs) == limit {
			return claimedIDs, nil
		}
		// 游标回到 0(0-0/0)= 一轮扫完。
		if next == "0-0" || next == "0" {
			return claimedIDs, nil
		}
		// 游标停滞保护:连续无进展且游标不前进 → 报错(由外层退避重试,绝不当作完成)。
		if !progressed && next == cursor {
			stall++
			if stall >= 3 {
				return nil, errProtocol("PEL recovery 游标停滞(分区 %d cursor=%s)", p, cursor)
			}
		} else {
			stall = 0
		}
		cursor = next
	}
}

// ── 3. retryRedeliver ────────────────────────────────────────────────────────

// retryRedeliver 业务作用: 在已取得额度后推进 PEL 精确重投与逐条毒消息处置。
// 参数说明:
//   - ctx: coordinator 的取消信号。
//   - slots: coordinator 独占管理的分区状态。
//   - p: 本次推进的物理分区。
//   - release: 本次批次额度的归还函数，派发成功后由 worker 接管。
//
// 返回: 无返回值；推进分区状态，保留未确认意图，归还或移交本次额度。
//
// 职责:走 retryop 协议(ensurePending 落盘意图 → 逐 ID 二次实测 PEL count 判毒 → 毒子集 handlePoison、
// retryable 子集 execute CAS 重投 → finish 删 marker),取回 payload 组成重投批次重新派发 InFlight。
//
// 毒消息判定逐 ID 执行，不扩大到同批其它消息:
//   - 二次实测 actualCount(不信 marker desired:损坏 desired 会绕过 CAS 五规则直接 Drop 正常消息);
//   - effective = max(slot.retryAttempt, 实测 count),`effective > MaxRedeliver && attempt > 0` 判毒;
//   - **接管首轮守门**:attempt==0(本 owner 刚接管,本地还没重投过)不单凭上一个 owner 的 PEL count
//     判毒——旧节点 GC/网络会把正常消息 delivery count 抬高;先本地投递一次(attempt→1),下轮才判;
//   - CORRUPT:实测 count < desired-1 = marker 损坏 → 整分区 30s 冻结，不自动丢弃。
//   - 读 count 失败:保守当 retryable(下轮再判,绝不据残缺信息 Drop)。
//
// release 兜底(无 Drop 的关键):release() 归还本次占用的 budget permit,**所有出口都必须调用**——
// 用 defer 统一兜底,任何 return / 派发成功(permit 随 batch 移交 worker processBatch defer 归还)
// 都正确归还/移交;handedOff 标志区分:已移交则不再 release。
//
// 每轮递增 slot.retryAttempt(在归约状态时维护):Failed → onWorkFinished 自增;本函数的重投批次
// 透传当前 attempt,worker 失败后由 onWorkFinished 再 +1。
func (c *PollCoordinator) retryRedeliver(ctx context.Context, slots map[uint32]*claimSlot, p uint32, release func()) {
	// permit 兜底:默认本函数归还;一旦移交给 worker(handedOff=true)则不归还(由 worker 归还)。
	handedOff := false
	defer func() {
		if !handedOff {
			release()
		}
	}()

	s, ok := slots[p]
	if !ok || s.state != stateRetryBackoff {
		return // 迟到/换态:直接归还 permit。
	}
	active := s.reservation.retain()
	defer active.release()
	ids := append([]string(nil), s.retryIDs...)
	if len(ids) == 0 {
		s.retryAttempt = 0
		c.continueAfterBatch(slots, p, s)
		return
	}
	attempt := s.retryAttempt
	// operation_id 按 (sorted ids + group + consumer + claim_term=generation) 派生:
	// 同批重试稳定(重放找回同 marker)、跨 dispatch 周期(generation 变)新建。
	claimTerm := s.generation
	opID := retryOperationID(c.layout, c.nodeID, claimTerm, ids)

	// ── 意图落盘(ensurePending 顺带取回 PEL 真实 delivery count = desired-1)──
	intents, err := ensurePending(ctx, c.client, c.layout, p, opID, ids)
	if err != nil {
		if err == errSourceResponseCapacity {
			// 超量持久意图不能被解析成更大重投批次；保留远端材料并关闭本分区继续准入。
			protectSlot(s)
			return
		}
		// 落盘失败:延后 500ms 重试(保留全部 ids)。
		s.state = stateRetryBackoff
		s.until = time.Now().Add(500 * time.Millisecond)
		return
	}
	if len(intents) == 0 {
		// 本页已出 PEL，历史恢复仍须继续扫描，不能据此放开新消息。
		s.retryAttempt = 0
		c.continueAfterBatch(slots, p, s)
		return
	}

	// ── 逐 ID 毒消息判定(以实测 PEL count 为准;effective=max(attempt,count);attempt==0 守门)──
	var poison, retryable []retryIntent
	corrupt := 0
	for _, it := range intents {
		cnt, cerr := actualCount(ctx, c.client, c.layout, p, it.ID)
		if cerr != nil {
			// 读失败:保守当 retryable(下轮再判,绝不据残缺信息 Drop)。
			retryable = append(retryable, it)
			continue
		}
		if cnt == nil {
			continue // 已不在 PEL(Resolved):跳过(不立宗)。
		}
		count := *cnt
		floor := uint64(0)
		if it.Desired > 0 {
			floor = it.Desired - 1
		}
		if count < floor {
			// marker desired 远大于实测 count+1，证据不一致时保留 PEL 并冻结分区。
			corrupt++
			continue
		}
		// 用实测 count 判毒;effective=max(本地 attempt, PEL count);attempt==0 接管首轮宽限不判毒。
		effective := attempt
		if uint32(count) > effective {
			effective = uint32(count)
		}
		if effective > c.cfg.MaxRedeliver && attempt > 0 {
			poison = append(poison, it)
		} else {
			retryable = append(retryable, it)
		}
	}

	// 检出损坏 → 冻结整分区重试(30s 长退避;CAS 损坏不自动修改,fail-closed,绝不丢消息)。
	if corrupt > 0 {
		s.state = stateRetryBackoff
		s.until = time.Now().Add(30 * time.Second)
		return
	}

	// ── 1. 毒消息子集:只处置 poison(绝不连坐 retryable)──
	if len(poison) > 0 {
		poisonIDs := make([]string, 0, len(poison))
		for _, it := range poison {
			poisonIDs = append(poisonIDs, it.ID)
		}
		switch c.handlePoison(ctx, s, p, poisonIDs) {
		case poisonFrozen:
			// Park 冻结整分区:retryable 留 PEL,待 resume 后由 recovery 收编。
			_ = finish(ctx, c.client, c.layout, p, opID)
			s.retryAttempt = 0
			s.state = stateParked
			releaseSlot(s)
			// parkID 由 takeover/管理路径再读,这里仅记状态(handlePoison 已写 marker/index)。
			if pk, perr := parkedID(ctx, c.client, c.layout, p); perr == nil && pk != nil {
				s.parkID = *pk
			}
			return
		case poisonRetry:
			// 处置未确认(ACK/park 失败):保留**全部** ids 下轮重试(marker 不收宗,Pending 重放幂等)。
			s.state = stateRetryBackoff
			s.until = time.Now().Add(500 * time.Millisecond)
			return
		case poisonCleared:
			// Drop/Dlq 已清 poison 子集,继续派发 retryable。
		}
	}

	// 无 retryable 则结束本页处置，历史恢复是否完成仍由后续扫描裁决。
	if len(retryable) == 0 {
		_ = finish(ctx, c.client, c.layout, p, opID)
		s.retryAttempt = 0
		c.continueAfterBatch(slots, p, s)
		return
	}

	// ── retry-op CAS 执行(仅 retryable 子集;owner-fenced;无 fenceMeta = JavaV1)──
	fence := c.retryFence(s, p)
	outcomes, eerr := execute(ctx, c.client, c.layout, p, c.nodeID, retryable, fence, c.sourceBudget.state.snapshot.Limits.MaxRecordBytes)
	if eerr != nil {
		if eerr == errSourceResponseCapacity {
			// 重投已认领的记录继续留在 PEL，超大正文必须由宿主调整合同后重新接管。
			protectSlot(s)
			return
		}
		// CAS 执行失败(网络):保留 ids 下轮重放(marker 仍 Pending,ensurePending 的 ID 集比对自洽)。
		s.state = stateRetryBackoff
		s.until = time.Now().Add(500 * time.Millisecond)
		return
	}

	// 归约 CAS 结果:Claimed/Have 取 payload 进重投批次;Resolved 收集后 fenced ACK 清残留;
	// OwnershipChanged → 停止以本 owner 续作。
	var records []record
	var resolvedIDs []string
	ownershipLost := false
	for _, oc := range outcomes {
		switch oc.kind {
		case retryClaimed, retryHave:
			records = append(records, record{
				id:   oc.id,
				body: oc.payload,
			})
		case retryResolved:
			resolvedIDs = append(resolvedIDs, oc.id)
		case retryOwnershipChanged:
			ownershipLost = true
		case retrySuperseded, retryCorrupt:
			// Superseded:已被更新重投取代,跳过;Corrupt:协议损坏,不自动修改(execute 内已不动)。
		}
	}

	if ownershipLost {
		// owner 已变:不回 Ready、不 finish(marker 留给新 owner),退避等看门狗释锁后移除 slot。
		s.state = stateRetryBackoff
		s.until = time.Now().Add(time.Second)
		return
	}
	if !c.recordsWithinBudget(records) {
		// 正文超量不等于毒消息，也不证明业务已执行；保留本批 PEL 和意图，不确认任何后缀。
		protectSlot(s)
		return
	}

	// 收宗:删 marker(失败由 TTL 兜底)。
	_ = finish(ctx, c.client, c.layout, p, opID)
	// 墓碑清理:fenced ACK 把 entry 已删但 PEL 仍残留的 ID 清出 PEL(best-effort;ACK 不在 PEL 是 no-op)。
	if len(resolvedIDs) > 0 {
		c.fencedAckBestEffort(ctx, s, p, resolvedIDs)
	}

	if len(records) == 0 {
		// 本页没有可执行正文时仍保留历史恢复屏障，下一页独立复验持久事实。
		s.retryAttempt = 0
		c.continueAfterBatch(slots, p, s)
		return
	}

	// ── 重投批次进 InFlight(permit 随 batch 移交 worker;mailbox 容量 1)──
	s.generation++
	s.state = stateInFlight
	batch := workBatch{
		generation:    s.generation,
		records:       records,
		releasePermit: release,
		reservation:   s.reservation.retain(),
	}
	select {
	case s.workCh <- batch:
		handedOff = true // permit 已随 batch 移交,defer 不再归还(由 worker processBatch 归还)。
	default:
		batch.reservation.release()
		// mailbox 未接受批次时消息仍在 PEL，保留重投责任并由 defer 归还额度。
		retryIDs := make([]string, 0, len(records))
		for _, r := range records {
			retryIDs = append(retryIDs, r.id)
		}
		s.state = stateRetryBackoff
		s.retryIDs = retryIDs
		s.until = time.Now().Add(500 * time.Millisecond)
	}
}

// retryFence 业务作用: 将当前任期持有证明绑定到精确重投 CAS。
// 参数说明:
//   - s: 当前持有分区的状态及锁凭据。
//   - p: 需要推进的物理分区。
//
// 返回: 当前 owner 的 CAS 凭据；兼容模式不携带 fencing 字段。
// 无 fenceMeta(JavaV1)→ fenceKey 空、round/nonce/counter 为零值(Lua 按 has_fence=0 跳过 fence 校验)。
func (c *PollCoordinator) retryFence(s *claimSlot, p uint32) *retryFenceArgs {
	fenceKeyStr, round, nonce := c.fenceFields()
	counter := uint64(0)
	if s.stamp != nil {
		counter = s.stamp.counter
	}
	return &retryFenceArgs{
		holder:   s.guard.Holder(),
		lockKey:  s.guard.LockKey(),
		fenceKey: fenceKeyStr,
		round:    round,
		nonce:    nonce,
		counter:  counter,
	}
}

// fencedAckBestEffort 业务作用: 在持有资格内清理墓碑或已经解决消息的 PEL 残留。
// 参数说明:
//   - ctx: 本次清理的取消信号。
//   - s: 当前分区状态及持有证明。
//   - p: 物理分区。
//   - ids: 已确定不需要业务重投的消息 ID。
//
// 返回: 无返回值；确认失败时保留远端残留供后续扫描处理，不重新执行业务。
// ACK 不在 PEL 的 ID 是 no-op,故对「墓碑残留」与「已出 PEL」两种情况都安全。
func (c *PollCoordinator) fencedAckBestEffort(ctx context.Context, s *claimSlot, p uint32, ids []string) {
	if len(ids) == 0 {
		return
	}
	if c.fenceMeta != nil && s.stamp != nil {
		_, _ = fencedAck(ctx, c.client, c.layout, c.fenceMeta, s.stamp, s.guard.LockKey(), s.guard.Holder(), ids)
		return
	}
	// V1:裸 XACK 前补 holder 二次校验(与 worker ACK-前 holds 复核对齐;非 Held 一律不 ACK)。
	if holdsStatus(ctx, c.client, s.guard.LockKey(), s.guard.Holder()) == holdHeld {
		_ = c.client.XAck(ctx, c.layout.Stream(p), c.layout.Group(), ids...).Err()
	}
}
