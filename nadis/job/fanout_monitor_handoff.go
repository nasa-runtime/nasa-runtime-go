package job

import (
	"context"
	"strconv"
	"time"
)

// resumeFanoutRootWaiting 业务作用：对已按时完成桶提交的原根接续普通槽等待交接，防止发起者退出后遗留旧创建责任。
// 参数说明：
// - ctx：跨槽复验与一次普通槽转换共享的期限，剩余最多30秒。
// - root：同布局看门已观察的原提交根及已有首投范围。
// - native：按原生普通账恢复，并以实际首次转换时刻计算等待截止。
// 返回：已确认交接或只读采用。部分写入、交接结果未知或原根已退出时保留相应责任。
func (p *RuntimeProfile) resumeFanoutRootWaiting(ctx context.Context, root *FanoutRootRecord, native bool) (result *FanoutRootWaitingResult, err error) {
	s := p.state
	if root == nil || root.keyspace != s.layout.keyspace || root.description == nil {
		return nil, ErrFanoutInitialDeliveryInput
	}
	v := *root.description
	if (!native && (v.State != FanoutRootCommitted || v.DeliveryCursor != 0)) ||
		(native && s.checkNativeFanoutInitialDeliveryRoot(root) != nil) {
		return nil, ErrFanoutInitialDeliveryInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutRootWaitingVerification
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutRootWaitingVerification
			if sent {
				err = ErrFanoutRootWaitingUnknown
			}
		}
		if err == ErrFanoutRootWaitingUnknown || err == ErrFanoutInitialDeliveryUnsettled {
			// 普通根可能已转移等待责任，先保护共同准入，后续处理不得凭失去回执重放部分写入。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if native {
		result, err = s.handoffNativeCommittedFanoutRoot(ctx, v, &sent)
	} else {
		result, err = s.handoffCommittedFanoutRoot(ctx, v, &sent)
	}
	completed = true
	return result, err
}

// handoffNativeCommittedFanoutRoot 业务作用：将仍持有原创建责任的普通根转入子任务等待，或采用当前已建立的原生等待。
// 参数说明：
// - ctx：已经占用原来源额度的剩余期限。
// - root：原生已提交的原根及当前首投游标。
// - sent：向普通槽提交写命令的边界，用于保留异常退出时可能已经转移的责任。
// 返回：本次转换或只读采用的等待确认。已全投且无原生创建候选时返回空；原权威退出时拒绝，未知结果保留责任。
func (s *runtimeProfileState) handoffNativeCommittedFanoutRoot(ctx context.Context, root FanoutRootRecordDescription, sent *bool) (*FanoutRootWaitingResult, error) {
	k := &Keyspace{state: s.layout.keyspace}
	if root.DeliveryCursor == root.ShardTotal {
		needed, err := s.probeNativeFanoutWaitingHandoff(ctx, k, root)
		if err != nil || !needed {
			return nil, err
		}
	}
	// 同次转换前刷新原桶身份、真实提交和已有前缀。两槽使用有界观察，普通槽仍须独立复验当前控制权。
	observation, err := s.readNativeFanoutInitialBucket(ctx, root)
	if err != nil {
		return nil, err
	}
	if observation == nil {
		return nil, ErrFanoutInitialDeliveryStale
	}
	window := observation.description
	keys, args, budget, err := s.nativeFanoutInitialWaitPacket(ctx, k, root, window, observation.origin, observation.started, "handoff")
	if err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutRootWaitingVerification
	}
	*sent = true
	raw, err := s.layout.source.client.Eval(ctx, nativeFanoutInitialWaitScript, keys, args...).Result()
	if err != nil {
		return nil, ErrFanoutRootWaitingUnknown
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutRootWaitingUnknown
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "STALE", "CONTRACT", "UNSETTLED", "RECORD":
			return nil, initialDeliveryReadRejection(fields[0])
		default:
			return nil, ErrFanoutRootWaitingUnknown
		}
	}
	if len(fields) != 3 || (fields[0] != "OK" && fields[0] != "ADOPTED") ||
		!s.parseNativeFanoutInitialWait(fields, &window, budget) {
		return nil, ErrFanoutRootWaitingUnknown
	}
	code := FanoutRootWaitingAdopted
	if fields[0] == "OK" {
		if window.WaitDeadlineAt-window.OrdinaryObservedAt != s.description.Config.FanoutMaxWaitMillis {
			return nil, ErrFanoutRootWaitingUnknown
		}
		code = FanoutRootWaitingOK
	}
	return &FanoutRootWaitingResult{description: &FanoutRootWaitingResultDescription{
		Code:           code,
		State:          StateWaitingChildren,
		WaitDeadlineAt: window.WaitDeadlineAt,
		RedisNow:       window.OrdinaryObservedAt,
	}}, nil
}

// probeNativeFanoutWaitingHandoff 业务作用：从原普通槽识别全部首投之后还遗留的原生普通创建责任。
// 参数说明：
// - ctx：已占用原来源额度的剩余期限。
// - k：原普通槽的键派生入口。
// - root：已观察到全部首投的开放根。
// 返回：当前仍有同一原生创建候选时为真，完整等待或无候选时为假。此读只决定是否回读完整原桶。
func (s *runtimeProfileState) probeNativeFanoutWaitingHandoff(ctx context.Context, k *Keyspace, root FanoutRootRecordDescription) (bool, error) {
	keys, args, _, err := s.nativeFanoutInitialWaitPacket(ctx, k, root, FanoutInitialDeliveryWindowDescription{}, "", time.Now(), "probe")
	if err != nil {
		return false, err
	}
	raw, err := s.layout.source.client.Eval(ctx, nativeFanoutInitialWaitScript, keys, args...).Result()
	if ctx.Err() != nil {
		return false, ErrLayoutContext
	}
	if err != nil {
		return false, ErrFanoutInitialDeliveryRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) != 1 {
		return false, ErrFanoutInitialDeliveryRecord
	}
	switch fields[0] {
	case "HANDOFF":
		return true, nil
	case "SKIP":
		return false, nil
	default:
		return false, ErrFanoutInitialDeliveryRecord
	}
}

// handoffCommittedFanoutRoot 业务作用：重新取得原提交及普通根准备证据，将原责任一次性转为子任务等待。
// 参数说明：
// - ctx：已经占用原来源额度的剩余期限。
// - root：已提交的原根及零首投观察。
// - sent：提交边界指示，供异常退出保留可能已经发生的状态变化。
// 返回：已有或本次建立的完整等待确认，其他状态或保留窗口失效时拒绝。
func (s *runtimeProfileState) handoffCommittedFanoutRoot(ctx context.Context, root FanoutRootRecordDescription, sent *bool) (*FanoutRootWaitingResult, error) {
	k := &Keyspace{state: s.layout.keyspace}
	bucket, observed, err := s.readFanoutInitialBucket(ctx, k, root, true)
	if err != nil {
		return nil, err
	}
	if bucket == nil {
		return nil, ErrFanoutInitialDeliveryStale
	}
	if err := s.readInitialDeliveryWait(ctx, k, root, bucket, observed, "handoff"); err != nil {
		return nil, err
	}
	material, err := s.readInitialResumeMaterial(ctx, k, root, bucket)
	if err != nil {
		return nil, err
	}
	ordinary, waiting, err := s.restoreFirstFanoutDeliveryProof(k, root, bucket, material.begin)
	if err != nil {
		return nil, err
	}
	keys, args, err := s.resumedFanoutWaitingBucket(k, waiting, bucket, material)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	// 原提交证明须紧邻普通槽转换，防止恢复计划期间已经关闭或推进的桶借较早观察开放等待。
	started := time.Now()
	raw, err := s.layout.source.client.Eval(ctx, verifyFanoutRootWaitingScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutRootWaitingVerification
	}
	cfg := s.description.Config
	proof, refusal, err := parseFanoutRootWaitingProof(raw, waiting.WaitDeadlineAt, cfg.FanoutMaxWaitMillis)
	if err != nil {
		return refusal, err
	}
	if proof.RedisNow < bucket.description.BucketObservedAt {
		return nil, ErrFanoutSnapshotClock
	}
	usable := proof.CreateDeadlineAt - proof.RedisNow - cfg.RenewRTTAllowanceMillis - cfg.ClockDriftAllowanceMillis
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		return nil, ErrFanoutInitialDeliveryStale
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err := layoutCallContext(rpc); err != nil {
		return nil, err
	}
	args = make([]any, 0, len(ordinary.Arguments))
	for _, value := range ordinary.Arguments {
		args = append(args, value)
	}
	// 既有转换脚本在普通槽复验原 owner、fence 与索引，保留串行槽，并在完整等待账写入后开放等待态。
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutRootWaitingVerification
	}
	*sent = true
	raw, err = s.layout.source.client.Eval(rpc, markFanoutRootWaitingScript, ordinary.Keys[:], args...).Result()
	if err != nil {
		return nil, ErrFanoutRootWaitingUnknown
	}
	result, err := parseFanoutRootWaitingReply(raw, waiting.WaitDeadlineAt, cfg.FanoutMaxWaitMillis, cfg.ClockDriftAllowanceMillis)
	if err == ErrFanoutRootWaitingRejected && result != nil && result.description.Code == FanoutRootWaitingStorageMismatch {
		// 材料读取之后可能发现一组仅写入前序字段的等待账，保留原状态而不发起新的转换。
		return result, ErrFanoutInitialDeliveryUnsettled
	}
	return result, err
}

// resumedFanoutWaitingBucket 业务作用：复用原转换脚本的同桶校验合同，按原顺序携带每个已提交分片的固定初始证据。
// 参数说明：
// - k：原布局同桶键派生入口。
// - waiting：原提交时刻、截止与普通根的冻结绑定。
// - bucket：已经核对的原准备及开始摘要。
// - material：从持久原分片账复算的完整创建计划。
// 返回：同桶只读验证的固定键和参数；身份派生不成立时不调用 Redis。
func (s *runtimeProfileState) resumedFanoutWaitingBucket(k *Keyspace, waiting FanoutRootWaitingRequestDescription,
	bucket *initialDeliveryBucket, material *initialResumeMaterial,
) ([]string, []any, error) {
	begin := material.begin
	index, err := k.Fanout(begin.Bucket)
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, 3+len(material.targets))
	keys = append(keys, begin.Keys[0], index.Roots, index.Completion)
	args := s.fanoutRootWaitingBucketArguments(begin, waiting, bucket.beginDigest, bucket.prepare,
		s.description.Config.FanoutDeliveryBatchSize, int32(len(material.addMarkers)), material.payloadBytes)
	for _, target := range material.targets {
		shard, err := k.FanoutShard(begin.FanoutID, target.Seq)
		if err != nil {
			return nil, nil, err
		}
		keys = append(keys, shard)
		args = append(args,
			strconv.FormatInt(target.Seq, 10),
			target.ExecutionKey,
			target.TargetNodeIdentity,
			target.TargetStartupID,
			strconv.FormatInt(target.TargetHeartbeatRevision, 10),
			target.OriginExecutorID,
		)
	}
	return keys, args, nil
}
