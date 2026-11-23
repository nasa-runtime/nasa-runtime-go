package job

import (
	"context"
	"strconv"
	"time"
)

// ResumeFanoutInitialDelivery 业务作用：沿原普通根与持久计划恢复首投，将首批或下一批接续到原收件。
// 参数说明：
// - ctx：跨槽复验、原计划复算和一次同桶写入共用的总期限，剩余最多30秒。
// - root：同一布局已完整提交且仍有待发分片的原根观察。
// 返回：下一批已发布、严格采用或确定拒绝。根使用不同持久合同、发现不完整批次或发送后未知时返回对应错误。后续批次重新读取当前根。
func (p *RuntimeProfile) ResumeFanoutInitialDelivery(ctx context.Context, root *FanoutRootRecord) (result *FanoutDeliveryResultDescription, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.keyspace != s.layout.keyspace || root.description == nil ||
		root.description.State != FanoutRootCommitted || root.description.DeliveryCursor < 0 ||
		root.description.DeliveryCursor >= root.description.ShardTotal {
		return nil, ErrFanoutInitialDeliveryInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutDeliveryVerification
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
			result, err = nil, ErrFanoutInitialDeliveryRead
			if sent {
				err = ErrFanoutDeliveryUnknown
			}
		}
		if err == ErrFanoutDeliveryUnknown || err == ErrFanoutInitialDeliveryUnsettled {
			// 现有批次可能仅部分写入，先保护受管入口，避免用新的恢复请求覆盖原责任。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	result, err = s.resumeFanoutInitialDelivery(ctx, *root.description, &sent)
	if err == ErrFanoutDeliveryRejected && result != nil && result.Code == FanoutDeliveryIncomplete {
		// 两槽读取后可能出现残缺写入，仍由原批次保留责任并关闭受管入口。
		err = ErrFanoutInitialDeliveryUnsettled
	}
	completed = true
	return result, err
}

// resumeFanoutInitialDelivery 业务作用：复算已发布分片计划，并将新取得的普通根证明交给同一个首投写入脚本。
// 参数说明：
// - ctx：已持有来源额度的原任务预算。
// - root：已完整提交的原根及待发游标。
// - sent：提交边界，供异常退出区分只读失败和可能已经写入。
// 返回：已确认的当前原批次或固定错误；不会因一次不明回执重新发送。
func (s *runtimeProfileState) resumeFanoutInitialDelivery(ctx context.Context, root FanoutRootRecordDescription, sent *bool) (*FanoutDeliveryResultDescription, error) {
	bucket, err := s.readFanoutInitialDeliveryWindow(ctx, root, true)
	if err != nil {
		return nil, err
	}
	if bucket == nil {
		return nil, ErrFanoutInitialDeliveryStale
	}
	k := &Keyspace{state: s.layout.keyspace}
	material, err := s.readInitialResumeMaterial(ctx, k, root, bucket)
	if err != nil {
		return nil, err
	}
	var proof fanoutDeliveryRootProof
	var waitingRequest FanoutRootWaitingRequestDescription
	if root.DeliveryCursor == 0 {
		proof, waitingRequest, err = s.restoreFirstFanoutDeliveryProof(k, root, bucket, material.begin)
	} else {
		proof, err = s.restoreInitialDeliveryProof(root, bucket)
	}
	if err != nil {
		return nil, err
	}
	batch, plan, err := s.initialResumeBatch(k, bucket, material, waitingRequest)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	deadline, _ := ctx.Deadline()
	budget := deadline.Sub(started).Milliseconds()
	if budget <= 0 || layoutCallContext(ctx) != nil {
		return nil, ErrLayoutContext
	}
	cfg, d := s.description.Config, bucket.description
	proofArgs := make([]any, 0, len(proof.Arguments))
	for _, value := range proof.Arguments {
		proofArgs = append(proofArgs, value)
	}
	// 重建材料以后重新确认普通槽当前等待，避免耗时解析让原跨槽观察越过保护窗口。
	raw, err := s.layout.source.client.Eval(ctx, verifyFanoutDeliveryRootScript, proof.Keys[:], proofArgs...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutDeliveryVerification
	}
	waiting, err := parseFanoutRootWaitingReply(raw, d.WaitDeadlineAt, cfg.FanoutMaxWaitMillis, cfg.ClockDriftAllowanceMillis)
	if err != nil || waiting == nil || waiting.description == nil || waiting.description.Code != FanoutRootWaitingAdopted {
		return nil, ErrFanoutDeliveryVerification
	}
	proofAt := waiting.description.RedisNow
	if proofAt < d.OrdinaryObservedAt {
		return nil, ErrFanoutSnapshotClock
	}
	keys, args, err := s.initialResumePacket(k, bucket, material, batch, plan, proofAt, budget)
	if err != nil {
		return nil, err
	}
	usable := d.WaitDeadlineAt - proofAt - cfg.RenewRTTAllowanceMillis - cfg.ClockDriftAllowanceMillis
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		return nil, ErrFanoutInitialDeliveryStale
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err := layoutCallContext(rpc); err != nil {
		return nil, err
	}
	// 此时只发一个原批次。首投脚本在原槽重新确认整个材料和前缀，随后才开放持久收件与通知。
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutDeliveryVerification
	}
	*sent = true
	raw, err = s.layout.source.client.Eval(rpc, deliverFanoutBatchScript, keys, args...).Result()
	if err != nil {
		return nil, ErrFanoutDeliveryUnknown
	}
	result, _, err := parseFanoutDeliveryReceipt(raw, batch.description, fanoutDeliveryReceiptBounds{
		total:        root.ShardTotal,
		timeout:      root.ReceiptTimeoutMillis,
		committed:    d.CommittedAt,
		waitDeadline: d.WaitDeadlineAt,
		priorWaiting: d.OrdinaryObservedAt,
		previousNow:  d.BucketObservedAt,
		drift:        cfg.ClockDriftAllowanceMillis,
		proofNow:     proofAt,
		proofBudget:  budget,
	})
	return result, err
}

// initialResumeBatch 业务作用：生成与原发布者相同的待发批次，已有前缀继续使用原持久计划摘要。
// 参数说明：
// - k：原同桶分片、收件与通知坐标派生入口。
// - bucket：当前游标、原冻结快照及此前可能已保存的计划摘要。
// - material：已经复算完整原摘要的物理分片材料。
// - waiting：空前缀经摘要复核的原等待描述，已有前缀沿已保存的计划摘要。
// 返回：同一格式的原批次与计划键，异常时无可提交请求。
func (s *runtimeProfileState) initialResumeBatch(k *Keyspace, bucket *initialDeliveryBucket, material *initialResumeMaterial, waiting FanoutRootWaitingRequestDescription) (*FanoutDeliveryBatchRequest, FanoutDeliveryPlanDescription, error) {
	var empty FanoutDeliveryPlanDescription
	begin := material.begin
	index, err := k.Fanout(begin.Bucket)
	if err != nil {
		return nil, empty, err
	}
	mode := s.layout.description.PubSubMode
	publish, err := mode.PublishCommand()
	if err != nil {
		return nil, empty, err
	}
	keys := make([]string, 0, 2+3*len(material.targets))
	keys = append(keys, begin.Keys[0], index.Receipts)
	for _, target := range material.targets {
		shard, shardErr := k.FanoutShard(begin.FanoutID, target.Seq)
		inbox, inboxErr := k.FanoutInbox(begin.FanoutID, target.TargetNodeIdentity)
		notify, notifyErr := k.FanoutNotifyChannel(begin.Bucket, target.TargetNodeIdentity)
		if shardErr != nil || inboxErr != nil || notifyErr != nil {
			return nil, empty, ErrFanoutInitialDeliveryInput
		}
		keys = append(keys, shard, inbox, notify)
	}
	size := s.description.Config.FanoutDeliveryBatchSize
	description := FanoutDeliveryPlanDescription{
		Beginning:      begin,
		ShardTotal:     begin.ShardTotal,
		BatchSize:      size,
		BatchCount:     int32(len(material.addMarkers)),
		PubSubMode:     mode,
		PublishCommand: publish,
		Targets:        material.targets,
		Keys:           keys,
		IntentDigest:   bucket.planIntent,
	}
	if bucket.description.Cursor == 0 {
		description.WaitingRequest = waiting
		intent, err := s.fanoutDeliveryPlanIntent(description, bucket.snapshot)
		if err != nil {
			return nil, empty, err
		}
		description.IntentDigest = intent
	}
	plan := &FanoutDeliveryPlan{state: &fanoutDeliveryPlanState{description: description}}
	batch, err := plan.Batch(int(bucket.description.Cursor / size))
	return batch, description, err
}

// initialResumePacket 业务作用：用原批次、两槽的有效观察和持久前缀生成相同的首次投递报文。
// 参数说明：
// - k：原布局键派生入口。
// - bucket：已经配对的原快照、提交与当前窗口。
// - material：完整原正文及创建账。
// - batch：以原计划摘要派生的当前批次。
// - plan：原全部目标及同桶键。
// - proofAt：最终普通槽确认时刻。
// - budget：最终普通槽复验开始时的原剩余毫秒数。
// 返回：有界的同槽写入材料。编码、键或范围不符时拒绝，无 Redis 写入。
func (s *runtimeProfileState) initialResumePacket(k *Keyspace, bucket *initialDeliveryBucket, material *initialResumeMaterial,
	batch *FanoutDeliveryBatchRequest, plan FanoutDeliveryPlanDescription, proofAt, budget int64,
) ([]string, []any, error) {
	begin, d, cfg := material.begin, bucket.description, s.description.Config
	index, err := k.Fanout(begin.Bucket)
	if err != nil {
		return nil, nil, err
	}
	names := []string{
		"fanoutId", "rootRunId", "rootAttempt", "snapshotId", "snapshotPayload", "workerName", "contractRevision",
		"schemaId", "wireCodec", "shardTotal", "fanoutReceiptTimeoutMs", "fanoutReceiptMaxRetries", "failurePolicy",
		"createTimeoutMs", "rootJobName", "rootScheduleShard", "schedulerQualifier",
	}
	root := map[string]string{
		"beginIntentDigest":       bucket.beginDigest,
		"rootPrepareIntentDigest": bucket.prepare,
		"commitIntentDigest":      bucket.commitDigest,
		"shardPlanDigest":         material.planDigest,
		"shardPlanBatchSize":      strconv.FormatInt(int64(plan.BatchSize), 10),
		"shardPlanBatchCount":     strconv.FormatInt(int64(plan.BatchCount), 10),
		"shardPlanPayloadBytes":   strconv.FormatInt(material.payloadBytes, 10),
		"createDeadlineAt":        strconv.FormatInt(d.CreateDeadlineAt, 10),
	}
	for i, name := range names {
		root[name] = begin.Arguments[i]
	}
	request := batch.description
	runs := make([]string, 0, len(plan.Targets))
	for _, target := range plan.Targets {
		runs = append(runs, target.ShardRunID)
	}
	body, err := marshalFanoutDeliveryPacket(fanoutDeliveryPacket{
		RootProof:         bucket.proof,
		RootProofDigest:   bucket.proofDigest,
		PlanIntent:        plan.IntentDigest,
		BatchIntent:       request.IntentDigest,
		Index:             request.Index,
		Start:             request.Start,
		Count:             request.Count,
		Total:             plan.ShardTotal,
		Root:              root,
		Members:           material.members,
		AddBatchSize:      plan.BatchSize,
		AddMarkers:        material.addMarkers,
		ShardRunIDs:       runs,
		Previous:          bucket.priorBatches,
		WaitDeadline:      strconv.FormatInt(d.WaitDeadlineAt, 10),
		CommittedAt:       strconv.FormatInt(d.CommittedAt, 10),
		CompletionID:      d.CommitEventID,
		OrdinaryProofAt:   strconv.FormatInt(proofAt, 10),
		ProofBudgetMillis: budget,
		MinimumBucketNow:  strconv.FormatInt(d.BucketObservedAt, 10),
		PriorWaitingAt:    strconv.FormatInt(d.OrdinaryObservedAt, 10),
		ReceiptTimeout:    strconv.FormatInt(begin.ReceiptTimeoutMillis, 10),
		StartDelay:        strconv.FormatInt(cfg.MinScanIntervalMillis, 10),
		LeaseMillis:       strconv.FormatInt(cfg.LeaseMillis, 10),
		Protocol:          strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		SingleLimit:       cfg.MaxParameterBytes,
		ParameterBytes:    material.payloadBytes,
		DriftMillis:       cfg.ClockDriftAllowanceMillis,
	})
	if err != nil {
		return nil, nil, err
	}
	keys := append([]string(nil), request.Keys...)
	keys = append(keys, index.Roots, index.Completion)
	keys = append(keys, plan.Keys[2:]...)
	keys = append(keys, index.Ready, index.Leases)
	args := make([]any, 0, len(request.Arguments)+1)
	for _, value := range request.Arguments {
		args = append(args, value)
	}
	return keys, append(args, body), nil
}
