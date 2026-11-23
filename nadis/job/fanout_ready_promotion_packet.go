package job

import "strconv"

// packet 业务作用：将当前代次的唤醒坐标与同槽根、当前消息和恢复索引绑定，拒绝外来来源和不完整改派。
// 参数说明：
// - request：同原私有Keyspace和完整运行配置的冻结位置与历史见证。
// 返回：保留原三键八参数前缀的十键及至多四十参数，重开另附动作，来源、坐标或32KiB控制预算不成立时拒绝。
func (s *fanoutReadyPromoterState) packet(request *fanoutReadyPromotionRequestState) ([]string, []any, error) {
	profile := s.profile
	if request == nil || request.keyspace != profile.layout.keyspace || request.config != profile.description.Config {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	d, cfg := request.description, request.config
	// 改派次数只按当前代次解释，历史初投账不会被当作当前目标的消息证明。
	if d.ShardTotal <= 0 || d.ShardTotal > MaxSnapshotMembers || d.ShardTotal > cfg.FanoutMaxMembers ||
		d.Seq < 0 || d.Seq >= int64(d.ShardTotal) || d.AssignmentEpoch < 0 ||
		d.AssignmentCount <= 0 || int64(d.AssignmentCount)-1 > d.AssignmentEpoch ||
		d.AssignmentEpoch > 0 && !d.FailurePolicy.permitsCapacityReassignment() ||
		d.Attempt < 0 || d.ReceiptRetryCount < 0 || d.ReceiptDeadlineAt <= 0 || d.ReadyWakeupCount < 0 || d.StartVisibleAt <= 0 {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	k := &Keyspace{
		state: profile.layout.keyspace,
	}
	bucket, err := k.FanoutBucket(d.FanoutID)
	if err != nil || bucket != d.Bucket {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	expected, err := FanoutID(d.RootRunID, int64(d.RootAttempt))
	if err != nil || expected != d.FanoutID {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	rootShard, err := k.ScheduleShard(d.RootJobName)
	if err != nil || rootShard != d.RootScheduleShard {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	executionKey, err := k.ExecutionKey(d.FanoutID, d.Seq)
	if err != nil || executionKey != d.ExecutionKey {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	root, err := k.FanoutRoot(d.FanoutID)
	if err != nil {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	shard, err := k.FanoutShard(d.FanoutID, d.Seq)
	if err != nil {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	indexes, err := k.Fanout(bucket)
	if err != nil {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	notify, err := k.FanoutNotifyChannel(bucket, d.TargetNodeIdentity)
	if err != nil || d.Keys != [3]string{shard, indexes.Ready, notify} {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	inbox, err := k.FanoutInbox(d.FanoutID, d.TargetNodeIdentity)
	if err != nil {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	shardRun, err := ShardRunID(d.FanoutID, d.Seq)
	if err != nil {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	codec, err := d.WireCodec.WireName()
	if err != nil {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	keys := append([]string{}, d.Keys[:]...)
	keys = append(keys, root, indexes.Receipts, indexes.Leases, indexes.Roots, indexes.Completion, indexes.GC, inbox)
	args := make([]any, 0, 40)
	for _, value := range d.Arguments {
		args = append(args, value)
	}
	args = append(args,
		d.Qualifier,
		strconv.FormatInt(int64(d.ProtocolVersion), 10),
		d.Namespace,
		d.RootRunID,
		strconv.FormatInt(int64(d.RootAttempt), 10),
		d.RootJobName,
		strconv.FormatUint(uint64(d.RootScheduleShard), 10),
		d.SnapshotID,
		d.WorkerName,
		strconv.FormatInt(d.ContractRevision, 10),
		d.SchemaID,
		codec,
		strconv.FormatInt(int64(d.ShardTotal), 10),
		d.ExecutionKey,
		d.TargetNodeIdentity,
		d.TargetStartupID,
		strconv.FormatInt(int64(d.AssignmentCount), 10),
		d.InboxMessageID,
		strconv.FormatInt(cfg.FanoutMaxWaitMillis, 10),
		strconv.FormatInt(int64(cfg.FanoutDeliveryBatchSize), 10),
		strconv.FormatInt(int64(cfg.MaxParameterBytes), 10),
		strconv.FormatInt(int64(d.ReceiptRetryCount), 10),
		strconv.FormatInt(d.ReceiptDeadlineAt, 10),
		strconv.FormatInt(int64(d.Attempt), 10),
		d.AttemptToken,
		strconv.FormatInt(int64(d.ReadyWakeupCount), 10),
		strconv.FormatInt(d.StartVisibleAt, 10),
		d.OriginExecutorID,
		strconv.FormatInt(d.TargetHeartbeatRevision, 10),
		shardRun,
		strconv.FormatInt(int64(cfg.MaxResultSummaryBytes), 10),
	)
	if request.reopenCapacity {
		args = append(args, "REOPEN")
	}
	size := 0
	for _, key := range keys {
		size += len(key)
	}
	for _, arg := range args {
		size += len(arg.(string))
	}
	if size > MaxFanoutReadyPromotionRequestBytes {
		return nil, nil, ErrFanoutReadyPromotionRequest
	}
	return keys, args, nil
}
