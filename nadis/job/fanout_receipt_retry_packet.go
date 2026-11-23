package job

import (
	"context"
	"strconv"
)

// packet 业务作用：保留原回执三键八参数前缀，冻结同槽当前根、原消息和持久发布安全门禁。
// 参数说明：
// - request：同原私有来源与完整运行配置的冻结定位材料，不接受公开描述恢复的写入包。
// 返回：九键三十一参数，改派另带当前inbox和分片RunID；总控制不超过32KiB，当前分配或身份不成立时纯拒绝。
func (s *fanoutReceiptRetrierState) packet(request *fanoutReceiptRetryRequestState) ([]string, []any, error) {
	profile := s.profile
	if request == nil || request.keyspace != profile.layout.keyspace || request.config != profile.description.Config {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	d, cfg := request.description, request.config
	// 改派后的回执重发只沿当前分配目标；旧首投消息不能代替当前inbox定位。
	if d.ShardTotal <= 0 || d.ShardTotal > MaxSnapshotMembers || d.ShardTotal > cfg.FanoutMaxMembers ||
		d.Seq < 0 || d.Seq >= int64(d.ShardTotal) || d.AssignmentEpoch < 0 ||
		d.AssignmentCount <= 0 || int64(d.AssignmentCount)-1 > d.AssignmentEpoch ||
		d.AssignmentEpoch > 0 && !d.FailurePolicy.permitsCapacityReassignment() ||
		d.ReceiptRetryCount < 0 || d.ReceiptDeadlineAt <= 0 {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	k := &Keyspace{state: profile.layout.keyspace}
	bucket, err := k.FanoutBucket(d.FanoutID)
	if err != nil || bucket != d.Bucket {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	expectedID, err := FanoutID(d.RootRunID, int64(d.RootAttempt))
	if err != nil || expectedID != d.FanoutID {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	rootShard, err := k.ScheduleShard(d.RootJobName)
	if err != nil || rootShard != d.RootScheduleShard {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	executionKey, err := k.ExecutionKey(d.FanoutID, d.Seq)
	if err != nil || executionKey != d.ExecutionKey {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	root, err := k.FanoutRoot(d.FanoutID)
	if err != nil {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	shard, err := k.FanoutShard(d.FanoutID, d.Seq)
	if err != nil {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	channel, err := k.FanoutNotifyChannel(bucket, d.TargetNodeIdentity)
	if err != nil || d.Keys != [3]string{shard, d.Keys[1], channel} {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	indices, err := k.Fanout(bucket)
	if err != nil || d.Keys[1] != indices.Receipts {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	keys := append([]string{}, d.Keys[:]...)
	keys = append(keys, root, indices.Ready, indices.Leases, indices.Roots, indices.Completion, indices.GC)
	codec, err := d.WireCodec.WireName()
	if err != nil {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	args := make([]any, 0, 31)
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
	)
	if d.AssignmentEpoch > 0 {
		inbox, err := k.FanoutInbox(d.FanoutID, d.TargetNodeIdentity)
		if err != nil {
			return nil, nil, ErrFanoutReceiptRetryRequest
		}
		runID, err := ShardRunID(d.FanoutID, d.Seq)
		if err != nil {
			return nil, nil, ErrFanoutReceiptRetryRequest
		}
		keys = append(keys, inbox)
		args = append(args, runID)
	}
	size := 0
	for _, key := range keys {
		size += len(key)
	}
	for _, value := range args {
		size += len(value.(string))
	}
	if size > MaxFanoutReceiptRetryRequestBytes {
		return nil, nil, ErrFanoutReceiptRetryRequest
	}
	return keys, args, nil
}

// fanoutControlContextClosed 业务作用：复验原工作链的共同门禁，节点停止后存活的旧 Handler 不能开启新的 Fanout 控制写入。
// 参数说明：
// - ctx：已经通过调用预算校验的原工作上下文。
// 返回：同原普通或共同执行域任一准入已关闭时为true；独立公开调用没有该标记，不伪造Redis权威或改变旧责任。
func fanoutControlContextClosed(ctx context.Context) bool {
	for _, key := range []any{ordinaryWorkAdmissionKey{}, runtimeHandlerAdmissionKey{}} {
		admission, _ := ctx.Value(key).(*ordinaryAdmission)
		if admission.closed() {
			return true
		}
	}
	return false
}
