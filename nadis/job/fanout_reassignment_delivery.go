package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"
)

//go:embed lua/deliver_reassigned_fanout_shard.lua
var deliverReassignedFanoutTemplate string

var deliverReassignedFanoutScript = strings.Replace(deliverReassignedFanoutTemplate, "-- PENDING_REASSIGNMENT", verifyPendingFanoutReassignmentScript, 1)

// FanoutReassignedDeliveryResult 记录当前改派代次的收件定位。采用已有消息时保持原回执期限。
type FanoutReassignedDeliveryResult struct {
	Code              FanoutDeliveryCode
	AssignmentEpoch   int64
	MessageID         string
	ReceiptDeadlineAt int64
	RedisNow          int64
}

// DeliverReassignedFanoutShard 业务作用：对改派后的当前代次建立持久收件消息及接收期限，然后通知该目标的原频道。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖真实来源确认、同桶发布与回执解释。
// - root：同一布局实际读取的已提交根，当前分片须处于既有首次投递序列内。
// - shard：同一布局实际读取的改派分片，须等待接收且目标、代次和物理执行身份仍相同。
// 返回：已发布或只读采用的当前代次收件定位；陈旧、部分发布或异常回执固定拒绝。原首次投递游标和旧消息不参与本次写入。
func (p *RuntimeProfile) DeliverReassignedFanoutShard(ctx context.Context, root *FanoutRootRecord, shard *FanoutShardRecord) (result FanoutReassignedDeliveryResult, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	keys, args, err := s.reassignedDeliveryPacket(root, shard)
	if err != nil {
		return result, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		return result, ErrFanoutReassignmentClosed
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutReassignedDeliveryResult{}, ErrFanoutDeliveryVerification
			if sent {
				err = ErrFanoutDeliveryUnknown
			}
		}
		if sent && err == ErrFanoutDeliveryUnknown {
			// 收件消息可能已写入，先保护关联准入和未决责任，避免自动再发一次。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		return result, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutReassignmentClosed
	}
	// 通知只由同桶当前代次写入授权。旧根或观察已被替换时，脚本在生成任何消息前退出。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, deliverReassignedFanoutScript, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutDeliveryUnknown
	} else {
		result, err = parseReassignedDeliveryReply(raw, *root.description, *shard.description)
	}
	completed = true
	return result, err
}

// reassignedDeliveryPacket 业务作用：把同一原布局的根和改派分片观察绑定到新目标的同桶发布位置。
// 参数说明：
// - root：实际根记录及冻结回执窗口。
// - shard：相同批次的正代次物理身份及目标。
// 返回：固定发布键及控制字段；来源或成员合同不一致时纯拒绝，参数正文不进入命令。
func (s *runtimeProfileState) reassignedDeliveryPacket(root *FanoutRootRecord, shard *FanoutShardRecord) ([]string, []any, error) {
	if root == nil || root.description == nil || shard == nil || shard.description == nil ||
		root.keyspace != s.layout.keyspace || shard.keyspace != s.layout.keyspace {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	r, row := root.description, shard.description
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) || row.State != StateAwaitingReceipt ||
		!r.FailurePolicy.permitsCapacityReassignment() || r.FanoutID != row.FanoutID || r.RootRunID != row.RootRunID || r.Bucket != row.Bucket ||
		r.WorkerName != row.WorkerName || r.ContractRevision != row.ContractRevision || r.SchemaID != row.SchemaID || r.WireCodec != row.WireCodec ||
		r.ShardTotal != row.ShardTotal || row.AssignmentEpoch <= 0 || row.AssignmentCount <= 0 || row.Seq < 0 || row.Seq >= int64(r.DeliveryCursor) ||
		row.Owner != "" || row.AttemptToken != "" || row.LeaseUntil != 0 || row.ReadyWakeupCount != 0 ||
		row.ReceiptRetryCount < 0 || row.ReceiptRetryCount > r.ReceiptMaxRetries || row.InboxMessageID == "" && row.ReceiptRetryCount != 0 {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, rootErr := k.FanoutRoot(r.FanoutID)
	shardKey, shardErr := k.FanoutShard(r.FanoutID, row.Seq)
	indexes, indexErr := k.Fanout(r.Bucket)
	inbox, inboxErr := k.FanoutInbox(r.FanoutID, row.TargetNodeIdentity)
	channel, channelErr := k.FanoutNotifyChannel(r.Bucket, row.TargetNodeIdentity)
	runID, runErr := ShardRunID(r.FanoutID, row.Seq)
	codec, codecErr := r.WireCodec.WireName()
	policy, policyErr := r.FailurePolicy.WireName()
	publish, publishErr := s.layout.description.PubSubMode.PublishCommand()
	if rootErr != nil || shardErr != nil || indexErr != nil || inboxErr != nil || channelErr != nil ||
		runErr != nil || codecErr != nil || policyErr != nil || publishErr != nil {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	keys := []string{rootKey, indexes.Receipts, shardKey, inbox, channel, indexes.Ready, indexes.Leases}
	args := []any{
		r.FanoutID, strconv.FormatInt(row.Seq, 10), strconv.FormatInt(row.AssignmentEpoch, 10), runID,
		strconv.FormatInt(r.ReceiptTimeoutMillis, 10), publish, r.SchedulerQualifier, r.RootRunID,
		strconv.FormatInt(int64(r.RootAttempt), 10), r.RootJobName, strconv.FormatUint(uint64(r.RootScheduleShard), 10),
		row.SnapshotID, r.WorkerName, strconv.FormatInt(r.ContractRevision, 10), r.SchemaID, codec,
		strconv.FormatInt(int64(r.ShardTotal), 10), row.ExecutionKey, strconv.FormatInt(int64(row.ProtocolVersion), 10),
		row.TargetNodeIdentity, row.TargetStartupID, strconv.FormatInt(row.TargetHeartbeatRevision, 10), strconv.FormatInt(int64(row.AssignmentCount), 10),
		row.InboxMessageID, strconv.FormatInt(row.ReceiptDeadlineAt, 10), policy,
	}
	return keys, args, nil
}

// parseReassignedDeliveryReply 业务作用：只接受现有代次的完整持久收件回执，保留新投递与只读采用的区别。
// 参数说明：
// - raw：同桶固定发布命令的响应。
// - root：原根投递窗口。
// - shard：冻结的当前物理分片和目标代次。
// 返回：有限发布结果或固定拒绝。已发送后无法解释的响应保留 Unknown。
func parseReassignedDeliveryReply(raw any, root FanoutRootRecordDescription, shard FanoutShardRecordDescription) (FanoutReassignedDeliveryResult, error) {
	var empty FanoutReassignedDeliveryResult
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 5 {
		return empty, ErrFanoutDeliveryUnknown
	}
	code, _ := fields[0].(string)
	if len(fields) == 1 {
		switch code {
		case "STALE":
			return empty, ErrFanoutReassignmentStale
		case "RECORD", "INCOMPLETE":
			return empty, ErrFanoutDeliveryRejected
		case "CLOCK_MISMATCH":
			return empty, ErrFanoutSnapshotClock
		}
	}
	if len(fields) != 5 || (code != string(FanoutDeliveryOK) && code != string(FanoutDeliveryAdopted)) {
		return empty, ErrFanoutDeliveryUnknown
	}
	epoch, epochErr := fanoutDueNumber(fields[1])
	message, msgOK := fields[2].(string)
	deadline, deadlineErr := fanoutDueNumber(fields[3])
	now, nowErr := fanoutDueNumber(fields[4])
	if epochErr != nil || epoch != shard.AssignmentEpoch || !msgOK || !manualFireStreamID(message) ||
		deadlineErr != nil || deadline < root.ReceiptTimeoutMillis || nowErr != nil || now <= 0 ||
		deadline-now > root.ReceiptTimeoutMillis || (code == string(FanoutDeliveryOK) && deadline-now != root.ReceiptTimeoutMillis) ||
		(shard.InboxMessageID != "" && (code != string(FanoutDeliveryAdopted) || message != shard.InboxMessageID || deadline != shard.ReceiptDeadlineAt)) {
		return empty, ErrFanoutDeliveryUnknown
	}
	return FanoutReassignedDeliveryResult{
		Code:              FanoutDeliveryCode(code),
		AssignmentEpoch:   epoch,
		MessageID:         message,
		ReceiptDeadlineAt: deadline,
		RedisNow:          now,
	}, nil
}
