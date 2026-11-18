package job

import (
	"encoding/json"
	"strconv"
)

const MaxFanoutAcceptPacketBytes = 32 * 1024 * 1024

type fanoutAcceptPacket struct {
	Root             map[string]string
	Shard            map[string]string
	Snapshot         string
	ParameterPayload string
	Proof            string
	ProofDigest      string
	MinimumCursor    int32
	Total            int32
	BatchSize        int32
	SeenState        string
	ReceivedBy       string
	ReceivedAt       string
	StartVisibleAt   string
	RootNow          string
	TargetNow        string
	TargetUntil      string
	WaitDeadline     string
	CommittedAt      string
	CompletionID     string
	ShardRunID       string
	ProofBudget      int64
	Drift            int64
}

// fanoutAcceptPacket 业务作用：将同次当前权威与原快照、参数字节固定为最终桶材料，读后替换不能绕过原子裁决。
// 参数说明：
// - request：本catalog已固定的原接收请求。
// - proof：本次完整读取的原普通根合同。
// - root：同次普通根WAITING_CHILDREN完整只读观察。
// - target：同次唯一当前目标及有限有效截止。
// - material：本次完整原分片、规范快照与参数见证。
// - budget：原总预算的剩余毫秒，不重新计时。
// 返回：保留原五键十二参数前缀的十键十三参数材料，完整JSON不超过32MiB；不访问Redis或输出原正文。
func (s *runtimeProfileState) fanoutAcceptPacket(request *fanoutAcceptRequestState, proof *FanoutDeliveryRootProofRecord, root *FanoutAcceptRootVerification, target *FanoutAcceptTargetVerification, material *fanoutAcceptMaterial, budget int64) ([]string, []any, error) {
	d := request.description
	n := d.Notification
	codec, _ := d.WireCodec.WireName()
	rootFields := map[string]string{
		"fanoutId":                n.FanoutID,
		"rootRunId":               d.RootRunID,
		"rootAttempt":             strconv.FormatInt(int64(proof.description.RootAttempt), 10),
		"rootJobName":             proof.description.Arguments[7],
		"rootScheduleShard":       strconv.FormatUint(uint64(proof.description.RootScheduleShard), 10),
		"snapshotId":              d.SnapshotID,
		"workerName":              n.Receiver.WorkerName,
		"contractRevision":        strconv.FormatInt(n.Receiver.ContractRevision, 10),
		"schemaId":                n.Receiver.SchemaID,
		"wireCodec":               codec,
		"shardTotal":              strconv.FormatInt(int64(d.ShardTotal), 10),
		"schedulerQualifier":      n.Receiver.Qualifier,
		"rootPrepareIntentDigest": proof.description.Arguments[35],
		"beginIntentDigest":       material.beginDigest,
		"commitIntentDigest":      proof.description.Arguments[15],
		"shardPlanDigest":         material.rootFields[3],
		"createDeadlineAt":        proof.description.Arguments[17],
		"createTimeoutMs":         proof.description.Arguments[24],
		"shardPlanBatchSize":      strconv.FormatInt(int64(s.description.Config.FanoutDeliveryBatchSize), 10),
		"shardPlanBatchCount":     strconv.FormatInt((int64(d.ShardTotal)-1)/int64(s.description.Config.FanoutDeliveryBatchSize)+1, 10),
	}
	for i, name := range []string{"fanoutReceiptTimeoutMs", "fanoutReceiptMaxRetries", "failurePolicy", "shardPlanDigest", "shardPlanPayloadBytes", "deliveryPlanIntentDigest"} {
		rootFields[name] = material.rootFields[i]
	}
	shardFields := map[string]string{
		"fanoutId":                n.FanoutID,
		"rootRunId":               d.RootRunID,
		"snapshotId":              d.SnapshotID,
		"workerName":              n.Receiver.WorkerName,
		"contractRevision":        strconv.FormatInt(n.Receiver.ContractRevision, 10),
		"schemaId":                n.Receiver.SchemaID,
		"wireCodec":               codec,
		"shardIndex":              strconv.FormatInt(n.Seq, 10),
		"seq":                     strconv.FormatInt(n.Seq, 10),
		"shardTotal":              strconv.FormatInt(int64(d.ShardTotal), 10),
		"executionKey":            n.ExecutionKey,
		"targetNodeIdentity":      n.Receiver.Identity.NodeIdentity,
		"targetStartupId":         n.Receiver.Identity.StartupID,
		"targetHeartbeatRevision": strconv.FormatInt(d.TargetHeartbeatRevision, 10),
		"originExecutorId":        d.OriginExecutorID,
		"schedulerQualifier":      n.Receiver.Qualifier,
		"protocolVersion":         strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		"assignmentEpoch":         strconv.FormatInt(n.AssignmentEpoch, 10),
		"assignmentCount":         strconv.FormatInt(int64(d.AssignmentCount), 10),
		"receiptRetryCount":       strconv.FormatInt(int64(d.ReceiptRetryCount), 10),
		"readyWakeupCount":        strconv.FormatInt(int64(d.ReadyWakeupCount), 10),
		"inboxMessageId":          n.MessageID,
		"receiptDeadlineAt":       strconv.FormatInt(d.ReceiptDeadlineAt, 10),
		"attempt":                 "0",
	}
	state, _ := material.record.description.State.WireName()
	packet := fanoutAcceptPacket{
		Root:             rootFields,
		Shard:            shardFields,
		Snapshot:         material.snapshot,
		ParameterPayload: material.record.description.ParameterPayload,
		Proof:            proof.material,
		ProofDigest:      proof.description.ProofDigest,
		MinimumCursor:    proof.description.DeliveryCursor,
		Total:            d.ShardTotal,
		BatchSize:        s.description.Config.FanoutDeliveryBatchSize,
		SeenState:        state,
		ReceivedBy:       material.receivedBy,
		ReceivedAt:       strconv.FormatInt(material.receivedAt, 10),
		StartVisibleAt:   strconv.FormatInt(material.record.description.StartVisibleAt, 10),
		RootNow:          strconv.FormatInt(root.description.Root.RedisNow, 10),
		TargetNow:        strconv.FormatInt(target.description.RedisNow, 10),
		TargetUntil:      strconv.FormatInt(target.description.ValidUntil, 10),
		WaitDeadline:     strconv.FormatInt(root.description.Root.WaitDeadlineAt, 10),
		CommittedAt:      strconv.FormatInt(proof.description.CommittedAt, 10),
		CompletionID:     proof.description.CompletionID,
		ShardRunID:       n.ShardRunID,
		ProofBudget:      budget,
		Drift:            s.description.Config.ClockDriftAllowanceMillis,
	}
	// 大正文都是规范Base64，先剥离后准确预检JSON预算，避免先分配超量完整编码副本。
	bounded := packet
	encodedBytes := len(packet.Snapshot) + len(packet.ParameterPayload)
	bounded.Snapshot, bounded.ParameterPayload = "", ""
	metadata, err := json.Marshal(bounded)
	if err != nil || encodedBytes > MaxFanoutAcceptPacketBytes || len(metadata) > MaxFanoutAcceptPacketBytes-encodedBytes {
		return nil, nil, ErrFanoutAcceptMaterial
	}
	body, err := json.Marshal(packet)
	if err != nil || len(body) > MaxFanoutAcceptPacketBytes {
		return nil, nil, ErrFanoutAcceptMaterial
	}
	indices, err := (&Keyspace{
		state: s.layout.keyspace,
	}).Fanout(n.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutAcceptMaterial
	}
	keys := append([]string{}, d.Keys[:]...)
	keys = append(keys, d.InboxKey, d.NotifyChannel, indices.Roots, indices.Completion, indices.Leases)
	args := make([]any, 0, 13)
	for _, value := range d.Arguments {
		args = append(args, value)
	}
	args = append(args, string(body))
	return keys, args, nil
}
