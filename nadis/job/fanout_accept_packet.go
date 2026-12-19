package job

import (
	"encoding/json"
	"strconv"
)

const MaxFanoutAcceptPacketBytes = 32 * 1024 * 1024

type fanoutClaimPurpose uint8

const (
	fanoutPersistentClaim fanoutClaimPurpose = iota
	fanoutLocalClaim
	fanoutLoadClaim
)

type fanoutAcceptPacket struct {
	Root               map[string]string
	Shard              map[string]string
	Snapshot           string
	ParameterPayload   string
	Proof              string
	ProofDigest        string
	MinimumCursor      int32
	Total              int32
	BatchSize          int32
	SeenState          string
	ReceivedBy         string
	ReceivedAt         string
	StartVisibleAt     string
	RootNow            string
	TargetNow          string
	TargetUntil        string
	WaitDeadline       string
	CommittedAt        string
	CompletionID       string
	ShardRunID         string
	ProofBudget        int64
	Drift              int64
	Starting           bool   `json:",omitempty"`
	Loading            bool   `json:",omitempty"`
	OpenLocalWindow    bool   `json:",omitempty"`
	StartLease         string `json:",omitempty"`
	StartedAt          string `json:",omitempty"`
	StartIntent        string `json:",omitempty"`
	StartMaxAttempts   string `json:",omitempty"`
	StartRetryDelay    string `json:",omitempty"`
	StartSummaryLimit  string `json:",omitempty"`
	CapacityDeferredAt string `json:",omitempty"`
	PreviousFence      string `json:",omitempty"`
	RetiredToken       string `json:",omitempty"`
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
	return s.fanoutCurrentPacket(request, proof, root, target, material, budget, nil, fanoutPersistentClaim)
}

// fanoutStartPacket 业务作用：保留原领取九键二十三参数前缀，将同次完整证据与原执行控制一起交给最终桶裁决。
// 参数说明：
// - request：本catalog已固定的原领取请求。
// - proof：本次重新读取的原普通根投递合同。
// - root：当前普通根WAITING_CHILDREN完整只读观察。
// - target：当前唯一启动身份及有限登记窗口。
// - material：当前完整接收、重试或运行材料。
// - budget：原总预算毫秒，包含全部同次观察跨度。
// - purpose：区分持久回执和建立本地执行窗口的领取。
// 返回：同槽十二键二十五参数，JSON仍受32MiB总量约束；不读取Redis或授予业务permit。
func (s *runtimeProfileState) fanoutStartPacket(request *fanoutStartRequestState, proof *FanoutDeliveryRootProofRecord, root *FanoutAcceptRootVerification, target *FanoutAcceptTargetVerification, material *fanoutAcceptMaterial, budget int64, purpose fanoutClaimPurpose) ([]string, []any, error) {
	return s.fanoutCurrentPacket(request.accept, proof, root, target, material, budget, request, purpose)
}

// fanoutCurrentPacket 业务作用：统一封闭接收与领取的完整原字节证据，入口只改变其明确承担的执行控制。
// 参数说明：
// - request：原私有接收链。
// - proof：本次原普通根证明。
// - root：本次普通根当前等待确认。
// - target：本次当前目标及有效截止。
// - material：本次完整快照、参数及状态观察。
// - budget：原调用的固定总预算。
// - starting：仅内部领取入口携带原九键二十三参数，接收入口为空。
// - purpose：标明持久裁决、本地开窗或原持有者载荷读取，防止只读观察被解释为新的执行资格。
// 返回：对应封闭命令及有界JSON；过量拒绝，不复制多份超量正文或输出身份。
func (s *runtimeProfileState) fanoutCurrentPacket(request *fanoutAcceptRequestState, proof *FanoutDeliveryRootProofRecord, root *FanoutAcceptRootVerification, target *FanoutAcceptTargetVerification, material *fanoutAcceptMaterial, budget int64, starting *fanoutStartRequestState, purpose fanoutClaimPurpose) ([]string, []any, error) {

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
	if o := proof.native; o != nil {
		// 原生提交使用冻结快照与提交事件。扩展控制字段必须缺席，由原子复验再次确认。
		for _, name := range []string{"rootPrepareIntentDigest", "beginIntentDigest", "commitIntentDigest", "shardPlanDigest",
			"createTimeoutMs", "shardPlanBatchSize", "shardPlanBatchCount", "shardPlanPayloadBytes", "deliveryPlanIntentDigest"} {
			delete(rootFields, name)
		}
		rootFields["rootJobName"] = o.root.RootJobName
		rootFields["createDeadlineAt"] = strconv.FormatInt(o.root.CreateDeadlineAt, 10)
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
	if n.AssignmentEpoch > 0 {
		shardFields["attempt"] = strconv.FormatInt(int64(request.priorAttempt), 10)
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
	if material.retryAt > 0 {
		packet.Shard["retryNotBefore"] = strconv.FormatInt(material.retryAt, 10)
	}
	if starting != nil {
		packet.Starting = true
		packet.Loading = purpose == fanoutLoadClaim
		packet.OpenLocalWindow = purpose == fanoutLocalClaim
		packet.CapacityDeferredAt = material.capacityAt
		packet.Shard["readyWakeupCount"] = strconv.FormatInt(int64(material.record.description.ReadyWakeupCount), 10)
		packet.StartLease = strconv.FormatInt(s.description.Config.LeaseMillis, 10)
		packet.StartIntent = starting.description.IntentDigest
		definition := request.notification.receiver.definition.description
		packet.StartMaxAttempts = strconv.FormatInt(int64(definition.MaxAttempts), 10)
		packet.StartRetryDelay = strconv.FormatInt(definition.RetryDelayMillis, 10)
		packet.StartSummaryLimit = strconv.FormatInt(min(int64(s.description.Config.MaxResultSummaryBytes), int64(MaxRunFinishInputBytes)), 10)
		if n.AssignmentEpoch > 0 {
			packet.PreviousFence = strconv.FormatInt(material.fence, 10)
			if request.priorToken > 0 {
				packet.RetiredToken = strconv.FormatInt(request.priorToken, 10)
			}
		}
		if material.record.description.Attempt > 0 {
			packet.StartedAt = strconv.FormatInt(material.startedAt, 10)
			packet.Shard["attempt"] = strconv.FormatInt(int64(material.record.description.Attempt), 10)
			packet.Shard["attemptToken"] = material.record.description.AttemptToken
			packet.Shard["owner"] = material.record.description.Owner
			packet.Shard["leaseUntil"] = ""
			if material.record.description.State == StateRunning {
				packet.Shard["leaseUntil"] = strconv.FormatInt(material.record.description.LeaseUntil, 10)
			}
			packet.Shard["startedAt"] = packet.StartedAt
		}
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
	if starting != nil {
		keys := append([]string{}, starting.description.Keys[:]...)
		keys = append(keys, d.Keys[4], d.NotifyChannel, indices.Roots)
		args := make([]any, 0, 25)
		for _, value := range starting.description.Arguments {
			args = append(args, value)
		}
		args = append(args, string(body), d.Arguments[6])
		return keys, args, nil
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
