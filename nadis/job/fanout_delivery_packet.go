package job

import (
	"encoding/json"
	"strconv"
)

type fanoutDeliveryKnownBatch struct {
	Index  int32
	Marker string
}

type fanoutDeliveryPacket struct {
	RootProof         string
	RootProofDigest   string
	PlanIntent        string
	BatchIntent       string
	Index             int32
	Start             int32
	Count             int32
	Total             int32
	Root              map[string]string
	AddBatchSize      int32
	AddMarkers        []string
	Members           [][]string
	ShardRunIDs       []string
	Previous          []fanoutDeliveryKnownBatch
	WaitDeadline      string
	CommittedAt       string
	CompletionID      string
	OrdinaryProofAt   string
	ProofBudgetMillis int64
	MinimumBucketNow  string
	PriorWaitingAt    string
	ReceiptTimeout    string
	StartDelay        string
	LeaseMillis       string
	Protocol          string
	SingleLimit       int32
	ParameterBytes    int64
	DriftMillis       int64
}

// bindFanoutDelivery 业务作用：在任何I/O前固定同一原创建计划与连续已知前批，公开游标或另一等待历史不能替代本链。
// 参数说明：
// - batch：原纯计划内的固定批次。
// - original：原完整Add参数计划，实际调用显式承担其正文责任。
// - previous：首批为空，后批为同一私有计划的真实完整前批确认。
// 返回：私有计划与前批；来源、完整配置、Begin、原摘要或连续范围不符整体拒绝，不占Source。
func (s *runtimeProfileState) bindFanoutDelivery(batch *FanoutDeliveryBatchRequest, original *FanoutAddShardsRequest, previous *FanoutDeliveryResult) (*fanoutDeliveryPlanState, *fanoutDeliveryConfirmation, error) {
	if batch == nil || batch.state == nil || batch.state.waiting == nil || original == nil || original.state == nil || len(original.state.batches) == 0 {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	p := batch.state
	c := p.waiting.committed
	a := original.state
	if c == nil ||
		c.begun == nil ||
		p.config != s.description.Config ||
		c.config != s.description.Config ||
		c.begun.prepared.declaration.keyspace != s.layout.keyspace ||
		a.batches[0].config != s.description.Config ||
		a.batches[0].begun != c.begun ||
		a.description.PlanDigest != p.waiting.description.PlanDigest ||
		a.description.ShardTotal != p.description.ShardTotal ||
		a.description.BatchSize != p.description.BatchSize ||
		a.description.BatchCount != p.description.BatchCount ||
		a.description.PayloadBytes != c.request.PayloadBytes {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	v := batch.description
	if v.PlanIntentDigest != p.description.IntentDigest ||
		v.Count <= 0 ||
		v.Start != v.Index*p.description.BatchSize ||
		v.Count != min(p.description.BatchSize, p.description.ShardTotal-v.Start) {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	if v.Index == 0 {
		if previous != nil {
			return nil, nil, ErrFanoutDeliveryRequest
		}
		return p, nil, nil
	}
	// 裸持久cursor不证明调用方已承担前批消息；只能沿真实已知私有确认推进下一范围。
	if previous == nil || previous.delivered == nil || previous.description == nil {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	prior := previous.delivered
	if prior.plan != p ||
		prior.request.Index+1 != v.Index ||
		prior.description.NextCursor != v.Start ||
		prior.description.Completed ||
		(prior.description.Code != FanoutDeliveryOK && prior.description.Code != FanoutDeliveryAdopted) {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	return p, prior, nil
}

// fanoutDeliveryPacket 业务作用：把原参数身份、全部已知投递账与普通根当前证据绑定到同桶写入材料。
// 参数说明：
// - batch：已完成私有绑定的固定批次。
// - original：与原Commit一致的完整Add计划。
// - previous：同一原计划已知前批的不可变链。
// - ordinaryNow：本次只读普通根完整确认的正精确Redis时刻。
// - proofBudgetMillis：原调用deadline在普通根证明开始时的剩余毫秒，限制跨槽正向时差，不重新计时。
// 返回：原共同键参数前缀后追加完整有界证明及同桶只读ready坐标；最多32MiB，不访问Redis，编码由调用方持有的Source责任覆盖。
func (s *runtimeProfileState) fanoutDeliveryPacket(batch *FanoutDeliveryBatchRequest, original *fanoutAddShardsRequestState, previous *fanoutDeliveryConfirmation, ordinaryNow, proofBudgetMillis int64) ([]string, []any, error) {
	p := batch.state
	w := p.waiting
	preparedKeys, preparedArgs, err := s.fanoutRootPreparePlan(w.committed.begun.prepared)
	if err != nil || len(preparedKeys) != 6 {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	begin := s.fanoutBeginArguments(w.committed.begun, preparedArgs[17].(string))
	fields := []string{
		"fanoutId",
		"rootRunId",
		"rootAttempt",
		"snapshotId",
		"snapshotPayload",
		"workerName",
		"contractRevision",
		"schemaId",
		"wireCodec",
		"shardTotal",
		"fanoutReceiptTimeoutMs",
		"fanoutReceiptMaxRetries",
		"failurePolicy",
		"createTimeoutMs",
		"rootJobName",
		"rootScheduleShard",
		"schedulerQualifier",
	}
	root := make(map[string]string, len(fields)+7)
	for i, name := range fields {
		root[name] = begin[i].(string)
	}
	root["beginIntentDigest"] = begin[17].(string)
	root["rootPrepareIntentDigest"] = preparedArgs[17].(string)
	root["commitIntentDigest"] = w.description.CommitIntentDigest
	root["shardPlanDigest"] = w.description.PlanDigest
	root["shardPlanBatchSize"] = strconv.FormatInt(int64(original.description.BatchSize), 10)
	root["shardPlanBatchCount"] = strconv.FormatInt(int64(original.description.BatchCount), 10)
	root["shardPlanPayloadBytes"] = strconv.FormatInt(original.description.PayloadBytes, 10)
	root["createDeadlineAt"] = strconv.FormatInt(w.description.PreparedDeadlineAt, 10)
	rootProof, rootProofDigest, err := s.fanoutDeliveryRootProof(w)
	if err != nil {
		return nil, nil, err
	}
	packet := fanoutDeliveryPacket{
		RootProof:         rootProof,
		RootProofDigest:   rootProofDigest,
		PlanIntent:        p.description.IntentDigest,
		BatchIntent:       batch.description.IntentDigest,
		Index:             batch.description.Index,
		Start:             batch.description.Start,
		Count:             batch.description.Count,
		Total:             p.description.ShardTotal,
		Root:              root,
		AddBatchSize:      original.description.BatchSize,
		WaitDeadline:      strconv.FormatInt(w.description.WaitDeadlineAt, 10),
		CommittedAt:       strconv.FormatInt(w.description.CommittedAt, 10),
		CompletionID:      w.description.CompletionID,
		OrdinaryProofAt:   strconv.FormatInt(ordinaryNow, 10),
		ProofBudgetMillis: proofBudgetMillis,
		MinimumBucketNow:  strconv.FormatInt(w.description.CommittedAt, 10),
		PriorWaitingAt:    strconv.FormatInt(p.description.WaitingConfirmation.RedisNow, 10),
		ReceiptTimeout:    strconv.FormatInt(p.description.Beginning.ReceiptTimeoutMillis, 10),
		StartDelay:        strconv.FormatInt(s.description.Config.MinScanIntervalMillis, 10),
		LeaseMillis:       strconv.FormatInt(s.description.Config.LeaseMillis, 10),
		Protocol:          strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10),
		SingleLimit:       s.description.Config.MaxParameterBytes,
		ParameterBytes:    original.description.PayloadBytes,
		DriftMillis:       s.description.Config.ClockDriftAllowanceMillis,
	}
	if previous != nil {
		packet.MinimumBucketNow = strconv.FormatInt(previous.description.RedisNow, 10)
	}
	for _, target := range p.description.Targets {
		packet.ShardRunIDs = append(packet.ShardRunIDs, target.ShardRunID)
	}
	for _, b := range original.batches {
		packet.AddMarkers = append(packet.AddMarkers, fanoutAddShardsBatchDigest(b))
		v := b.description
		for i := range int(v.Count) {
			packet.Members = append(packet.Members, append([]string{}, v.Arguments[4+i*15:4+(i+1)*15]...))
		}
	}
	packet.Previous = make([]fanoutDeliveryKnownBatch, batch.description.Index)
	for prior := previous; prior != nil; prior = prior.previous {
		index := prior.request.Index
		if index < 0 || index >= batch.description.Index || packet.Previous[index].Marker != "" || prior.plan != p {
			return nil, nil, ErrFanoutDeliveryRequest
		}
		packet.Previous[index] = fanoutDeliveryKnownBatch{
			Index:  index,
			Marker: prior.marker,
		}
	}
	for _, known := range packet.Previous {
		if known.Marker == "" {
			return nil, nil, ErrFanoutDeliveryRequest
		}
	}
	body, err := marshalFanoutDeliveryPacket(packet)
	if err != nil {
		return nil, nil, err
	}
	keys := append([]string{}, batch.description.Keys...)
	keys = append(keys, w.committed.request.Keys[1], w.committed.request.Keys[2])
	keys = append(keys, p.description.Keys[2:]...)
	indices, err := (&Keyspace{
		state: s.layout.keyspace,
	}).Fanout(p.description.Beginning.Bucket)
	if err != nil {
		return nil, nil, ErrFanoutDeliveryRequest
	}
	// 已接收前缀的 Ready 必须与原回执互斥且分数精确，显式传同桶键以保留 Cluster 键声明。
	keys = append(keys, indices.Ready, indices.Leases)
	args := make([]any, 0, len(batch.description.Arguments)+1)
	for _, v := range batch.description.Arguments {
		args = append(args, v)
	}
	args = append(args, body)
	return keys, args, nil
}

// marshalFanoutDeliveryPacket 业务作用：在形成共享首投命令之前核对全部原正文与控制字段的编码预算。
// 参数说明：
// - packet：已经按原范围冻结的发布材料。
// 返回：有界完整 JSON 或输入拒绝，过量正文不会先被整体编码。
func marshalFanoutDeliveryPacket(packet fanoutDeliveryPacket) (string, error) {
	// 大正文已是原计划冻结的标准Base64，JSON不会再转义它；先剥离正文核对准确编码预算，避免完整Marshal后才发现超量。
	bounded := packet
	bounded.Root = make(map[string]string, len(packet.Root))
	for name, value := range packet.Root {
		bounded.Root[name] = value
	}
	encodedBytes := len(bounded.Root["snapshotPayload"])
	if encodedBytes > MaxFanoutDeliveryPlanBytes {
		return "", ErrFanoutDeliveryRequest
	}
	bounded.Root["snapshotPayload"] = ""
	bounded.Members = make([][]string, len(packet.Members))
	for i, member := range packet.Members {
		if len(member) != 15 || len(member[14]) > MaxFanoutDeliveryPlanBytes-encodedBytes {
			return "", ErrFanoutDeliveryRequest
		}
		encodedBytes += len(member[14])
		bounded.Members[i] = append([]string{}, member...)
		bounded.Members[i][14] = ""
	}
	metadata, err := json.Marshal(bounded)
	if err != nil || len(metadata) > MaxFanoutDeliveryPlanBytes-encodedBytes {
		return "", ErrFanoutDeliveryRequest
	}
	body, err := json.Marshal(packet)
	if err != nil || len(body) > MaxFanoutDeliveryPlanBytes || len(packet.Members) != int(packet.Total) {
		return "", ErrFanoutDeliveryRequest
	}
	return string(body), nil
}
