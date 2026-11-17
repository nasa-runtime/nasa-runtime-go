package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

var (
	ErrFanoutPhysicalCancelCleanupPlan         = errors.New("nadis/job: physical cancellation cleanup plan rejected")
	ErrFanoutPhysicalCancelCleanupBatchRequest = errors.New("nadis/job: physical cancellation cleanup batch declaration rejected")
)

type FanoutPhysicalCancelCleanupPlanDescription struct {
	Cleanup      FanoutCancelCleanupRequestDescription
	Finalization FanoutCancelFinalizationProofDescription
	IntentDigest string
}

type FanoutPhysicalCancelCleanupPlan struct {
	state *fanoutPhysicalCancelCleanupPlanState
}

type fanoutPhysicalCancelCleanupPlanState struct {
	cleanup *fanoutCancelCleanupRequestState
	proof   *fanoutCancelFinalizationProofState
	intent  string
}

type FanoutPhysicalCancelCleanupBatchRequestDescription struct {
	PlanIntentDigest    string
	CleanupIntentDigest string
	RootOrigin          State
	Index               int32
	Start               int32
	Count               int32
	Keys                []string
	Shards              []FanoutCancelShardMetadata
	IntentDigest        string
}

type FanoutPhysicalCancelCleanupBatchRequest struct {
	state       *fanoutPhysicalCancelCleanupPlanState
	description FanoutPhysicalCancelCleanupBatchRequestDescription
}

// NewFanoutPhysicalCancelCleanupPlan 业务作用：冻结真实全物理取消的完整终态、已知对账与原清理批量，保持等待或创建两类原始普通根责任。
// 参数说明：
// - request：本私有来源及完整配置下由真实持久标记构造的清理请求，只允许全物理取消来源。
// 返回：完整纯内存计划；来源、范围、终态或坐标不成立拒绝。不访问Redis、读取时钟、占Source、删除记录、延长保留期、清旧未知或证明当前游标和共享inbox归属。
func (p *RuntimeProfile) NewFanoutPhysicalCancelCleanupPlan(request *FanoutCancelCleanupRequest) (*FanoutPhysicalCancelCleanupPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.reconciled == nil {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	r := request.state
	c := r.reconciled
	// 不同取消域对物理片的历史证明不同，共同清理描述不能把缺席或原Add计划转换为全物理删除材料。
	if c.keyspace != s.layout.keyspace || c.config != s.description.Config || c.physical == nil || c.creating != nil || c.absent != nil ||
		fanoutCancelCleanupBeginning(c) == nil || c.physical.request == nil || c.physical.request.finalized == nil ||
		c.physical.request.finalized.proof == nil || c.physical.request.finalized.proof.batch == nil {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	proof := c.physical.request.finalized.proof
	if proof.batch.keyspace != s.layout.keyspace || proof.batch.config != s.description.Config {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	v, err := (&FanoutCancelFinalizationProof{state: proof}).Description()
	if err != nil {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	old, batch := r.description, v.Batch
	total := int(old.ShardTotal)
	if total < 0 || total > 1024 || old.BatchSize != s.description.Config.FanoutCleanupBatchSize || old.BatchSize < 1 ||
		batch.Start != 0 || int(batch.Count) != total || len(batch.Shards) != total || len(batch.Keys) != 7+2*total || len(v.Keys) != 5+total ||
		batch.Root.FanoutID != old.FanoutID || batch.Root.RootRunID != old.RootRunID || batch.Root.RootAttempt != old.RootAttempt ||
		batch.Root.RootJobName != old.RootJobName || batch.Root.RootScheduleShard != old.RootScheduleShard ||
		batch.Root.ShardTotal != old.ShardTotal || batch.Root.Bucket != old.FanoutBucket {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	expectedBatches := int32(0)
	if total > 0 {
		expectedBatches = (old.ShardTotal-1)/old.BatchSize + 1
	}
	if old.BatchCount != expectedBatches {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	for index, key := range old.Keys {
		if batch.Keys[index] != key {
			return nil, ErrFanoutPhysicalCancelCleanupPlan
		}
	}
	k := &Keyspace{state: c.keyspace}
	for index, member := range batch.Shards {
		terminal, terminalErr := member.State.Terminal()
		if !member.Exists || member.Seq != int64(index) || terminalErr != nil || !terminal || member.Owner != "" ||
			member.LeaseUntil != 0 || member.FinishedAt <= 0 || member.FinishedAt > batch.RedisNow {
			return nil, ErrFanoutPhysicalCancelCleanupPlan
		}
		shard, shardErr := k.FanoutShard(old.FanoutID, member.Seq)
		inbox, inboxErr := k.FanoutInbox(old.FanoutID, member.TargetNodeIdentity)
		execution, executionErr := k.ExecutionKey(old.FanoutID, member.Seq)
		// 只有同一原序成员的规范坐标可以进入计划，不能用历史目标名指向其它片或其它桶。
		if shardErr != nil || inboxErr != nil || executionErr != nil || member.ExecutionKey != execution ||
			batch.Keys[7+2*index] != shard || batch.Keys[8+2*index] != inbox || v.Keys[5+index] != shard {
			return nil, ErrFanoutPhysicalCancelCleanupPlan
		}
	}
	description := FanoutPhysicalCancelCleanupPlanDescription{
		Cleanup:      old,
		Finalization: v,
	}
	material, err := json.Marshal(struct {
		Config RuntimeConfig
		Plan   FanoutPhysicalCancelCleanupPlanDescription
	}{
		Config: s.description.Config,
		Plan:   description,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutPhysicalCancelCleanupPlan
	}
	digest := framedJobDigest("fanout_physical_cancel_cleanup_plan", s.layout.description.Fingerprint, string(material))
	return &FanoutPhysicalCancelCleanupPlan{state: &fanoutPhysicalCancelCleanupPlanState{
		cleanup: r,
		proof:   proof,
		intent:  hex.EncodeToString(digest[:]),
	}}, nil
}

// Description 业务作用：交付完整原终态、已知标记和清理批量的独立副本，不授予当前删除或解除保护的权威。
// 参数说明: 无。
// 返回：全部嵌套切片独立的计划描述；空句柄拒绝。历史纪元保持整数，不读取时钟或占用来源额度。
func (p *FanoutPhysicalCancelCleanupPlan) Description() (FanoutPhysicalCancelCleanupPlanDescription, error) {
	if p == nil || p.state == nil {
		return FanoutPhysicalCancelCleanupPlanDescription{}, ErrFanoutPhysicalCancelCleanupPlan
	}
	v, err := (&FanoutCancelFinalizationProof{state: p.state.proof}).Description()
	if err != nil {
		return FanoutPhysicalCancelCleanupPlanDescription{}, ErrFanoutPhysicalCancelCleanupPlan
	}
	return FanoutPhysicalCancelCleanupPlanDescription{
		Cleanup:      p.state.cleanup.description,
		Finalization: v,
		IntentDigest: p.state.intent,
	}, nil
}

// Batch 业务作用：按原清理批量冻结一个连续物理范围及对应共享inbox坐标，不能借批次编号跳过未来的持久游标门禁。
// 参数说明：
// - index：从零开始且小于原BatchCount的批次编号；零成员计划没有可生成的批次。
// 返回：只含原七控制坐标与本批shard/inbox对及完整成员的私有请求；非法范围或控制预算拒绝。纯内存不证明消息当前归属、游标、保留期或真实Handler退出，不执行XACK/XDEL或删除。
func (p *FanoutPhysicalCancelCleanupPlan) Batch(index int) (*FanoutPhysicalCancelCleanupBatchRequest, error) {
	if p == nil || p.state == nil || index < 0 || int64(index) >= int64(p.state.cleanup.description.BatchCount) {
		return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	s := p.state
	v := s.cleanup.description
	start := int32(index) * v.BatchSize
	count := min(v.BatchSize, v.ShardTotal-start)
	batch := s.proof.batch.description
	description := FanoutPhysicalCancelCleanupBatchRequestDescription{
		PlanIntentDigest:    s.intent,
		CleanupIntentDigest: v.IntentDigest,
		RootOrigin:          v.RootOrigin,
		Index:               int32(index),
		Start:               start,
		Count:               count,
		Keys:                append([]string{}, v.Keys[:]...),
		Shards:              append([]FanoutCancelShardMetadata{}, batch.Shards[start:start+count]...),
	}
	description.Keys = append(description.Keys, batch.Keys[7+2*start:7+2*(start+count)]...)
	material, err := json.Marshal(description)
	if err != nil || len(material) > MaxFanoutCancelBatchBytes {
		return nil, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	digest := framedJobDigest("fanout_physical_cancel_cleanup_batch", s.intent, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutPhysicalCancelCleanupBatchRequest{
		state:       s,
		description: description,
	}, nil
}

// Description 业务作用：交付本批完整原成员与有序控制坐标，副本变化不改变计划或共享inbox的历史目标。
// 参数说明: 无。
// 返回：独立切片和标量副本；空句柄拒绝。当前消息缺席、其它group的PEL及整stream寿命都不能从此历史描述推断。
func (r *FanoutPhysicalCancelCleanupBatchRequest) Description() (FanoutPhysicalCancelCleanupBatchRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutPhysicalCancelCleanupBatchRequestDescription{}, ErrFanoutPhysicalCancelCleanupBatchRequest
	}
	v := r.description
	v.Keys = append([]string{}, v.Keys...)
	v.Shards = append([]FanoutCancelShardMetadata{}, v.Shards...)
	return v, nil
}

// String 业务作用：默认格式化不展开原全物理终态、标记、路由或清理意图。
// 参数说明: 无。
// 返回：固定计划类别。
func (p FanoutPhysicalCancelCleanupPlan) String() string {
	return "job.FanoutPhysicalCancelCleanupPlan"
}

// GoString 业务作用：详细格式化保持原物理成员与普通根责任链私有。
// 参数说明: 无。
// 返回：固定计划类别。
func (p FanoutPhysicalCancelCleanupPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录物理终态、token、消息或共享inbox坐标。
// 参数说明: 无。
// 返回：固定字符串属性，不访问Redis或清除未知。
func (p FanoutPhysicalCancelCleanupPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：默认格式化不暴露本批原消息、成员或坐标。
// 参数说明: 无。
// 返回：固定批次请求类别。
func (r FanoutPhysicalCancelCleanupBatchRequest) String() string {
	return "job.FanoutPhysicalCancelCleanupBatchRequest"
}

// GoString 业务作用：详细格式化不展开原终态控制材料。
// 参数说明: 无。
// 返回：固定批次请求类别。
func (r FanoutPhysicalCancelCleanupBatchRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志保持批次范围、路由与意图私有。
// 参数说明: 无。
// 返回：固定字符串属性，不授予消息确认或删除权。
func (r FanoutPhysicalCancelCleanupBatchRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
