package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
)

var (
	ErrFanoutCreatingCancelCleanupPlan         = errors.New("nadis/job: original creating cancellation cleanup plan rejected")
	ErrFanoutCreatingCancelCleanupBatchRequest = errors.New("nadis/job: original creating cancellation cleanup batch declaration rejected")
)

type FanoutCreatingCancelCleanupMember struct {
	Original                       FanoutCancelShardMetadata
	PlannedTargetNodeIdentity      string
	PlannedTargetStartupID         string
	PlannedTargetHeartbeatRevision int64
	PlannedOriginExecutorID        string
}

type FanoutCreatingCancelCleanupPlanDescription struct {
	Cleanup      FanoutCancelCleanupRequestDescription
	Finalization FanoutCreatingCancelFinalizationProofDescription
	Members      []FanoutCreatingCancelCleanupMember
	Keys         []string
	IntentDigest string
}

type FanoutCreatingCancelCleanupPlan struct {
	state *fanoutCreatingCancelCleanupPlanState
}

type fanoutCreatingCancelCleanupPlanState struct {
	cleanup *fanoutCancelCleanupRequestState
	proof   *fanoutCreatingCancelFinalizationProofState
	members []FanoutCreatingCancelCleanupMember
	keys    []string
	intent  string
}

type FanoutCreatingCancelCleanupBatchRequestDescription struct {
	PlanIntentDigest    string
	CleanupIntentDigest string
	RootOrigin          State
	Index               int32
	Start               int32
	Count               int32
	PhysicalCount       int32
	AbsentCount         int32
	Members             []FanoutCreatingCancelCleanupMember
	Keys                []string
	IntentDigest        string
}

type FanoutCreatingCancelCleanupBatchRequest struct {
	state       *fanoutCreatingCancelCleanupPlanState
	description FanoutCreatingCancelCleanupBatchRequestDescription
}

// NewFanoutCreatingCancelCleanupPlan 业务作用：保留原Add计划创建取消的物理终态与独立缺席责任，冻结完整账本、已知对账及原清理批量。
// 参数说明：
// - request：本私有来源及完整配置下的真实创建取消清理请求，必须具有独立缺席覆盖和完整原Add责任链。
// 返回：纯内存计划；其它取消域、来源、配置、原成员路由或覆盖不成立拒绝。不访问Redis、读取时钟、占Source、推进游标、删除记录或消息、重设计时或清除旧未知。
func (p *RuntimeProfile) NewFanoutCreatingCancelCleanupPlan(request *FanoutCancelCleanupRequest) (*FanoutCreatingCancelCleanupPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || request.state.reconciled == nil {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	r, c := request.state, request.state.reconciled
	// 独立缺席只由原Add计划及完整取消账授予；全物理创建与整桶缺席不能借共同描述转换来源。
	if c.keyspace != s.layout.keyspace || c.config != s.description.Config || c.creating == nil || c.physical != nil || c.absent != nil ||
		r.description.FinalizationKind != "CREATING" || r.description.RootOrigin != StateFanoutCreating ||
		c.creating.request == nil || c.creating.request.finalized == nil || c.creating.request.finalized.proof == nil ||
		fanoutCancelCleanupBeginning(c) == nil {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	proof := c.creating.request.finalized.proof
	if proof.publication == nil || proof.publication.batch == nil || proof.publication.plan == nil || len(proof.publication.plan.batches) == 0 ||
		proof.publication.batch.keyspace != s.layout.keyspace || proof.publication.batch.config != s.description.Config ||
		proof.publication.plan.batches[0].begun != c.creating.beginning {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	v, err := (&FanoutCreatingCancelFinalizationProof{state: proof}).Description()
	if err != nil {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	members, keys, err := s.fanoutCreatingCleanupMembers(r.description, proof, v)
	if err != nil {
		return nil, err
	}
	description := FanoutCreatingCancelCleanupPlanDescription{
		Cleanup:      r.description,
		Finalization: v,
		Members:      members,
		Keys:         keys,
	}
	material, err := json.Marshal(struct {
		Config RuntimeConfig
		Plan   FanoutCreatingCancelCleanupPlanDescription
	}{
		Config: s.description.Config,
		Plan:   description,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutCreatingCancelCleanupPlan
	}
	digest := framedJobDigest("fanout_creating_cancel_cleanup_plan", s.layout.description.Fingerprint, string(material))
	return &FanoutCreatingCancelCleanupPlan{state: &fanoutCreatingCancelCleanupPlanState{
		cleanup: r,
		proof:   proof,
		members: members,
		keys:    keys,
		intent:  hex.EncodeToString(digest[:]),
	}}, nil
}

// Description 业务作用：交付原物理与独立缺席证明、计划路由和规范坐标的独立副本，不把历史计划目标当作当前存在事实。
// 参数说明: 无。
// 返回：全部嵌套切片独立的完整描述；空句柄拒绝。Finalization保留原观察坐标，Keys与Members显式描述原计划目标，不授予当前删除、消息归属或解除保护的权威。
func (p *FanoutCreatingCancelCleanupPlan) Description() (FanoutCreatingCancelCleanupPlanDescription, error) {
	if p == nil || p.state == nil {
		return FanoutCreatingCancelCleanupPlanDescription{}, ErrFanoutCreatingCancelCleanupPlan
	}
	s := p.state
	v, err := (&FanoutCreatingCancelFinalizationProof{state: s.proof}).Description()
	if err != nil {
		return FanoutCreatingCancelCleanupPlanDescription{}, ErrFanoutCreatingCancelCleanupPlan
	}
	return FanoutCreatingCancelCleanupPlanDescription{
		Cleanup:      s.cleanup.description,
		Finalization: v,
		Members:      append([]FanoutCreatingCancelCleanupMember{}, s.members...),
		Keys:         append([]string{}, s.keys...),
		IntentDigest: s.intent,
	}, nil
}

// Batch 业务作用：按原清理批量冻结全成员连续范围，保留真实物理和独立缺席分类及各自原计划路由。
// 参数说明：
// - index：从零开始且小于原BatchCount的批次编号，不允许跳过未来的持久游标门禁。
// 返回：原七控制坐标与本批规范shard/inbox对及独立成员副本；范围或4MiB预算不成立拒绝。纯内存，不检查当前消息、推进游标、执行删除或清除旧未知。
func (p *FanoutCreatingCancelCleanupPlan) Batch(index int) (*FanoutCreatingCancelCleanupBatchRequest, error) {
	if p == nil || p.state == nil || index < 0 || int64(index) >= int64(p.state.cleanup.description.BatchCount) {
		return nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	s := p.state
	v := s.cleanup.description
	start := int32(index) * v.BatchSize
	count := min(v.BatchSize, v.ShardTotal-start)
	description := FanoutCreatingCancelCleanupBatchRequestDescription{
		PlanIntentDigest:    s.intent,
		CleanupIntentDigest: v.IntentDigest,
		RootOrigin:          v.RootOrigin,
		Index:               int32(index),
		Start:               start,
		Count:               count,
		Members:             append([]FanoutCreatingCancelCleanupMember{}, s.members[start:start+count]...),
		Keys:                append([]string{}, v.Keys[:]...),
	}
	description.Keys = append(description.Keys, s.keys[7+2*start:7+2*(start+count)]...)
	for _, member := range description.Members {
		if member.Original.Exists {
			description.PhysicalCount++
		} else {
			description.AbsentCount++
		}
	}
	material, err := json.Marshal(description)
	if err != nil || len(material) > MaxFanoutCancelBatchBytes {
		return nil, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	digest := framedJobDigest("fanout_creating_cancel_cleanup_batch", s.intent, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutCreatingCancelCleanupBatchRequest{
		state:       s,
		description: description,
	}, nil
}

// Description 业务作用：交付原连续范围及物理和缺席分类的独立副本，外部更改不改变冻结计划。
// 参数说明: 无。
// 返回：独立成员与坐标切片；空句柄拒绝。不读取Redis、改变原到期或授予消息确认与删除权。
func (r *FanoutCreatingCancelCleanupBatchRequest) Description() (FanoutCreatingCancelCleanupBatchRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCreatingCancelCleanupBatchRequestDescription{}, ErrFanoutCreatingCancelCleanupBatchRequest
	}
	v := r.description
	v.Members = append([]FanoutCreatingCancelCleanupMember{}, v.Members...)
	v.Keys = append([]string{}, v.Keys...)
	return v, nil
}

// String 业务作用：默认格式化保持原创建账、物理与缺席成员和路由私有。
// 参数说明: 无。
// 返回：固定计划类别。
func (p FanoutCreatingCancelCleanupPlan) String() string {
	return "job.FanoutCreatingCancelCleanupPlan"
}

// GoString 业务作用：详细格式化不展开原Add材料、确认或时刻。
// 参数说明: 无。
// 返回：固定计划类别。
func (p FanoutCreatingCancelCleanupPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录创建取消的身份、账本或控制令牌。
// 参数说明: 无。
// 返回：固定字符串属性，不授予当前回收权威。
func (p FanoutCreatingCancelCleanupPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// String 业务作用：默认格式化不暴露原成员分类、路由或清理意图。
// 参数说明: 无。
// 返回：固定批次类别。
func (r FanoutCreatingCancelCleanupBatchRequest) String() string {
	return "job.FanoutCreatingCancelCleanupBatchRequest"
}

// GoString 业务作用：详细格式化保持物理和缺席责任私有。
// 参数说明: 无。
// 返回：固定批次类别。
func (r FanoutCreatingCancelCleanupBatchRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动交付本批目标、坐标或原动作摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不执行消息确认或删除。
func (r FanoutCreatingCancelCleanupBatchRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
