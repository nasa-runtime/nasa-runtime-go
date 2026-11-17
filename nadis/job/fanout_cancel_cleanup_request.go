package job

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
)

var ErrFanoutCancelCleanupRequest = errors.New("nadis/job: fanout cancellation cleanup declaration rejected")

type FanoutCancelCleanupRequestDescription struct {
	Qualifier                  string
	Namespace                  string
	FanoutBucket               uint32
	RootScheduleShard          uint32
	FanoutID                   string
	RootRunID                  string
	RootJobName                string
	RootAttempt                int32
	RootOrigin                 State
	FinalizationKind           string
	ShardTotal                 int32
	BatchSize                  int32
	BatchCount                 int32
	ReconciliationIntentDigest string
	Confirmation               FanoutCancelReconciliationResultDescription
	Keys                       [7]string
	Arguments                  [1]string
	IntentDigest               string
}

type FanoutCancelCleanupRequest struct {
	state *fanoutCancelCleanupRequestState
}

type fanoutCancelCleanupRequestState struct {
	reconciled  *fanoutCancelReconciliationRequestState
	description FanoutCancelCleanupRequestDescription
}

// NewFanoutCancelCleanupRequest 业务作用：从真实持久对账的完整确认冻结清理材料，保留原具体取消来源和固定保留历史。
// 参数说明：
// - completed：本私有来源及完整运行参数下真实OK或ADOPTED标记结果，公开描述或裸终态不能替代。
// 返回：纯内存清理请求；空材料、来源、参数或完整标记不成立拒绝。不访问Redis、读取时钟、删除记录、延长保留期或清除旧Unknown，也不证明当前清理门禁成立。
func (p *RuntimeProfile) NewFanoutCancelCleanupRequest(completed *FanoutCancelReconciliationResult) (*FanoutCancelCleanupRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 只有真实完整标记持有原私有责任链，JSON或其它来源不能借共同公开字段获得清理材料。
	if completed == nil || completed.description == nil || completed.confirmed == nil {
		return nil, ErrFanoutCancelCleanupRequest
	}
	r, ack := completed.confirmed, *completed.description
	if r.keyspace != s.layout.keyspace || r.config != s.description.Config ||
		(ack.Code != FanoutCancelReconciliationOK && ack.Code != FanoutCancelReconciliationAdopted) || ack.RootRefusalCode != 0 {
		return nil, ErrFanoutCancelCleanupRequest
	}
	b := fanoutCancelCleanupBeginning(r)
	if b == nil || b.prepared == nil || b.prepared.declaration == nil ||
		b.config != r.config || b.prepared.config != r.config || b.prepared.declaration.config != r.config ||
		b.prepared.declaration.keyspace != r.keyspace {
		return nil, ErrFanoutCancelCleanupRequest
	}
	v := r.description
	// 对账可以晚于桶原保留截止；只保留实际确认，不能要求新窗口或把合法纪元转换成本地计时期限。
	if ack.ReconciledAt < v.FinalizationRedisNow || ack.RedisNow < ack.ReconciledAt || ack.RedisNow > MaxPersistentInteger ||
		ack.ExpireAt != v.FinalizationExpireAt || ack.RootObservedAt < v.RootConfirmation.RedisNow || ack.RootObservedAt >= v.RootConfirmation.ExpireAt ||
		ack.ProofWindowMillis < 1 || ack.ProofWindowMillis > 30000 || len(ack.EvidenceDigest) != 40 || strings.Trim(ack.EvidenceDigest, "0123456789abcdef") != "" ||
		v.RootConfirmation.ProcessedQueuedRuns == 0 && ack.RootHandoffDigest != "" ||
		v.RootConfirmation.ProcessedQueuedRuns > 0 && (len(ack.RootHandoffDigest) != 40 || strings.Trim(ack.RootHandoffDigest, "0123456789abcdef") != "") {
		return nil, ErrFanoutCancelCleanupRequest
	}
	total, batchSize := b.description.ShardTotal, r.config.FanoutCleanupBatchSize
	if total < 0 || total > 1024 || batchSize < 1 || batchSize > 1024 {
		return nil, ErrFanoutCancelCleanupRequest
	}
	k := &Keyspace{state: r.keyspace}
	indexes, err := k.Fanout(v.FanoutBucket)
	if err != nil {
		return nil, ErrFanoutCancelCleanupRequest
	}
	root, err := k.FanoutRoot(v.FanoutID)
	if err != nil || root != v.Keys[0] || indexes.Roots != v.Keys[1] {
		return nil, ErrFanoutCancelCleanupRequest
	}
	batchCount := int32(0)
	if total > 0 {
		batchCount = (total-1)/batchSize + 1
	}
	description := FanoutCancelCleanupRequestDescription{
		Qualifier:                  v.Qualifier,
		Namespace:                  v.Namespace,
		FanoutBucket:               v.FanoutBucket,
		RootScheduleShard:          v.RootScheduleShard,
		FanoutID:                   v.FanoutID,
		RootRunID:                  v.RootRunID,
		RootJobName:                v.RootJobName,
		RootAttempt:                v.RootAttempt,
		RootOrigin:                 v.RootOrigin,
		FinalizationKind:           v.FinalizationKind,
		ShardTotal:                 total,
		BatchSize:                  batchSize,
		BatchCount:                 batchCount,
		ReconciliationIntentDigest: v.IntentDigest,
		Confirmation:               ack,
		Keys: [7]string{
			root,
			indexes.Roots,
			indexes.Completion,
			indexes.GC,
			indexes.Receipts,
			indexes.Ready,
			indexes.Leases,
		},
		Arguments: [1]string{v.FanoutID},
	}
	material, err := json.Marshal(struct {
		Config  RuntimeConfig
		Request FanoutCancelCleanupRequestDescription
	}{
		Config:  r.config,
		Request: description,
	})
	if err != nil || len(material) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutCancelCleanupRequest
	}
	// 原对账意图已绑定完整普通动作与具体最终链，清理意图继续绑定全部实际标记与原批量策略。
	digest := framedJobDigest("fanout_cancel_cleanup_request", s.layout.description.Fingerprint, string(material))
	description.IntentDigest = hex.EncodeToString(digest[:])
	return &FanoutCancelCleanupRequest{state: &fanoutCancelCleanupRequestState{
		reconciled:  r,
		description: description,
	}}, nil
}

// fanoutCancelCleanupBeginning 业务作用：定位清理材料对应的原普通准备与桶合同，三类独立来源不得互相转换。
// 参数说明：
// - r：真实完整标记保留的共同请求及具体私有完成链。
// 返回：唯一且种类、原普通根角色一致的Begin；缺少或混合来源返回nil，不构造另一类证明。
func fanoutCancelCleanupBeginning(r *fanoutCancelReconciliationRequestState) *fanoutBeginRequestState {
	if r == nil {
		return nil
	}
	switch {
	case r.physical != nil && r.creating == nil && r.absent == nil && r.description.FinalizationKind == "":
		c := r.physical
		if c.waiting != nil && c.creating == nil && c.waiting.committed != nil && r.description.RootOrigin == StateWaitingChildren {
			return c.waiting.committed.begun
		}
		if c.creating != nil && c.waiting == nil && r.description.RootOrigin == StateFanoutCreating {
			return c.creating
		}
	case r.creating != nil && r.physical == nil && r.absent == nil && r.description.FinalizationKind == "CREATING" && r.description.RootOrigin == StateFanoutCreating:
		return r.creating.beginning
	case r.absent != nil && r.physical == nil && r.creating == nil && r.description.FinalizationKind == "ABSENT_CREATION" && r.description.RootOrigin == StateFanoutCreating:
		return r.absent.beginning
	}
	return nil
}

// Description 业务作用：显式交付清理的原来源、固定坐标和完整标记，副本不授予当前删除或清除未知的权威。
// 参数说明: 无。
// 返回：独立标量及数组副本；空句柄拒绝。批量与原到期均已冻结，实际清理仍须当前完整标记、到期、精确游标和目标及终态控制门禁。
func (r *FanoutCancelCleanupRequest) Description() (FanoutCancelCleanupRequestDescription, error) {
	if r == nil || r.state == nil {
		return FanoutCancelCleanupRequestDescription{}, ErrFanoutCancelCleanupRequest
	}
	return r.state.description, nil
}

// String 业务作用：默认格式化保持清理来源、原根与标记摘要私有。
// 参数说明: 无。
// 返回：固定清理请求类别，不展开控制材料。
func (r FanoutCancelCleanupRequest) String() string {
	return "job.FanoutCancelCleanupRequest"
}

// GoString 业务作用：详细格式化不暴露原终态、清理坐标或完整标记。
// 参数说明: 无。
// 返回：固定请求类别。
func (r FanoutCancelCleanupRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录根、桶、保留时刻或清理意图。
// 参数说明: 无。
// 返回：固定字符串属性，不授予清理或清除旧未知的权威。
func (r FanoutCancelCleanupRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
