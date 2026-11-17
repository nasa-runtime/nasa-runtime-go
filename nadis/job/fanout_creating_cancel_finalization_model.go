package job

import "log/slog"

type FanoutCreatingCancelBatchEvidence struct {
	BatchIndex       int32
	Start            int32
	Count            int32
	IntentDigest     string
	AppliedAt        int64
	NextWatchAt      int64
	Cancelled        int32
	AbsentRegistered int32
	AlreadyCancelled int32
}

type FanoutCreatingCancelFinalizationProofDescription struct {
	Publication       FanoutCreatingPublicationDescription
	LedgerDigest      string
	BatchSize         int32
	AbsentRegistered  int32
	PhysicalCancelled int32
	Actions           []FanoutCreatingCancelBatchEvidence
	Keys              []string
}

type FanoutCreatingCancelFinalizationProof struct {
	state *fanoutCreatingCancelFinalizationProofState
}

type fanoutCreatingCancelFinalizationProofState struct {
	publication *fanoutCreatingPublicationState
	ledger      string
	batchSize   int32
	absent      int32
	actions     []FanoutCreatingCancelBatchEvidence
	keys        []string
	wire        string
}

// Description 业务作用：交付同次真实物理取消与完整独立缺席覆盖的最终观察，不冒充旧全物理终态证明。
// 参数说明: 无。
// 返回：原全量发布观察、共同账、全部固定批次证明和键的独立副本；空句柄拒绝。证据不执行最终发布、完成普通根或清除Unknown，也不证明旧业务、I/O或defer已经真实退出。
func (p *FanoutCreatingCancelFinalizationProof) Description() (FanoutCreatingCancelFinalizationProofDescription, error) {
	if p == nil || p.state == nil {
		return FanoutCreatingCancelFinalizationProofDescription{}, ErrFanoutCreatingFinalizationRecord
	}
	s := p.state
	publication, err := (&FanoutCreatingPublication{state: s.publication}).Description()
	if err != nil {
		return FanoutCreatingCancelFinalizationProofDescription{}, ErrFanoutCreatingFinalizationRecord
	}
	return FanoutCreatingCancelFinalizationProofDescription{
		Publication:       publication,
		LedgerDigest:      s.ledger,
		BatchSize:         s.batchSize,
		AbsentRegistered:  s.absent,
		PhysicalCancelled: publication.Batch.CancelledCount,
		Actions:           append([]FanoutCreatingCancelBatchEvidence(nil), s.actions...),
		Keys:              append([]string(nil), s.keys...),
	}, nil
}

// String 业务作用：默认格式化保持创建最终观察的身份、账本、逐批控制与时刻私有。
// 参数说明: 无。
// 返回：固定创建取消最终证据类别。
func (p FanoutCreatingCancelFinalizationProof) String() string {
	return "job.FanoutCreatingCancelFinalizationProof"
}

// GoString 业务作用：详细格式化不隐式展开创建取消的完整责任证明。
// 参数说明: 无。
// 返回：固定证据类别。
func (p FanoutCreatingCancelFinalizationProof) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式交付根身份、原计划、批次摘要或时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不形成最终化或回收权。
func (p FanoutCreatingCancelFinalizationProof) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
