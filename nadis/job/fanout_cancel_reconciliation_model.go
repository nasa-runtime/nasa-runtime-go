package job

import "log/slog"

type FanoutCancelReconciliationCode uint8

const (
	FanoutCancelReconciliationOK FanoutCancelReconciliationCode = iota + 1
	FanoutCancelReconciliationAdopted
	FanoutCancelReconciliationRootRejected
	FanoutCancelReconciliationNotFound
	FanoutCancelReconciliationStateMismatch
	FanoutCancelReconciliationStale
	FanoutCancelReconciliationIdentityMismatch
	FanoutCancelReconciliationIntentMismatch
	FanoutCancelReconciliationSourceMismatch
	FanoutCancelReconciliationProtocolMismatch
	FanoutCancelReconciliationStorageMismatch
	FanoutCancelReconciliationClockMismatch
	FanoutCancelReconciliationLimit
	FanoutCancelReconciliationRetentionLimit
	FanoutCancelReconciliationIncomplete
	FanoutCancelReconciliationIndexMismatch
	FanoutCancelReconciliationCountMismatch
)

var fanoutCancelReconciliationNames = [...]string{
	"OK",
	"ADOPTED",
	"ROOT_REJECTED",
	"NOT_FOUND",
	"STATE_MISMATCH",
	"STALE",
	"IDENTITY_MISMATCH",
	"INTENT_MISMATCH",
	"SOURCE_MISMATCH",
	"PROTOCOL_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
	"RETENTION_LIMIT",
	"INCOMPLETE",
	"INDEX_MISMATCH",
	"COUNT_MISMATCH",
}

type FanoutCancelReconciliationResultDescription struct {
	Code              FanoutCancelReconciliationCode
	RootRefusalCode   FanoutRootCancelCode `json:"RootRefusalCode,omitempty"`
	ReconciledAt      int64
	RootObservedAt    int64
	RootHandoffDigest string
	ProofWindowMillis int64
	ExpireAt          int64
	RedisNow          int64
	EvidenceDigest    string
}

type FanoutCancelReconciliationResult struct {
	description *FanoutCancelReconciliationResultDescription
	confirmed   *fanoutCancelReconciliationRequestState
}

// ParseFanoutCancelReconciliationCode 业务作用：封闭解释持久对账及当前拒绝结局，未知名称不能形成回收依据。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue。
func ParseFanoutCancelReconciliationCode(text string) (FanoutCancelReconciliationCode, error) {
	value, err := parseWireName(text, fanoutCancelReconciliationNames[:])
	return FanoutCancelReconciliationCode(value), err
}

// WireName 业务作用：交付对账结局的精确名称，不以本地序号扩大共享协议。
// 参数说明: 无。
// 返回：合法线名；零值或未知类别拒绝。
func (c FanoutCancelReconciliationCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutCancelReconciliationNames[:])
}

// MarshalText 业务作用：以封闭文本交付对账结局，避免数值序号成为另一套外部合同。
// 参数说明: 无。
// 返回：独立名称字节；非法类别拒绝。
func (c FanoutCancelReconciliationCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutCancelReconciliationNames[:])
}

// UnmarshalText 业务作用：整体解释对账结局，非法材料不能覆盖已有确认。
// 参数说明：
// - text：精确类别名称。
// 返回：合法时替换；空接收者或未知名称拒绝并保留原值。
func (c *FanoutCancelReconciliationCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutCancelReconciliationNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelReconciliationCode(value)
	return nil
}

// MarshalJSON 业务作用：以精确名称表达对账结局，不自动展开任务或来源材料。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝。
func (c FanoutCancelReconciliationCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutCancelReconciliationNames[:])
}

// UnmarshalJSON 业务作用：完整解码封闭对账结局，畸形、null或未知输入不能替代原值。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时替换；空接收者或非法材料拒绝并保留原值。
func (c *FanoutCancelReconciliationCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutCancelReconciliationNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelReconciliationCode(value)
	return nil
}

// Description 业务作用：显式交付持久对账首次发布、严格采用或确定拒绝，保持原普通观察和保留历史。
// 参数说明: 无。
// 返回：完整值副本；拒绝不带对账权威，空结果拒绝。成功不清除旧Unknown、不执行GC，也不证明旧业务真实退出。
func (r *FanoutCancelReconciliationResult) Description() (FanoutCancelReconciliationResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCancelReconciliationResultDescription{}, ErrFanoutCancelReconciliationUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持对账来源、原普通根、观察时刻和摘要私有。
// 参数说明: 无。
// 返回：固定持久对账结果类别。
func (r FanoutCancelReconciliationResult) String() string {
	return "job.FanoutCancelReconciliationResult"
}

// GoString 业务作用：详细格式化仍不展开对账控制材料和原责任链。
// 参数说明: 无。
// 返回：固定结果类别。
func (r FanoutCancelReconciliationResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录对账时刻、普通根见证或完成摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不授予直接清理或清除旧未知的权威。
func (r FanoutCancelReconciliationResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
