package job

import "log/slog"

type FanoutRootCancelCode uint8

const (
	FanoutRootCancelOK FanoutRootCancelCode = iota + 1
	FanoutRootCancelAdopted
	FanoutRootCancelBucketRejected
	FanoutRootCancelNotWaiting
	FanoutRootCancelIdentityMismatch
	FanoutRootCancelStaleOwner
	FanoutRootCancelFencingRegression
	FanoutRootCancelStorageMismatch
	FanoutRootCancelIntentMismatch
	FanoutRootCancelClockMismatch
	FanoutRootCancelRetentionLimit
	FanoutRootCancelLimit
	FanoutRootCancelPolicyMismatch
	FanoutRootCancelHandoffRequired
	FanoutRootCancelNotCreating
)

var fanoutRootCancelNames = [...]string{
	"OK",
	"ADOPTED",
	"BUCKET_REJECTED",
	"NOT_WAITING",
	"IDENTITY_MISMATCH",
	"STALE_OWNER",
	"FENCING_REGRESSION",
	"STORAGE_MISMATCH",
	"INTENT_MISMATCH",
	"CLOCK_MISMATCH",
	"RETENTION_LIMIT",
	"LIMIT",
	"POLICY_MISMATCH",
	"HANDOFF_REQUIRED",
	"NOT_CREATING",
}

type FanoutRootCancelResultDescription struct {
	Code                FanoutRootCancelCode
	BucketRefusalCode   FanoutCancelFinalizationCode `json:"BucketRefusalCode,omitempty"`
	State               State                        `json:"State,omitempty"`
	ResultCode          string
	FinishedAt          int64
	ExpireAt            int64
	CompletionID        string
	RedisNow            int64
	WakeDelayMillis     int64
	ProcessedQueuedRuns int64
	CancelledQueuedRuns int64
	HandedOffRunID      string
	ReapingDelegated    bool
}

type FanoutRootCancelResult struct {
	description *FanoutRootCancelResultDescription
	confirmed   *fanoutRootCancelConfirmation
}

type fanoutRootCancelConfirmation struct {
	request  *fanoutRootCancelRequestState
	waiting  *fanoutRootWaitingRequestState
	creating *fanoutBeginRequestState
	intent   string
}

// ParseFanoutRootCancelCode 业务作用：封闭解释普通根取消收尾及当前门禁结局，未知线名不能形成持久完成证明。
// 参数说明：
// - text：精确类别名称，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue。
func ParseFanoutRootCancelCode(text string) (FanoutRootCancelCode, error) {
	value, err := parseWireName(text, fanoutRootCancelNames[:])
	return FanoutRootCancelCode(value), err
}

// WireName 业务作用：交付普通根收尾结局的精确协议名称，不以本地序号扩张共享合同。
// 参数说明: 无。
// 返回：合法线名；零值或未知类别拒绝。
func (c FanoutRootCancelCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutRootCancelNames[:])
}

// MarshalText 业务作用：以封闭文本表达普通根取消收尾结局。
// 参数说明: 无。
// 返回：独立名称字节；非法类别拒绝。
func (c FanoutRootCancelCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutRootCancelNames[:])
}

// UnmarshalText 业务作用：整体验证普通根结局，非法材料不能覆盖已有完成确认。
// 参数说明：
// - text：精确类别名称。
// 返回：合法时替换；空接收者或未知名称拒绝并保留原值。
func (c *FanoutRootCancelCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutRootCancelNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootCancelCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称交付普通根取消结局，避免数值序号成为另一套外部合同。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝。
func (c FanoutRootCancelCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutRootCancelNames[:])
}

// UnmarshalJSON 业务作用：整体解释普通根取消结局，畸形或未知输入不能替代完成证明。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时替换；空接收者、null或其它非法输入拒绝并保留原值。
func (c *FanoutRootCancelCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutRootCancelNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootCancelCode(value)
	return nil
}

// Description 业务作用：显式交付普通根完整完成、严格采用或确定拒绝，不把持久终态当作所有旧业务已真实退出。
// 参数说明: 无。
// 返回：完整值副本；桶拒绝保留独立原因，普通拒绝仅Code，空回执拒绝。不标记reconciled、清理桶或清除Node旧未知。
func (r *FanoutRootCancelResult) Description() (FanoutRootCancelResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutRootCancelResultDescription{}, ErrFanoutRootCancelUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持普通根身份、完成事件与业务结果材料私有。
// 参数说明: 无。
// 返回：固定普通根取消回执类别。
func (r FanoutRootCancelResult) String() string {
	return "job.FanoutRootCancelResult"
}

// GoString 业务作用：详细格式化仍不展开普通根完成控制材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutRootCancelResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录原根身份、事件ID、时刻或结果正文。
// 参数说明: 无。
// 返回：固定字符串属性，不授予对账、清理或真实退出证明。
func (r FanoutRootCancelResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
