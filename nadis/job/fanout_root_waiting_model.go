package job

import "log/slog"

type FanoutRootWaitingCode uint8

const (
	FanoutRootWaitingOK FanoutRootWaitingCode = iota + 1
	FanoutRootWaitingAdopted
	FanoutRootWaitingBucketRejected
	FanoutRootWaitingStateMismatch
	FanoutRootWaitingStaleOwner
	FanoutRootWaitingJobDeleted
	FanoutRootWaitingCancelled
	FanoutRootWaitingFencingRegression
	FanoutRootWaitingIdentityMismatch
	FanoutRootWaitingIntentMismatch
	FanoutRootWaitingStorageMismatch
	FanoutRootWaitingClockMismatch
	FanoutRootWaitingDeadlineExpired
	FanoutRootWaitingLimit
	FanoutRootWaitingRetentionLimit
)

var fanoutRootWaitingNames = [...]string{
	"OK",
	"ADOPTED",
	"BUCKET_REJECTED",
	"STATE_MISMATCH",
	"STALE_OWNER",
	"JOB_DELETED",
	"CANCELLED",
	"FENCING_REGRESSION",
	"IDENTITY_MISMATCH",
	"INTENT_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"DEADLINE_EXPIRED",
	"LIMIT",
	"RETENTION_LIMIT",
}

type FanoutRootWaitingResultDescription struct {
	Code              FanoutRootWaitingCode
	BucketRefusalCode FanoutCommitCode `json:"BucketRefusalCode,omitempty"`
	State             State            `json:"State,omitempty"`
	WaitDeadlineAt    int64
	RedisNow          int64
}

type FanoutRootWaitingResult struct {
	description *FanoutRootWaitingResultDescription
	bucketProof bool
	waiting     *fanoutRootWaitingRequestState
}

// ParseFanoutRootWaitingCode 业务作用：解释普通根等待转换的封闭结局，未知线名不能成为等待或投递许可。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue。
func ParseFanoutRootWaitingCode(text string) (FanoutRootWaitingCode, error) {
	value, err := parseWireName(text, fanoutRootWaitingNames[:])
	return FanoutRootWaitingCode(value), err
}

// WireName 业务作用：交付等待转换类别的精确线名，禁止本地序号进入共享协议。
// 参数说明: 无。
// 返回：已知线名；非法类别拒绝。
func (c FanoutRootWaitingCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutRootWaitingNames[:])
}

// MarshalText 业务作用：为等待转换类别提供闭合文本合同。
// 参数说明: 无。
// 返回：完整独立线名字节；未知类别拒绝。
func (c FanoutRootWaitingCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutRootWaitingNames[:])
}

// UnmarshalText 业务作用：整体验证等待转换类别，非法文本不能覆盖既有结局。
// 参数说明：
// - text：有界精确类别名。
// 返回：合法时整体替换；空接收者或未知名称拒绝并保留原值。
func (c *FanoutRootWaitingCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutRootWaitingNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootWaitingCode(value)
	return nil
}

// MarshalJSON 业务作用：以精确线名表达等待类别，不用数值序号形成外部合同。
// 参数说明: 无。
// 返回：单个JSON字符串；未知类别拒绝。
func (c FanoutRootWaitingCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutRootWaitingNames[:])
}

// UnmarshalJSON 业务作用：整体解释JSON等待类别，畸形或超量输入不能替代持久事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；空接收者、null或非法类型拒绝并保留原值。
func (c *FanoutRootWaitingCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutRootWaitingNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootWaitingCode(value)
	return nil
}

// Description 业务作用：显式交付普通根等待状态及原固定截止，不把桶确认或半回执当作普通根已完成。
// 参数说明: 无。
// 返回：成功或采用保存WAITING_CHILDREN、原截止及当前时刻；拒绝不交付状态或时刻，桶拒绝单独保留原因。空回执拒绝，不证明投递或子任务执行已发生。
func (r *FanoutRootWaitingResult) Description() (FanoutRootWaitingResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutRootWaitingResultDescription{}, ErrFanoutRootWaitingUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不展开普通根身份、等待时刻或提交关联。
// 参数说明: 无。
// 返回：固定等待回执类别。
func (r FanoutRootWaitingResult) String() string {
	return "job.FanoutRootWaitingResult"
}

// GoString 业务作用：详细格式化仍保持原根等待证据私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutRootWaitingResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动交付普通根、提交或等待证据。
// 参数说明: 无。
// 返回：固定字符串属性，不授予业务执行资格。
func (r FanoutRootWaitingResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
