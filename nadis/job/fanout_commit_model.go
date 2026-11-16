package job

import "log/slog"

type FanoutCommitCode uint8

const (
	FanoutCommitOK FanoutCommitCode = iota + 1
	FanoutCommitAdopted
	FanoutCommitRootRejected
	FanoutCommitStateMismatch
	FanoutCommitConflict
	FanoutCommitIdentityMismatch
	FanoutCommitStorageMismatch
	FanoutCommitClockMismatch
	FanoutCommitDeadlineExpired
	FanoutCommitIntentMismatch
	FanoutCommitPlanMismatch
	FanoutCommitIncomplete
	FanoutCommitLimit
	FanoutCommitRetentionLimit
)

var fanoutCommitNames = [...]string{
	"OK",
	"ADOPTED",
	"ROOT_REJECTED",
	"STATE_MISMATCH",
	"CONFLICT",
	"IDENTITY_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"DEADLINE_EXPIRED",
	"INTENT_MISMATCH",
	"PLAN_MISMATCH",
	"INCOMPLETE",
	"LIMIT",
	"RETENTION_LIMIT",
}

type FanoutCommitResultDescription struct {
	Code            FanoutCommitCode
	RootRefusalCode FanoutRootPrepareCode `json:"RootRefusalCode,omitempty"`
	RedisNow        int64
	CommittedAt     int64
	CompletionID    string
}

type FanoutCommitResult struct {
	description *FanoutCommitResultDescription
	rootProof   bool
	committed   *fanoutCommitConfirmation
}

type fanoutCommitConfirmation struct {
	begun        *fanoutBeginRequestState
	config       RuntimeConfig
	request      FanoutCommitRequestDescription
	intentDigest string
}

// ParseFanoutCommitCode 业务作用：解释整批提交的封闭结局，未知名称不能形成已提交的证明。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue。
func ParseFanoutCommitCode(text string) (FanoutCommitCode, error) {
	value, err := parseWireName(text, fanoutCommitNames[:])
	return FanoutCommitCode(value), err
}

// WireName 业务作用：交付提交结局的精确线名，禁止将本地序号写入持久协议。
// 参数说明: 无。
// 返回：已知线名；非法类别拒绝。
func (c FanoutCommitCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutCommitNames[:])
}

// MarshalText 业务作用：为提交类别提供封闭文本合同。
// 参数说明: 无。
// 返回：完整独立线名字节；非法类别拒绝。
func (c FanoutCommitCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutCommitNames[:])
}

// UnmarshalText 业务作用：完整验证提交类别后替换，非法文本不能覆盖既有结局。
// 参数说明：
// - text：精确的有界类别名称。
// 返回：合法时整体替换；空接收者或未知名称拒绝并保留原值。
func (c *FanoutCommitCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutCommitNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCommitCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确线名表达提交类别，不以数值序号形成外部合同。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝。
func (c FanoutCommitCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutCommitNames[:])
}

// UnmarshalJSON 业务作用：整体解释提交类别，畸形或超量输入不能替代持久事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；空接收者、null或非法类型拒绝并保留原值。
func (c *FanoutCommitCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutCommitNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCommitCode(value)
	return nil
}

// Description 业务作用：显式交付整批提交及事件的完整确认，不能以单字段状态或局部回执代替。
// 参数说明: 无。
// 返回：成功或采用保留原CommittedAt与CompletionID，确定拒绝时刻及事件为空，根拒绝单独保留原因；空回执拒绝。不证明普通根已完成或业务已经投递。
func (r *FanoutCommitResult) Description() (FanoutCommitResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCommitResultDescription{}, ErrFanoutCommitUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不展开提交身份、时刻或事件证据。
// 参数说明: 无。
// 返回：固定提交回执类别。
func (r FanoutCommitResult) String() string {
	return "job.FanoutCommitResult"
}

// GoString 业务作用：详细格式化仍保持提交证据私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCommitResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动输出原根或事件身份。
// 参数说明: 无。
// 返回：固定字符串属性，不授予业务执行资格。
func (r FanoutCommitResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
