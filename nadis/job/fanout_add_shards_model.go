package job

import "log/slog"

type FanoutAddShardsCode uint8

const (
	FanoutAddShardsOK FanoutAddShardsCode = iota + 1
	FanoutAddShardsRootRejected
	FanoutAddShardsStateMismatch
	FanoutAddShardsConflict
	FanoutAddShardsIdentityMismatch
	FanoutAddShardsStorageMismatch
	FanoutAddShardsClockMismatch
	FanoutAddShardsDeadlineExpired
	FanoutAddShardsIntentMismatch
	FanoutAddShardsPlanMismatch
	FanoutAddShardsLimit
	FanoutAddShardsRetentionLimit
)

var fanoutAddShardsNames = [...]string{
	"OK",
	"ROOT_REJECTED",
	"STATE_MISMATCH",
	"CONFLICT",
	"IDENTITY_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"DEADLINE_EXPIRED",
	"INTENT_MISMATCH",
	"PLAN_MISMATCH",
	"LIMIT",
	"RETENTION_LIMIT",
}

type FanoutAddShardsResultDescription struct {
	Code              FanoutAddShardsCode
	RootRefusalCode   FanoutRootPrepareCode `json:"RootRefusalCode,omitempty"`
	AddedCount        int32
	CreatedShardCount int32
}

type FanoutAddShardsResult struct {
	description *FanoutAddShardsResultDescription
	rootProof   bool
}

// ParseFanoutAddShardsCode 业务作用：解释分片批次发布的封闭结局，未知名称不能形成数据或根计数已确认的证明。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue，不推断任一分片已经发布。
func ParseFanoutAddShardsCode(text string) (FanoutAddShardsCode, error) {
	value, err := parseWireName(text, fanoutAddShardsNames[:])
	return FanoutAddShardsCode(value), err
}

// WireName 业务作用：交付分片发布结局的精确线名，禁止本地序号进入持久协议。
// 参数说明: 无。
// 返回：已知线名；零值或未声明类别拒绝。
func (c FanoutAddShardsCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutAddShardsNames[:])
}

// MarshalText 业务作用：为分片发布类别提供封闭文本合同。
// 参数说明: 无。
// 返回：独立线名字节；非法类别拒绝，无部分文本。
func (c FanoutAddShardsCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutAddShardsNames[:])
}

// UnmarshalText 业务作用：完整验证发布类别后整体替换，非法文本不能覆盖既有结局。
// 参数说明：
// - text：有界精确类别名称。
// 返回：合法时整体替换；空接收者或未知文本拒绝并保留原值。
func (c *FanoutAddShardsCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutAddShardsNames[:])
	if err != nil {
		return err
	}
	*c = FanoutAddShardsCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确线名表达发布类别，不以数值序号形成外部合同。
// 参数说明: 无。
// 返回：单个JSON字符串；未知类别拒绝且无部分输出。
func (c FanoutAddShardsCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutAddShardsNames[:])
}

// UnmarshalJSON 业务作用：整体验证JSON发布类别，类型或预算异常不能伪装成持久确认。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；空接收者、null或非法类型拒绝并保留原值。
func (c *FanoutAddShardsCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutAddShardsNames[:])
	if err != nil {
		return err
	}
	*c = FanoutAddShardsCode(value)
	return nil
}

// Description 业务作用：显式交付本批已经确认的新增及根累计计数，不把前序或未知批次算作当前新增。
// 参数说明: 无。
// 返回：完整独立标量；OK新增为本批全部或零，确定拒绝计数为零，根拒绝单独保留RootRefusalCode。空回执拒绝，不证明Fanout已经提交或允许投递。
func (r *FanoutAddShardsResult) Description() (FanoutAddShardsResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutAddShardsResultDescription{}, ErrFanoutAddShardsUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不展开分片身份、参数、目标或发布事实。
// 参数说明: 无。
// 返回：固定分片发布回执类别。
func (r FanoutAddShardsResult) String() string {
	return "job.FanoutAddShardsResult"
}

// GoString 业务作用：详细格式化仍保持发布事实私有。
// 参数说明: 无。
// 返回：固定类别摘要，计数须显式读取。
func (r FanoutAddShardsResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动交付分片材料及根计数。
// 参数说明: 无。
// 返回：固定字符串属性，不授予提交或执行许可。
func (r FanoutAddShardsResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
