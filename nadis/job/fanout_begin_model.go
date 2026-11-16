package job

import "log/slog"

type FanoutBeginCode uint8

const (
	FanoutBeginOK FanoutBeginCode = iota + 1
	FanoutBeginAdopted
	FanoutBeginConflict
	FanoutBeginRootRejected
	FanoutBeginStateMismatch
	FanoutBeginStorageMismatch
	FanoutBeginClockMismatch
	FanoutBeginDeadlineExpired
	FanoutBeginIntentMismatch
	FanoutBeginLimit
	FanoutBeginRetentionLimit
)

var fanoutBeginNames = [...]string{
	"OK",
	"ADOPTED",
	"CONFLICT",
	"ROOT_REJECTED",
	"STATE_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"DEADLINE_EXPIRED",
	"INTENT_MISMATCH",
	"LIMIT",
	"RETENTION_LIMIT",
}

type FanoutBeginResultDescription struct {
	Code             FanoutBeginCode
	RootRefusalCode  FanoutRootPrepareCode `json:"RootRefusalCode,omitempty"`
	RedisNow         int64
	CreateDeadlineAt int64
}

type FanoutBeginResult struct {
	description *FanoutBeginResultDescription
	begun       *fanoutBeginRequestState
	rootProof   bool
}

// ParseFanoutBeginCode 业务作用：解释桶创建的封闭结局，未知名称不能形成批次已建立的证明。
// 参数说明：
// - text：精确协议线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue，不推断根、watch或分片已经发布。
func ParseFanoutBeginCode(text string) (FanoutBeginCode, error) {
	value, err := parseWireName(text, fanoutBeginNames[:])
	return FanoutBeginCode(value), err
}

// WireName 业务作用：交付桶创建结局的精确线名，禁止本地序号进入持久协议。
// 参数说明: 无。
// 返回：已知名称；零值或未声明类别拒绝。
func (c FanoutBeginCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutBeginNames[:])
}

// MarshalText 业务作用：为桶创建类别提供封闭文本合同。
// 参数说明: 无。
// 返回：独立线名字节；非法类别拒绝，无部分文本。
func (c FanoutBeginCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutBeginNames[:])
}

// UnmarshalText 业务作用：整体验证桶创建线名后替换类别，非法材料不能覆盖已有结局。
// 参数说明：
// - text：有界精确类别名称。
// 返回：合法时整体替换；空接收者或未知文本拒绝并保留原值。
func (c *FanoutBeginCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutBeginNames[:])
	if err != nil {
		return err
	}
	*c = FanoutBeginCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确线名表达桶创建类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；未知类别拒绝且无部分输出。
func (c FanoutBeginCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutBeginNames[:])
}

// UnmarshalJSON 业务作用：完整验证JSON桶创建名称，类型或预算异常不能伪装为持久确认。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；空接收者、null或非法类型拒绝并保留原值。
func (c *FanoutBeginCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutBeginNames[:])
	if err != nil {
		return err
	}
	*c = FanoutBeginCode(value)
	return nil
}

// Description 业务作用：显式交付桶创建或采用事实，并区分普通根拒绝与桶内拒绝。
// 参数说明: 无。
// 返回：独立标量；成功保留本次服务端时刻及普通根原截止，ROOT_REJECTED仅交付固定RootRefusalCode，其余拒绝不虚构时刻。空句柄拒绝，回执不证明分片已写入或批次已经提交。
func (r *FanoutBeginResult) Description() (FanoutBeginResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutBeginResultDescription{}, ErrFanoutBeginUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不展开桶身份、合同、原快照或持久时刻。
// 参数说明: 无。
// 返回：固定桶创建回执类别。
func (r FanoutBeginResult) String() string {
	return "job.FanoutBeginResult"
}

// GoString 业务作用：详细格式化仍保持桶创建事实私有。
// 参数说明: 无。
// 返回：固定类别摘要，持久材料须显式读取。
func (r FanoutBeginResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动披露桶创建坐标或原截止。
// 参数说明: 无。
// 返回：固定字符串属性，不提供业务执行权。
func (r FanoutBeginResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
