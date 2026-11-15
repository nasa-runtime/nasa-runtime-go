package job

import "log/slog"

type DueFireCode uint8

const (
	DueFireCreated DueFireCode = iota + 1
	DueFireAdopted
	DueFireSkipped
	DueFireStateMismatch
	DueFireStale
	DueFireNotDue
	DueFireNeedRecompute
	DueFireSourceMismatch
	DueFireDefinitionMismatch
	DueFireStorageMismatch
	DueFireClockMismatch
)

var dueFireNames = [...]string{
	"OK",
	"ADOPTED",
	"SKIPPED",
	"STATE_MISMATCH",
	"STALE",
	"NOT_DUE",
	"NEED_RECOMPUTE",
	"SOURCE_MISMATCH",
	"DEFINITION_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
}

type DueFireRequest struct {
	LogicalFireAt      int64
	ProposedNextFireAt int64
	SkipRun            bool
	Misfire            bool
}

type DueFireResult struct {
	Code       DueFireCode
	RunID      string
	RedisNow   int64
	NextFireAt int64
	MessageID  string
}

// ParseDueFireCode 业务作用：解释单项到期请求的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断消息或索引已经完整建立。
func ParseDueFireCode(text string) (DueFireCode, error) {
	value, err := parseWireName(text, dueFireNames[:])
	return DueFireCode(value), err
}

// WireName 业务作用：交付到期触发回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c DueFireCode) WireName() (string, error) {
	return wireName(uint8(c), dueFireNames[:])
}

// MarshalText 业务作用：为到期触发回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c DueFireCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), dueFireNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *DueFireCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, dueFireNames[:])
	if err != nil {
		return err
	}
	*c = DueFireCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码到期触发类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c DueFireCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), dueFireNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *DueFireCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, dueFireNames[:])
	if err != nil {
		return err
	}
	*c = DueFireCode(value)
	return nil
}

// String 业务作用：默认格式化隔离Run与Dispatch消息身份，避免回执被隐式当成日志材料展开。
// 参数说明: 无。
// 返回：固定回执摘要。
func (r DueFireResult) String() string {
	return "RedisJobDueFireResult"
}

// GoString 业务作用：详细格式化保持到期触发回执中的运行身份私有。
// 参数说明: 无。
// 返回：固定回执摘要。
func (r DueFireResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开到期触发回执的运行或消息身份。
// 参数说明: 无。
// 返回：固定日志摘要，不执行外部读取。
func (r DueFireResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
