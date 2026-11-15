package job

import "log/slog"

type ManualFireCode uint8

const (
	ManualFireCreated ManualFireCode = iota + 1
	ManualFireAdopted
	ManualFireNotFound
	ManualFireStateMismatch
	ManualFireSourceMismatch
	ManualFireDefinitionMismatch
	ManualFireStorageMismatch
	ManualFireClockMismatch
)

var manualFireNames = [...]string{
	"OK",
	"ADOPTED",
	"NOT_FOUND",
	"STATE_MISMATCH",
	"SOURCE_MISMATCH",
	"DEFINITION_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
}

type ManualFireResult struct {
	Code      ManualFireCode
	RunID     string
	RedisNow  int64
	MessageID string
}

// ParseManualFireCode 业务作用：解释手工创建或采用普通Run的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断消息或索引已经完整建立。
func ParseManualFireCode(text string) (ManualFireCode, error) {
	value, err := parseWireName(text, manualFireNames[:])
	return ManualFireCode(value), err
}

// WireName 业务作用：交付手工触发回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c ManualFireCode) WireName() (string, error) {
	return wireName(uint8(c), manualFireNames[:])
}

// MarshalText 业务作用：为手工触发回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c ManualFireCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), manualFireNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *ManualFireCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, manualFireNames[:])
	if err != nil {
		return err
	}
	*c = ManualFireCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码手工触发类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c ManualFireCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), manualFireNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *ManualFireCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, manualFireNames[:])
	if err != nil {
		return err
	}
	*c = ManualFireCode(value)
	return nil
}

// String 业务作用：默认格式化隔离Run与Dispatch消息身份，避免回执被隐式当成日志材料展开。
// 参数说明: 无。
// 返回：固定回执摘要。
func (r ManualFireResult) String() string {
	return "RedisJobManualFireResult"
}

// GoString 业务作用：详细格式化保持手工触发回执中的运行身份私有。
// 参数说明: 无。
// 返回：固定回执摘要。
func (r ManualFireResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开手工触发回执的运行或消息身份。
// 参数说明: 无。
// 返回：固定日志摘要，不执行外部读取。
func (r ManualFireResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
