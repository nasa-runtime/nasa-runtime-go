package job

type DefinitionControlCode uint8

const (
	ControlApplied DefinitionControlCode = iota + 1
	ControlNotFound
	ControlSourceMismatch
	ControlDefinitionMismatch
	ControlStateMismatch
	ControlStorageMismatch
	ControlStale
)

var definitionControlNames = [...]string{
	"OK",
	"NOT_FOUND",
	"SOURCE_MISMATCH",
	"DEFINITION_MISMATCH",
	"STATE_MISMATCH",
	"STORAGE_MISMATCH",
	"STALE",
}

// ParseDefinitionControlCode 业务作用：解释显式定义管理的封闭结局，未知回复不能形成保护态变更证据。
// 参数说明：
// - text：精确共享或来源门禁结局，不裁剪或改大小写。
// 返回：已知结局；非法文本返回零值和ErrWireValue，不代表动作已执行。
func ParseDefinitionControlCode(text string) (DefinitionControlCode, error) {
	value, err := parseWireName(text, definitionControlNames[:])
	return DefinitionControlCode(value), err
}

// WireName 业务作用：以精确名称交付管理动作的已知结局，不将本地数值序号作为协议。
// 参数说明: 无。
// 返回：完整已知名称；零值或未知值拒绝且无部分名称。
func (c DefinitionControlCode) WireName() (string, error) {
	return wireName(uint8(c), definitionControlNames[:])
}

// MarshalText 业务作用：以名称编码管理回执或JSON对象键，保留封闭类别。
// 参数说明: 无。
// 返回：独立名称字节；未知或零值拒绝且无部分文本。
func (c DefinitionControlCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), definitionControlNames[:])
}

// UnmarshalText 业务作用：验证完整名称后替换管理结局，非法文本不覆盖旧事实类别。
// 参数说明：
// - text：最多32字节的精确名称。
// 返回：合法后替换，非法或空接收者拒绝且保留原值。
func (c *DefinitionControlCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, definitionControlNames[:])
	if err != nil {
		return err
	}
	*c = DefinitionControlCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码管理回执，防止枚举序号误入持久或外部消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未知或零值拒绝且无部分输出。
func (c DefinitionControlCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), definitionControlNames[:])
}

// UnmarshalJSON 业务作用：只接受已知管理结局字符串，不让null或错误类型覆盖已有类别。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；未知、null、类型、语法、预算或空接收者拒绝并保留原值。
func (c *DefinitionControlCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, definitionControlNames[:])
	if err != nil {
		return err
	}
	*c = DefinitionControlCode(value)
	return nil
}
