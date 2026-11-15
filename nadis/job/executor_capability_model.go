package job

type ExecutorCapabilityCode uint8

const (
	ExecutorCapabilityOK ExecutorCapabilityCode = iota + 1
	ExecutorCapabilityStaleExecutor
	ExecutorCapabilityStorageMismatch
)

var executorCapabilityNames = [...]string{
	"OK",
	"STALE_EXECUTOR",
	"STORAGE_MISMATCH",
}

// ParseExecutorCapabilityCode 业务作用：解释单Worker能力撤销的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断整个执行器已经注销。
func ParseExecutorCapabilityCode(text string) (ExecutorCapabilityCode, error) {
	value, err := parseWireName(text, executorCapabilityNames[:])
	return ExecutorCapabilityCode(value), err
}

// WireName 业务作用：交付单Worker能力撤销回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c ExecutorCapabilityCode) WireName() (string, error) {
	return wireName(uint8(c), executorCapabilityNames[:])
}

// MarshalText 业务作用：为单Worker能力撤销回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c ExecutorCapabilityCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), executorCapabilityNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *ExecutorCapabilityCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, executorCapabilityNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorCapabilityCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码单Worker能力撤销类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c ExecutorCapabilityCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), executorCapabilityNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *ExecutorCapabilityCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, executorCapabilityNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorCapabilityCode(value)
	return nil
}
