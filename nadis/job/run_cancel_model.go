package job

import "log/slog"

type RunCancelCode uint8

const (
	RunCancelOK RunCancelCode = iota + 1
	RunCancelNotFound
	RunCancelAlreadyCompleted
	RunCancelIdentityMismatch
	RunCancelStorageMismatch
	RunCancelClockMismatch
	RunCancelLimit
)

var runCancelNames = [...]string{
	"OK",
	"NOT_FOUND",
	"ALREADY_COMPLETED",
	"IDENTITY_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
}

type RunCancelResultDescription struct {
	Code            RunCancelCode
	HasWake         bool
	WakeDelayMillis int64
}

type RunCancelResult struct {
	description *RunCancelResultDescription
}

// ParseRunCancelCode 业务作用：解释普通取消的封闭回执，不将未知名称推断为已停止。
// 参数说明：
// - text：精确协议名称，不裁剪或更改大小写。
// 返回：已知类别；未知值返回零值和ErrWireValue，不授予执行权。
func ParseRunCancelCode(text string) (RunCancelCode, error) {
	value, err := parseWireName(text, runCancelNames[:])
	return RunCancelCode(value), err
}

// WireName 业务作用：交付取消类别的协议名称，避免本地序号成为消息合同。
// 参数说明: 无。
// 返回：完整名称；零值或未知类别拒绝。
func (c RunCancelCode) WireName() (string, error) {
	return wireName(uint8(c), runCancelNames[:])
}

// MarshalText 业务作用：以精确名称编码取消类别，保持文本及JSON键合同。
// 参数说明: 无。
// 返回：独立字节；非法值拒绝且无部分文本。
func (c RunCancelCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), runCancelNames[:])
}

// UnmarshalText 业务作用：完整验证后替换取消类别，未知材料不能覆盖原事实。
// 参数说明：
// - text：最多32字节的精确名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *RunCancelCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, runCancelNames[:])
	if err != nil {
		return err
	}
	*c = RunCancelCode(value)
	return nil
}

// MarshalJSON 业务作用：以字符串名称交付取消类别，不让本地数值序号进入外部合同。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝。
func (c RunCancelCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), runCancelNames[:])
}

// UnmarshalJSON 业务作用：整体核对取消名称及JSON类型，非法输入不能被解释为成功取消。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；null、未知、类型、语法或预算不符拒绝并保持原值。
func (c *RunCancelCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, runCancelNames[:])
	if err != nil {
		return err
	}
	*c = RunCancelCode(value)
	return nil
}

// Description 业务作用：显式交付取消受理和可选唤醒事实，协作信号不证明Handler已经退出。
// 参数说明: 无。
// 返回：独立值副本；空句柄拒绝，HasWake为假表示本回执没有交付唤醒语义。
func (r *RunCancelResult) Description() (RunCancelResultDescription, error) {
	if r == nil || r.description == nil {
		return RunCancelResultDescription{}, ErrRunCancelUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不展开取消目标或持久控制材料。
// 参数说明: 无。
// 返回：固定取消结果类别。
func (r RunCancelResult) String() string {
	return "job.RunCancelResult"
}

// GoString 业务作用：详细格式化仍要求显式读取取消事实。
// 参数说明: 无。
// 返回：固定类别摘要，不触发持久读取。
func (r RunCancelResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开取消事实或业务目标。
// 参数说明: 无。
// 返回：固定字符串属性，不取得或撤销执行权。
func (r RunCancelResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
