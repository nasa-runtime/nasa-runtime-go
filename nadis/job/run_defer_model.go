package job

import "log/slog"

type RunDeferCode uint8

const (
	RunDeferDeferred RunDeferCode = iota + 1
	RunDeferStale
	RunDeferJobDeleted
	RunDeferIdentityMismatch
	RunDeferStorageMismatch
	RunDeferClockMismatch
	RunDeferLimit
)

var runDeferNames = [...]string{
	"DEFERRED",
	"STALE",
	"JOB_DELETED",
	"IDENTITY_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
}

type RunDeferResultDescription struct {
	Code            RunDeferCode
	WakeDelayMillis int64
}

type RunDeferResult struct {
	description *RunDeferResultDescription
}

// ParseRunDeferCode 业务作用：解释普通延后的封闭回执，不将未知名称推断为可重新投递。
// 参数说明：
// - text：精确协议名称，不裁剪或更改大小写。
// 返回：已知类别；未知值返回零值和ErrWireValue，不授予执行或消息所有权。
func ParseRunDeferCode(text string) (RunDeferCode, error) {
	value, err := parseWireName(text, runDeferNames[:])
	return RunDeferCode(value), err
}

// WireName 业务作用：交付延后类别的协议名称，避免本地序号成为消息合同。
// 参数说明: 无。
// 返回：完整名称；零值或未知类别拒绝。
func (c RunDeferCode) WireName() (string, error) {
	return wireName(uint8(c), runDeferNames[:])
}

// MarshalText 业务作用：以精确名称编码延后类别，保持文本与JSON键的共同合同。
// 参数说明: 无。
// 返回：独立字节；非法值拒绝且无部分文本。
func (c RunDeferCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), runDeferNames[:])
}

// UnmarshalText 业务作用：完整验证后替换延后类别，未知材料不能覆盖原事实。
// 参数说明：
// - text：最多32字节的精确名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *RunDeferCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, runDeferNames[:])
	if err != nil {
		return err
	}
	*c = RunDeferCode(value)
	return nil
}

// MarshalJSON 业务作用：以字符串名称交付延后类别，不允许数值序号进入外部合同。
// 参数说明: 无。
// 返回：单个JSON字符串；非法值拒绝。
func (c RunDeferCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), runDeferNames[:])
}

// UnmarshalJSON 业务作用：整体核对延后名称与JSON类型，非法输入不能把接收者变成看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；null、未知、类型、语法或预算不符拒绝并保持原值。
func (c *RunDeferCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, runDeferNames[:])
	if err != nil {
		return err
	}
	*c = RunDeferCode(value)
	return nil
}

// Description 业务作用：交付已确认的延后或陈旧消息事实，保持默认日志不展开控制材料。
// 参数说明: 无。
// 返回：独立回执；空句柄拒绝。DEFERRED只确认可见性与消息处置，不证明Handler已执行或新派发已发送。
func (r *RunDeferResult) Description() (RunDeferResultDescription, error) {
	if r == nil || r.description == nil {
		return RunDeferResultDescription{}, ErrRunDeferUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持延后事实私有。
// 参数说明: 无。
// 返回：固定结果类别摘要。
func (r RunDeferResult) String() string {
	return "job.RunDeferResult"
}

// GoString 业务作用：详细格式化仍要求显式读取延后事实。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r RunDeferResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开消息或唤醒材料。
// 参数说明: 无。
// 返回：固定字符串属性，不读取持久状态。
func (r RunDeferResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
