package job

import "log/slog"

type ExecutorRegisterCode uint8

const (
	ExecutorRegisterOK ExecutorRegisterCode = iota + 1
	ExecutorRegisterWorkerConflict
	ExecutorRegisterContractMismatch
	ExecutorRegisterStorageMismatch
	ExecutorRegisterStaleExecutor
	ExecutorRegisterClockMismatch
	ExecutorRegisterRevisionMismatch
)

var executorRegisterNames = [...]string{
	"OK",
	"WORKER_KEY_CONFLICT",
	"CONTRACT_MISMATCH",
	"STORAGE_MISMATCH",
	"STALE_EXECUTOR",
	"CLOCK_MISMATCH",
	"REVISION_MISMATCH",
}

// ParseExecutorRegisterCode 业务作用：解释执行器登记的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断执行器或能力状态已经完整生效。
func ParseExecutorRegisterCode(text string) (ExecutorRegisterCode, error) {
	value, err := parseWireName(text, executorRegisterNames[:])
	return ExecutorRegisterCode(value), err
}

// WireName 业务作用：交付执行器登记回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c ExecutorRegisterCode) WireName() (string, error) {
	return wireName(uint8(c), executorRegisterNames[:])
}

// MarshalText 业务作用：为执行器登记回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c ExecutorRegisterCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), executorRegisterNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *ExecutorRegisterCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, executorRegisterNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorRegisterCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码执行器登记类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c ExecutorRegisterCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), executorRegisterNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *ExecutorRegisterCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, executorRegisterNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorRegisterCode(value)
	return nil
}

type ExecutorUnregisterCode uint8

const (
	ExecutorUnregisterOK ExecutorUnregisterCode = iota + 1
	ExecutorUnregisterNotFound
	ExecutorUnregisterStaleExecutor
	ExecutorUnregisterStorageMismatch
)

var executorUnregisterNames = [...]string{
	"OK",
	"NOT_FOUND",
	"STALE_EXECUTOR",
	"STORAGE_MISMATCH",
}

// ParseExecutorUnregisterCode 业务作用：解释执行器注销的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断执行器或能力状态已经完整生效。
func ParseExecutorUnregisterCode(text string) (ExecutorUnregisterCode, error) {
	value, err := parseWireName(text, executorUnregisterNames[:])
	return ExecutorUnregisterCode(value), err
}

// WireName 业务作用：交付执行器注销回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c ExecutorUnregisterCode) WireName() (string, error) {
	return wireName(uint8(c), executorUnregisterNames[:])
}

// MarshalText 业务作用：为执行器注销回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c ExecutorUnregisterCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), executorUnregisterNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *ExecutorUnregisterCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, executorUnregisterNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorUnregisterCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码执行器注销类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c ExecutorUnregisterCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), executorUnregisterNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *ExecutorUnregisterCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, executorUnregisterNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorUnregisterCode(value)
	return nil
}

type ExecutorRegisterResult struct {
	Code              ExecutorRegisterCode
	RedisNow          int64
	ExpireAt          int64
	HeartbeatRevision int64
}

// String 业务作用：默认格式化不自动输出执行器的存活时刻和心跳权威。
// 参数说明: 无。
// 返回：固定回执摘要，事实字段须显式读取。
func (r ExecutorRegisterResult) String() string {
	return "job.ExecutorRegisterResult"
}

// GoString 业务作用：详细格式化仍保持存活和心跳材料私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r ExecutorRegisterResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开执行器存活或权威数字。
// 参数说明: 无。
// 返回：固定字符串属性，不证明执行资格。
func (r ExecutorRegisterResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
