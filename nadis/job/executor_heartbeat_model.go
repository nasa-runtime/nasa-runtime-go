package job

import "log/slog"

type ExecutorHeartbeatCode uint8

const (
	ExecutorHeartbeatOK ExecutorHeartbeatCode = iota + 1
	ExecutorHeartbeatNotFound
	ExecutorHeartbeatStaleAuthority
	ExecutorHeartbeatStorageMismatch
	ExecutorHeartbeatStaleExecutor
	ExecutorHeartbeatClockMismatch
	ExecutorHeartbeatRevisionMismatch
	ExecutorHeartbeatReplayMismatch
	ExecutorHeartbeatCapabilityMismatch
	ExecutorHeartbeatStateMismatch
)

var executorHeartbeatNames = [...]string{
	"OK",
	"NOT_FOUND",
	"STALE_AUTHORITY",
	"STORAGE_MISMATCH",
	"STALE_EXECUTOR",
	"CLOCK_MISMATCH",
	"REVISION_MISMATCH",
	"REPLAY_MISMATCH",
	"CAPABILITY_MISMATCH",
	"STATE_MISMATCH",
}

// ParseExecutorHeartbeatCode 业务作用：解释执行器心跳的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断心跳权威或存活窗口已经更新。
func ParseExecutorHeartbeatCode(text string) (ExecutorHeartbeatCode, error) {
	value, err := parseWireName(text, executorHeartbeatNames[:])
	return ExecutorHeartbeatCode(value), err
}

// WireName 业务作用：交付执行器心跳回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c ExecutorHeartbeatCode) WireName() (string, error) {
	return wireName(uint8(c), executorHeartbeatNames[:])
}

// MarshalText 业务作用：为执行器心跳回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c ExecutorHeartbeatCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), executorHeartbeatNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *ExecutorHeartbeatCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, executorHeartbeatNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorHeartbeatCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码执行器心跳类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c ExecutorHeartbeatCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), executorHeartbeatNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *ExecutorHeartbeatCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, executorHeartbeatNames[:])
	if err != nil {
		return err
	}
	*c = ExecutorHeartbeatCode(value)
	return nil
}

type ExecutorHeartbeatResult struct {
	Code              ExecutorHeartbeatCode
	RedisNow          int64
	ExpireAt          int64
	HeartbeatRevision int64
}

// String 业务作用：默认格式化不输出心跳权威修订或存活窗口。
// 参数说明: 无。
// 返回：固定回执摘要，具体字段须显式读取。
func (r ExecutorHeartbeatResult) String() string {
	return "job.ExecutorHeartbeatResult"
}

// GoString 业务作用：详细格式化仍保持心跳权威材料私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r ExecutorHeartbeatResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开心跳回执中的时刻和修订。
// 参数说明: 无。
// 返回：固定字符串属性，不证明本地执行权仍有效。
func (r ExecutorHeartbeatResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
