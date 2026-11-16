package job

import "log/slog"

type RunRecoverCode uint8

const (
	RunRecoverOK RunRecoverCode = iota + 1
	RunRecoverStale
	RunRecoverNotDue
	RunRecoverIdentityMismatch
	RunRecoverPolicyMismatch
	RunRecoverStorageMismatch
	RunRecoverClockMismatch
	RunRecoverLimit
	RunRecoverFencingRegression
)

var runRecoverNames = [...]string{"OK", "STALE", "NOT_DUE", "IDENTITY_MISMATCH", "POLICY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "LIMIT", "FENCING_REGRESSION"}

type RunRecoverResultDescription struct {
	Code            RunRecoverCode
	State           State
	RedisNow        int64
	WakeDelayMillis int64
	LeaseUntil      int64
}
type RunRecoverResult struct {
	description *RunRecoverResultDescription
}

// ParseRunRecoverCode 业务作用：解释普通Run恢复的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断结果或相关索引已经恢复发布。
func ParseRunRecoverCode(text string) (RunRecoverCode, error) {
	value, err := parseWireName(text, runRecoverNames[:])
	return RunRecoverCode(value), err
}

// WireName 业务作用：交付Run恢复回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c RunRecoverCode) WireName() (string, error) {
	return wireName(uint8(c), runRecoverNames[:])
}

// MarshalText 业务作用：为Run恢复回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c RunRecoverCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), runRecoverNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *RunRecoverCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, runRecoverNames[:])
	if err != nil {
		return err
	}
	*c = RunRecoverCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码Run恢复类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c RunRecoverCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), runRecoverNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *RunRecoverCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, runRecoverNames[:])
	if err != nil {
		return err
	}
	*c = RunRecoverCode(value)
	return nil
}

// Description 业务作用：显式交付恢复脚本已经确认的持久事实，保持状态与唤醒材料不被默认日志展开。
// 参数说明: 无。
// 返回：独立完整回执；空句柄拒绝。OK只确认持久恢复步骤，NOT_DUE只交付本次截止；两者都不证明旧Handler退出或授予本地执行窗口。
func (r *RunRecoverResult) Description() (RunRecoverResultDescription, error) {
	if r == nil || r.description == nil {
		return RunRecoverResultDescription{}, ErrRunRecoverUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持恢复状态与唤醒材料私有。
// 参数说明: 无。
// 返回：固定回执类别摘要。
func (r RunRecoverResult) String() string {
	return "job.RunRecoverResult"
}

// GoString 业务作用：详细格式化仍保持恢复材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不展开持久恢复事实。
func (r RunRecoverResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录恢复状态或唤醒时刻。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r RunRecoverResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
