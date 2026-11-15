package job

import "log/slog"

type RunRenewCode uint8

const (
	RunRenewOK RunRenewCode = iota + 1
	RunRenewStateMismatch
	RunRenewStaleOwner
	RunRenewLeaseExpired
	RunRenewIdentityMismatch
	RunRenewStorageMismatch
	RunRenewClockMismatch
	RunRenewLimit
	RunRenewFencingRegression
)

var runRenewNames = [...]string{
	"OK",
	"STATE_MISMATCH",
	"STALE_OWNER",
	"LEASE_EXPIRED",
	"IDENTITY_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
	"FENCING_REGRESSION",
}

type RunRenewResultDescription struct {
	Code                  RunRenewCode
	RedisNow              int64
	LeaseUntil            int64
	CancellationRequested bool
}
type RunRenewResult struct {
	description *RunRenewResultDescription
}

// ParseRunRenewCode 业务作用：解释普通Run续租的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断租约或恢复索引已完成更新。
func ParseRunRenewCode(text string) (RunRenewCode, error) {
	value, err := parseWireName(text, runRenewNames[:])
	return RunRenewCode(value), err
}

// WireName 业务作用：交付Run续租回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c RunRenewCode) WireName() (string, error) {
	return wireName(uint8(c), runRenewNames[:])
}

// MarshalText 业务作用：为Run续租回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c RunRenewCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), runRenewNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *RunRenewCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, runRenewNames[:])
	if err != nil {
		return err
	}
	*c = RunRenewCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码Run续租类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c RunRenewCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), runRenewNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *RunRenewCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, runRenewNames[:])
	if err != nil {
		return err
	}
	*c = RunRenewCode(value)
	return nil
}

// Description 业务作用：显式交付续租脚本已经确认的持久事实，保持token与时刻不被默认日志展开。
// 参数说明: 无。
// 返回：独立完整回执；空句柄拒绝。OK不证明本地Handler容量、时钟安全窗口、监督或副作用去重已经建立。
func (r *RunRenewResult) Description() (RunRenewResultDescription, error) {
	if r == nil || r.description == nil {
		return RunRenewResultDescription{}, ErrRunRenewUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持取消标志与租约材料私有。
// 参数说明: 无。
// 返回：固定回执类别摘要。
func (r RunRenewResult) String() string {
	return "job.RunRenewResult"
}

// GoString 业务作用：详细格式化仍保持续租材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不展开持久执行权事实。
func (r RunRenewResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录取消标志或租约时刻。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r RunRenewResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
