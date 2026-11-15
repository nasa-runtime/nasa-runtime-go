package job

import "log/slog"

type RunStartCode uint8

const (
	RunStartStarted RunStartCode = iota + 1
	RunStartAdopted
	RunStartNotCommitted
	RunStartStaleAssignment
	RunStartIdentityMismatch
	RunStartStateMismatch
	RunStartNotFound
	RunStartDeferred
	RunStartLeaseExpired
	RunStartJobDeleted
	RunStartSourceMismatch
	RunStartProtocolUnsupported
	RunStartContractMismatch
	RunStartConflict
	RunStartStale
	RunStartCancelled
	RunStartSkipped
	RunStartBlocked
	RunStartFencingRegression
	RunStartStorageMismatch
	RunStartClockMismatch
	RunStartLimit
)

var runStartNames = [...]string{
	"STARTED",
	"ADOPTED",
	"NOT_COMMITTED",
	"STALE_ASSIGNMENT",
	"IDENTITY_MISMATCH",
	"STATE_MISMATCH",
	"NOT_FOUND",
	"DEFERRED",
	"LEASE_EXPIRED",
	"JOB_DELETED",
	"SOURCE_MISMATCH",
	"PROTOCOL_UNSUPPORTED",
	"CONTRACT_MISMATCH",
	"CONFLICT",
	"STALE",
	"CANCELLED",
	"SKIPPED",
	"BLOCKED",
	"FENCING_REGRESSION",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
}

type RunStartResultDescription struct {
	Code         RunStartCode
	Attempt      int32
	AttemptToken int64
	RedisNow     int64
	LeaseUntil   int64
}
type RunStartResult struct {
	description *RunStartResultDescription
}

// ParseRunStartCode 业务作用：解释普通Run或分片领取的封闭回执类别，未知名称不能变成成功证据。
// 参数说明：
// - text：精确协议结局，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断消息或索引已经完整建立。
func ParseRunStartCode(text string) (RunStartCode, error) {
	value, err := parseWireName(text, runStartNames[:])
	return RunStartCode(value), err
}

// WireName 业务作用：交付Run领取回执的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c RunStartCode) WireName() (string, error) {
	return wireName(uint8(c), runStartNames[:])
}

// MarshalText 业务作用：为Run领取回执及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c RunStartCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), runStartNames[:])
}

// UnmarshalText 业务作用：完整验证回执名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确回执名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *RunStartCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, runStartNames[:])
	if err != nil {
		return err
	}
	*c = RunStartCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码Run领取类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c RunStartCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), runStartNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON回执名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *RunStartCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, runStartNames[:])
	if err != nil {
		return err
	}
	*c = RunStartCode(value)
	return nil
}

// Description 业务作用：显式交付领取脚本已经确认的持久事实，保持token与时刻不被默认日志展开。
// 参数说明: 无。
// 返回：独立完整回执；空句柄拒绝。STARTED或ADOPTED不证明本地Handler容量、时钟安全窗口、监督或副作用去重已经建立。
func (r *RunStartResult) Description() (RunStartResultDescription, error) {
	if r == nil || r.description == nil {
		return RunStartResultDescription{}, ErrRunStartUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持attempt、token与租约材料私有。
// 参数说明: 无。
// 返回：固定回执类别摘要。
func (r RunStartResult) String() string {
	return "job.RunStartResult"
}

// GoString 业务作用：详细格式化仍保持领取材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不展开持久执行权事实。
func (r RunStartResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录token、attempt或租约时刻。
// 参数说明: 无。
// 返回：固定字符串属性。
func (r RunStartResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
