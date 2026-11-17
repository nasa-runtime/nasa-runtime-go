package job

import "log/slog"

type FanoutCancelApplyCode uint8

const (
	FanoutCancelApplyOK FanoutCancelApplyCode = iota + 1
	FanoutCancelApplyAdopted
	FanoutCancelApplyNotFound
	FanoutCancelApplyNotCancelling
	FanoutCancelApplyStale
	FanoutCancelApplyIdentityMismatch
	FanoutCancelApplyIntentMismatch
	FanoutCancelApplySourceMismatch
	FanoutCancelApplyProtocolMismatch
	FanoutCancelApplyStorageMismatch
	FanoutCancelApplyClockMismatch
	FanoutCancelApplyLimit
	FanoutCancelApplyRetentionLimit
	FanoutCancelApplyIncomplete
	FanoutCancelApplyAdoptionUnavailable
)

var fanoutCancelApplyNames = [...]string{
	"OK",
	"ADOPTED",
	"NOT_FOUND",
	"NOT_CANCELLING",
	"STALE",
	"IDENTITY_MISMATCH",
	"INTENT_MISMATCH",
	"SOURCE_MISMATCH",
	"PROTOCOL_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
	"RETENTION_LIMIT",
	"INCOMPLETE",
	"ADOPTION_UNAVAILABLE",
}

type FanoutCancelApplyResultDescription struct {
	Code        FanoutCancelApplyCode
	Revision    int64
	Start       int32
	Count       int32
	NextCursor  int32
	AppliedAt   int64
	NextWatchAt int64
	Cancelled   int32
	Signalled   int32
	RedisNow    int64
}

type FanoutCancelApplyResult struct {
	description *FanoutCancelApplyResultDescription
}

// ParseFanoutCancelApplyCode 业务作用：封闭解释有界取消动作的确认、历史采用和确定拒绝，未知类别不能成为动作完成证据。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值和ErrWireValue。
func ParseFanoutCancelApplyCode(text string) (FanoutCancelApplyCode, error) {
	value, err := parseWireName(text, fanoutCancelApplyNames[:])
	return FanoutCancelApplyCode(value), err
}

// WireName 业务作用：交付取消动作结局的共同精确名称，避免把本地序号写入协议。
// 参数说明: 无。
// 返回：已知线名；零值或无效类别拒绝。
func (c FanoutCancelApplyCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutCancelApplyNames[:])
}

// MarshalText 业务作用：以封闭文本表达取消动作结局。
// 参数说明: 无。
// 返回：独立名称字节；无效类别拒绝。
func (c FanoutCancelApplyCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutCancelApplyNames[:])
}

// UnmarshalText 业务作用：整体验证取消动作文本，非法材料不能覆盖既有结局。
// 参数说明：
// - text：精确类别名称。
// 返回：合法时替换；空接收者或非法名称拒绝且保持原值。
func (c *FanoutCancelApplyCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutCancelApplyNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelApplyCode(value)
	return nil
}

// MarshalJSON 业务作用：以精确名称交付取消动作结局，不引入本地数值编码。
// 参数说明: 无。
// 返回：单个JSON字符串；无效类别拒绝。
func (c FanoutCancelApplyCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutCancelApplyNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON取消动作类别，畸形输入不能形成确认。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时替换；空接收者、null、未知或其它非法输入拒绝且保持原值。
func (c *FanoutCancelApplyCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutCancelApplyNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelApplyCode(value)
	return nil
}

// Description 业务作用：显式交付本次有界取消动作修订、进度和信号数量，不把协作信号当作真实业务退出。
// 参数说明: 无。
// 返回：完整值副本；确定拒绝只有Code，空句柄拒绝。根仍处CANCELLING，回执不完成普通根、不发布最终事件或证明全部物理终态。
func (r *FanoutCancelApplyResult) Description() (FanoutCancelApplyResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCancelApplyResultDescription{}, ErrFanoutCancelApplyUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持动作修订、业务身份、时间及范围私有。
// 参数说明: 无。
// 返回：固定取消动作回执类别。
func (r FanoutCancelApplyResult) String() string {
	return "job.FanoutCancelApplyResult"
}

// GoString 业务作用：详细格式化仍不展开取消动作材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCancelApplyResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式交付动作时间、游标或控制材料。
// 参数说明: 无。
// 返回：固定字符串属性，不分配新的执行权。
func (r FanoutCancelApplyResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
