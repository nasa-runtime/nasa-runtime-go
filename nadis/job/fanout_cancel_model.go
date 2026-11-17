package job

import "log/slog"

type FanoutCancelCode uint8

const (
	FanoutCancelOK FanoutCancelCode = iota + 1
	FanoutCancelAdopted
	FanoutCancelAlreadyCompleted
	FanoutCancelNotFound
	FanoutCancelStateMismatch
	FanoutCancelIdentityMismatch
	FanoutCancelIntentMismatch
	FanoutCancelStorageMismatch
	FanoutCancelClockMismatch
	FanoutCancelLimit
	FanoutCancelRetentionLimit
)

var fanoutCancelNames = [...]string{
	"OK",
	"ADOPTED",
	"ALREADY_COMPLETED",
	"NOT_FOUND",
	"STATE_MISMATCH",
	"IDENTITY_MISMATCH",
	"INTENT_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
	"RETENTION_LIMIT",
}

type FanoutCancelResultDescription struct {
	Code         FanoutCancelCode
	State        FanoutRootState `json:"State,omitempty"`
	ShardTotal   int32
	CancelCursor int32
	ProtectedAt  int64
	RedisNow     int64
}

type FanoutCancelResult struct {
	description *FanoutCancelResultDescription
	observation bool
}

// ParseFanoutCancelCode 业务作用：解释桶取消保护的封闭结局，未知类别不能成为取消完成证明。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：合法类别；未知返回零值及ErrWireValue。
func ParseFanoutCancelCode(text string) (FanoutCancelCode, error) {
	value, err := parseWireName(text, fanoutCancelNames[:])
	return FanoutCancelCode(value), err
}

// WireName 业务作用：交付取消保护类别的精确名称，不将本地序号写入共同协议。
// 参数说明: 无。
// 返回：已知线名；非法类别拒绝。
func (c FanoutCancelCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutCancelNames[:])
}

// MarshalText 业务作用：以封闭文本表达取消保护结局。
// 参数说明: 无。
// 返回：独立线名字节；非法类别拒绝。
func (c FanoutCancelCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutCancelNames[:])
}

// UnmarshalText 业务作用：整体核对取消保护文本，非法材料不能覆盖既有结局。
// 参数说明：
// - text：精确类别名称。
// 返回：合法时替换；空接收者或未知类别拒绝并保留原值。
func (c *FanoutCancelCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutCancelNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelCode(value)
	return nil
}

// MarshalJSON 业务作用：以精确名称交付取消保护结局，避免数值编码产生另一套合同。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝。
func (c FanoutCancelCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutCancelNames[:])
}

// UnmarshalJSON 业务作用：整体验证JSON取消类别，畸形或未知输入不能伪装保护确认。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时替换；空接收者、null或其它非法材料拒绝并保留原值。
func (c *FanoutCancelCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutCancelNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelCode(value)
	return nil
}

// Description 业务作用：显式交付桶保护状态、原保护时刻和当前游标，不把关闭新执行权当作在跑业务已退出。
// 参数说明: 无。
// 返回：完整保护或根终态观察的值副本；拒绝不交付状态和时刻，空回执拒绝。ALREADY_COMPLETED仅观察根状态，不证明全部物理分片或普通根已经收敛。
func (r *FanoutCancelResult) Description() (FanoutCancelResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCancelResultDescription{}, ErrFanoutCancelUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不披露取消目标、原因或控制证据。
// 参数说明: 无。
// 返回：固定取消保护回执类别。
func (r FanoutCancelResult) String() string {
	return "job.FanoutCancelResult"
}

// GoString 业务作用：详细格式化仍保持取消事实及业务原因私有。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCancelResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录取消原因、身份、时刻或游标。
// 参数说明: 无。
// 返回：固定字符串属性，不授予任何业务执行权。
func (r FanoutCancelResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
