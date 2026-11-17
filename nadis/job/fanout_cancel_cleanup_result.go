package job

import "log/slog"

type FanoutCancelCleanupCode uint8

const (
	FanoutCancelCleanupOK FanoutCancelCleanupCode = iota + 1
	FanoutCancelCleanupAdopted
	FanoutCancelCleanupNotDue
	FanoutCancelCleanupRefused
)

var fanoutCancelCleanupNames = [...]string{
	"OK",
	"ADOPTED",
	"NOT_DUE",
	"REFUSED",
}

type FanoutCancelCleanupResultDescription struct {
	Code                FanoutCancelCleanupCode
	RefusalCode         FanoutCancelReconciliationCode `json:"RefusalCode,omitempty"`
	RequestIntentDigest string
	CleanedAt           int64
	ExpireAt            int64
	RedisNow            int64
	ShardTotal          int32
}

type FanoutCancelCleanupResult struct {
	description *FanoutCancelCleanupResultDescription
	confirmed   *fanoutCancelCleanupRequestState
}

// ParseFanoutCancelCleanupCode 业务作用：封闭解释当前回收完成、采用、未到期与拒绝，未知名称不能授予已回收确认。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：合法类别；未知返回零值及ErrWireValue。
func ParseFanoutCancelCleanupCode(text string) (FanoutCancelCleanupCode, error) {
	value, err := parseWireName(text, fanoutCancelCleanupNames[:])
	return FanoutCancelCleanupCode(value), err
}

// WireName 业务作用：交付回收结局的共同文本，不将本地序号用作外部合同。
// 参数说明: 无。
// 返回：精确类别；零值或未知拒绝。
func (c FanoutCancelCleanupCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutCancelCleanupNames[:])
}

// MarshalText 业务作用：为回收结局及对象键提供封闭文本。
// 参数说明: 无。
// 返回：独立类别字节；非法拒绝。
func (c FanoutCancelCleanupCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutCancelCleanupNames[:])
}

// UnmarshalText 业务作用：完整解释回收结局，非法材料不能覆盖原确认。
// 参数说明：
// - text：精确线名。
// 返回：合法时整体替换，空接收者或非法名称拒绝并保留原值。
func (c *FanoutCancelCleanupCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutCancelCleanupNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelCleanupCode(value)
	return nil
}

// MarshalJSON 业务作用：以封闭名称编码回收结局，不隐式展开控制材料。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝。
func (c FanoutCancelCleanupCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutCancelCleanupNames[:])
}

// UnmarshalJSON 业务作用：整体解释回收结局，畸形、null或未知名称不能替换既有事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时替换；空接收者或非法输入拒绝并保留原值。
func (c *FanoutCancelCleanupCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutCancelCleanupNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelCleanupCode(value)
	return nil
}

// Description 业务作用：显式交付实际回收或严格采用，保留首次完成与原固定到期。
// 参数说明: 无。
// 返回：完整值副本；固定拒绝仅Code与RefusalCode，未到期仅Code与时刻，空结果拒绝。已完成仍保留控制根，不授予同身份新建、清除旧Unknown或证明业务真实退出。
func (r *FanoutCancelCleanupResult) Description() (FanoutCancelCleanupResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCancelCleanupResultDescription{}, ErrFanoutCancelCleanupUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持回收意图、原桶和时刻私有。
// 参数说明: 无。
// 返回：固定回收结果类别。
func (r FanoutCancelCleanupResult) String() string {
	return "job.FanoutCancelCleanupResult"
}

// GoString 业务作用：详细格式化不展开回收结果的私有来源链。
// 参数说明: 无。
// 返回：固定结果类别。
func (r FanoutCancelCleanupResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录原标记、保留时刻或回收意图。
// 参数说明: 无。
// 返回：固定字符串属性，不清理旧未知或开放新代次。
func (r FanoutCancelCleanupResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
