package job

import "log/slog"

type FanoutCancelFinalizationCode uint8

const (
	FanoutCancelFinalizationOK FanoutCancelFinalizationCode = iota + 1
	FanoutCancelFinalizationAdopted
	FanoutCancelFinalizationNotFound
	FanoutCancelFinalizationStateMismatch
	FanoutCancelFinalizationStale
	FanoutCancelFinalizationIdentityMismatch
	FanoutCancelFinalizationIntentMismatch
	FanoutCancelFinalizationSourceMismatch
	FanoutCancelFinalizationProtocolMismatch
	FanoutCancelFinalizationStorageMismatch
	FanoutCancelFinalizationClockMismatch
	FanoutCancelFinalizationLimit
	FanoutCancelFinalizationRetentionLimit
	FanoutCancelFinalizationIncomplete
	FanoutCancelFinalizationIndexMismatch
	FanoutCancelFinalizationCountMismatch
)

var fanoutCancelFinalizationNames = [...]string{
	"OK",
	"ADOPTED",
	"NOT_FOUND",
	"STATE_MISMATCH",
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
	"INDEX_MISMATCH",
	"COUNT_MISMATCH",
}

type FanoutCancelFinalizationResultDescription struct {
	Code           FanoutCancelFinalizationCode
	State          FanoutRootState `json:"State,omitempty"`
	ShardTotal     int32
	ActionRevision int64
	FinishedAt     int64
	ExpireAt       int64
	CompletionID   string
	RedisNow       int64
}

type FanoutCancelFinalizationResult struct {
	description *FanoutCancelFinalizationResultDescription
	confirmed   *fanoutCancelFinalizationRequestState
}

// ParseFanoutCancelFinalizationCode 业务作用：封闭解释取消最终发布、同原证据采用和确定拒绝，未知类别不能形成最终确认。
// 参数说明：
// - text：精确线名，不裁剪或转换大小写。
// 返回：已知类别；未知返回零值及ErrWireValue。
func ParseFanoutCancelFinalizationCode(text string) (FanoutCancelFinalizationCode, error) {
	value, err := parseWireName(text, fanoutCancelFinalizationNames[:])
	return FanoutCancelFinalizationCode(value), err
}

// WireName 业务作用：交付取消最终结局的精确协议名称，避免本地序号成为另一套编码。
// 参数说明: 无。
// 返回：合法线名；零值或无效类别拒绝。
func (c FanoutCancelFinalizationCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutCancelFinalizationNames[:])
}

// MarshalText 业务作用：以封闭文本表达最终发布结局。
// 参数说明: 无。
// 返回：独立名称字节；无效类别拒绝。
func (c FanoutCancelFinalizationCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutCancelFinalizationNames[:])
}

// UnmarshalText 业务作用：整体核对最终结局文本，非法材料不能覆盖既有确认。
// 参数说明：
// - text：精确类别名称。
// 返回：合法时替换；空接收者或未知类别拒绝并保持原值。
func (c *FanoutCancelFinalizationCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutCancelFinalizationNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelFinalizationCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称交付最终发布结局，不暴露本地枚举数值。
// 参数说明: 无。
// 返回：单个JSON字符串；无效类别拒绝。
func (c FanoutCancelFinalizationCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutCancelFinalizationNames[:])
}

// UnmarshalJSON 业务作用：整体验证最终结局JSON，畸形或未知输入不能形成完成证据。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时替换；空接收者、null或其它非法输入拒绝并保持原值。
func (c *FanoutCancelFinalizationCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutCancelFinalizationNames[:])
	if err != nil {
		return err
	}
	*c = FanoutCancelFinalizationCode(value)
	return nil
}

// Description 业务作用：显式交付固定取消根终态、原完成事件及保留期限，不把持久最终确认当作所有旧业务已真实退出。
// 参数说明: 无。
// 返回：完整值副本；确定拒绝只有Code，空句柄拒绝。回执不完成普通根、不标记reconciled、不清理数据或清除节点旧未知。
func (r *FanoutCancelFinalizationResult) Description() (FanoutCancelFinalizationResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCancelFinalizationResultDescription{}, ErrFanoutCancelFinalizationUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持最终根身份、完成事件和时间材料私有。
// 参数说明: 无。
// 返回：固定取消最终回执类别。
func (r FanoutCancelFinalizationResult) String() string {
	return "job.FanoutCancelFinalizationResult"
}

// GoString 业务作用：详细格式化仍不展开最终回执控制材料。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r FanoutCancelFinalizationResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录完成事件ID、根身份或固定保留时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不分配普通根完成或清理权。
func (r FanoutCancelFinalizationResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
