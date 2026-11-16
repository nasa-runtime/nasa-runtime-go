package job

import "log/slog"

type FanoutRootPrepareCode uint8

const (
	FanoutRootPreparePrepared FanoutRootPrepareCode = iota + 1
	FanoutRootPrepareAdopted
	FanoutRootPrepareStateMismatch
	FanoutRootPrepareStaleOwner
	FanoutRootPrepareJobDeleted
	FanoutRootPrepareLeaseExpired
	FanoutRootPrepareIdentityMismatch
	FanoutRootPrepareIntentMismatch
	FanoutRootPrepareStorageMismatch
	FanoutRootPrepareClockMismatch
	FanoutRootPrepareLimit
	FanoutRootPrepareFencingRegression
	FanoutRootPrepareCancelled
	FanoutRootPrepareRetentionLimit
)

var fanoutRootPrepareNames = [...]string{
	"PREPARED",
	"ADOPTED",
	"STATE_MISMATCH",
	"STALE_OWNER",
	"JOB_DELETED",
	"LEASE_EXPIRED",
	"IDENTITY_MISMATCH",
	"INTENT_MISMATCH",
	"STORAGE_MISMATCH",
	"CLOCK_MISMATCH",
	"LIMIT",
	"FENCING_REGRESSION",
	"CANCELLED",
	"RETENTION_LIMIT",
}

type FanoutRootPrepareResultDescription struct {
	Code             FanoutRootPrepareCode
	RedisNow         int64
	CreateDeadlineAt int64
}

type FanoutRootPrepareResult struct {
	description *FanoutRootPrepareResultDescription
	prepared    *fanoutRootPrepareRequestState
}

// ParseFanoutRootPrepareCode 业务作用：解释普通根持久准备的封闭结局，未知名称不能形成完成权威已经移交的证明。
// 参数说明：
// - text：精确协议名称，不裁剪或转换大小写。
// 返回：完整已知类别；未知返回零值及ErrWireValue，不推断根、租约或创建等待索引已改变。
func ParseFanoutRootPrepareCode(text string) (FanoutRootPrepareCode, error) {
	value, err := parseWireName(text, fanoutRootPrepareNames[:])
	return FanoutRootPrepareCode(value), err
}

// WireName 业务作用：交付根准备结局的精确线名，避免本地枚举序号进入持久协议。
// 参数说明: 无。
// 返回：已知名称；零值或未声明类别拒绝。
func (c FanoutRootPrepareCode) WireName() (string, error) {
	return wireName(uint8(c), fanoutRootPrepareNames[:])
}

// MarshalText 业务作用：为根准备类别及JSON对象键提供封闭文本合同。
// 参数说明: 无。
// 返回：独立线名字节；非法类别拒绝，无部分文本。
func (c FanoutRootPrepareCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutRootPrepareNames[:])
}

// UnmarshalText 业务作用：完整验证根准备线名后替换类别，非法材料不能覆盖既有结局。
// 参数说明：
// - text：有界精确类别文本。
// 返回：合法时整体替换；空接收者或未知文本拒绝并保留原值。
func (c *FanoutRootPrepareCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutRootPrepareNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootPrepareCode(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称表达根准备类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；未知类别拒绝且无部分输出。
func (c FanoutRootPrepareCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutRootPrepareNames[:])
}

// UnmarshalJSON 业务作用：整体验证根准备JSON类别，未知或非法类型不能伪装成持久确认。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；空接收者、null、类型或预算异常拒绝并保留原值。
func (c *FanoutRootPrepareCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutRootPrepareNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootPrepareCode(value)
	return nil
}

// Description 业务作用：显式交付根准备已经确认的持久结局，区分首次服务端时刻与采用既有截止。
// 参数说明: 无。
// 返回：独立标量；空句柄拒绝。ADOPTED只保留原创建截止且RedisNow为零，不刷新截止或授予普通执行窗口。
func (r *FanoutRootPrepareResult) Description() (FanoutRootPrepareResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutRootPrepareResultDescription{}, ErrFanoutRootPrepareUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化不隐式展开根准备时刻或创建截止。
// 参数说明: 无。
// 返回：固定回执类别，不提供任何业务执行权。
func (r FanoutRootPrepareResult) String() string {
	return "job.FanoutRootPrepareResult"
}

// GoString 业务作用：详细格式化仍保持持久准备材料不透明。
// 参数说明: 无。
// 返回：固定类别摘要，已知回执须显式读取。
func (r FanoutRootPrepareResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动披露根准备的持久时刻及截止。
// 参数说明: 无。
// 返回：固定字符串属性，不移交或恢复本地完成权威。
func (r FanoutRootPrepareResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
