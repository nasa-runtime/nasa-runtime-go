package job

// RegistrationCode 表示原登记脚本的封闭结局，数值序号不参与消息或持久身份。
type RegistrationCode uint8

const (
	RegistrationCreated RegistrationCode = iota + 1
	RegistrationAdopted
	RegistrationStale
	RegistrationConflict
	RegistrationDeleted
	RegistrationSourceMismatch
)

var registrationNames = [...]string{
	"OK",
	"ADOPTED",
	"STALE",
	"CONFLICT",
	"DELETED",
	"SOURCE_MISMATCH",
}

// RegistrationResult 保留本次脚本的完整回执；SourceMismatch不提供既有来源或修订，Revision为0，其它已知结局提供正修订。
type RegistrationResult struct {
	Code     RegistrationCode
	Revision int64
}

// ParseRegistrationCode 业务作用：解释定义登记脚本的封闭结局，未知回复不能成为已登记证据。
// 参数说明：
// - text：精确共享状态码，不去空白或改大小写。
// 返回：已知结局；非法名称返回零值和ErrWireValue，不证明脚本已发出或生效。
func ParseRegistrationCode(text string) (RegistrationCode, error) {
	value, err := parseWireName(text, registrationNames[:])
	return RegistrationCode(value), err
}

// WireName 业务作用：交付已知登记结局的共享名称，使本地枚举序号不进入回执文本。
// 参数说明: 无。
// 返回：完整已知名称；零值或未知值返回空串和ErrWireValue。
func (c RegistrationCode) WireName() (string, error) {
	return wireName(uint8(c), registrationNames[:])
}

// MarshalText 业务作用：为登记回执或JSON对象键交付精确结局名称。
// 参数说明: 无。
// 返回：独立名称字节；零值或未知值拒绝且无部分文本。
func (c RegistrationCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), registrationNames[:])
}

// UnmarshalText 业务作用：完整核对登记结局后替换接收者，非法文本不能覆盖已有回执类别。
// 参数说明：
// - text：最多32字节的精确名称。
// 返回：成功后替换；空接收者或非法文本拒绝，保留原值。
func (c *RegistrationCode) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, registrationNames[:])
	if err != nil {
		return err
	}
	*c = RegistrationCode(value)
	return nil
}

// MarshalJSON 业务作用：以共享名称编码登记回执类别，避免数值序号被误读为持久状态。
// 参数说明: 无。
// 返回：完整JSON字符串；零值或未知值拒绝且无部分编码。
func (c RegistrationCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), registrationNames[:])
}

// UnmarshalJSON 业务作用：只接受单个已知名称字符串，失败不把已有登记结局改成默认成功或空值。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：成功替换；null、未知名称、错误类型、预算或语法拒绝且保留原值，空接收者拒绝。
func (c *RegistrationCode) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, registrationNames[:])
	if err != nil {
		return err
	}
	*c = RegistrationCode(value)
	return nil
}
