package job

type FanoutRootState uint8

const (
	FanoutRootCreating FanoutRootState = iota + 1
	FanoutRootCommitted
	FanoutRootWaitingChildren
	FanoutRootCancelling
	FanoutRootSucceeded
	FanoutRootPartialFailed
	FanoutRootFailed
	FanoutRootCancelled
	FanoutRootCleaning
	FanoutRootCleaned
)

var fanoutRootStateNames = [...]string{
	"CREATING",
	"COMMITTED",
	"WAITING_CHILDREN",
	"CANCELLING",
	"SUCCEEDED",
	"PARTIAL_FAILED",
	"FAILED",
	"CANCELLED",
	"CLEANING",
	"CLEANED",
}

// ParseFanoutRootState 业务作用：解释Fanout根持久状态，未知状态不能开放监视动作或被误当作终态。
// 参数说明：
// - text：精确根状态线名，不裁剪或转换大小写。
// 返回：合法类别；未知名称返回零值与ErrWireValue，不推断执行权、对账或资源清理已经完成。
func ParseFanoutRootState(text string) (FanoutRootState, error) {
	value, err := parseWireName(text, fanoutRootStateNames[:])
	return FanoutRootState(value), err
}

// WireName 业务作用：交付Fanout根持久状态状态的精确线名，避免本地数值序号进入持久或消息合同。
// 参数说明: 无。
// 返回：完整名称；零值与未知类别拒绝。
func (c FanoutRootState) WireName() (string, error) {
	return wireName(uint8(c), fanoutRootStateNames[:])
}

// MarshalText 业务作用：为Fanout根持久状态状态及JSON对象键提供已知类别文本。
// 参数说明: 无。
// 返回：独立线名字节；零值或未知值拒绝，无部分文本。
func (c FanoutRootState) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(c), fanoutRootStateNames[:])
}

// UnmarshalText 业务作用：完整验证状态名称后替换类别，非法材料不能覆盖原有事实。
// 参数说明：
// - text：最多32字节的精确状态名称。
// 返回：合法时整体替换；空接收者或非法文本拒绝并保持原值。
func (c *FanoutRootState) UnmarshalText(text []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutRootStateNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootState(value)
	return nil
}

// MarshalJSON 业务作用：用精确名称编码Fanout根持久状态类别，禁止数值序号成为外部协议。
// 参数说明: 无。
// 返回：单个JSON字符串；非法类别拒绝且无部分输出。
func (c FanoutRootState) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(c), fanoutRootStateNames[:])
}

// UnmarshalJSON 业务作用：整体核对JSON状态名称，未知或非法类型不能使接收者看似成功。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：验证后整体替换；空接收者、null、未知名称、类型、语法或预算错误拒绝且保持原值。
func (c *FanoutRootState) UnmarshalJSON(data []byte) error {
	if c == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutRootStateNames[:])
	if err != nil {
		return err
	}
	*c = FanoutRootState(value)
	return nil
}
