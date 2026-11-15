package job

type ExecutorState uint8

const (
	ExecutorActive ExecutorState = iota + 1
	ExecutorDraining
)

var executorStateNames = [...]string{
	"ACTIVE",
	"DRAINING",
}

// ParseExecutorState 业务作用：读取执行器登记状态的封闭线名，未知状态不能意外开放新分配。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行准入动作。
func ParseExecutorState(text string) (ExecutorState, error) {
	value, err := parseWireName(text, executorStateNames[:])
	return ExecutorState(value), err
}

// WireName 业务作用：交付执行器登记状态的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v ExecutorState) WireName() (string, error) {
	return wireName(uint8(v), executorStateNames[:])
}

// MarshalText 业务作用：将执行器登记状态写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v ExecutorState) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), executorStateNames[:])
}

// UnmarshalText 业务作用：完整核对执行器登记状态的名称后替换原值，失败不能带入另一状态。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *ExecutorState) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, executorStateNames[:])
	if err != nil {
		return err
	}
	*v = ExecutorState(value)
	return nil
}

// MarshalJSON 业务作用：把执行器登记状态编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v ExecutorState) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), executorStateNames[:])
}

// UnmarshalJSON 业务作用：整值验证执行器登记状态后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *ExecutorState) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, executorStateNames[:])
	if err != nil {
		return err
	}
	*v = ExecutorState(value)
	return nil
}
