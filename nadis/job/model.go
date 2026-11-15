package job

import (
	"encoding/json"
	"errors"
)

var ErrWireValue = errors.New("nadis/job: wire value rejected")

const MaxWireJSONBytes = 256

type State uint8

const (
	StateCreated State = iota + 1
	StateQueued
	StateBlocked
	StateRunning
	StateRetryWait
	StateFanoutCreating
	StateWaitingChildren
	StateAwaitingCapability
	StateAwaitingReceipt
	StateReceived
	StateSucceeded
	StateFailed
	StateDead
	StateSkipped
	StateCancelled
)

var stateNames = [...]string{
	"CREATED",
	"QUEUED",
	"BLOCKED",
	"RUNNING",
	"RETRY_WAIT",
	"FANOUT_CREATING",
	"WAITING_CHILDREN",
	"AWAITING_CAPABILITY",
	"AWAITING_RECEIPT",
	"RECEIVED",
	"SUCCEEDED",
	"FAILED",
	"DEAD",
	"SKIPPED",
	"CANCELLED",
}

// ParseState 业务作用：读取普通Run与Fanout分片的持久状态名，未知值不能被当成可调度或已完成状态。
// 参数说明：
// - text：精确大写线名，不去空白、不改大小写。
// 返回：已知状态或零值与ErrWireValue，不推断状态迁移、执行权或租约有效性。
func ParseState(text string) (State, error) {
	value, err := parseWireName(text, stateNames[:])
	return State(value), err
}

// WireName 业务作用：交付可写入Redis字段或消息的固定Run状态名，阻止零值或任意整数成为线协议。
// 参数说明: 无。
// 返回：已知状态的完整名称；无效状态返回空串与ErrWireValue。
func (s State) WireName() (string, error) {
	return wireName(uint8(s), stateNames[:])
}

// MarshalText 业务作用：为文本协议和JSON对象键提供已验证的Run线名，防止映射键使用本地枚举序号。
// 参数说明: 无。
// 返回：独立名称字节；未知状态拒绝且不产生文本。
func (s State) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(s), stateNames[:])
}

// UnmarshalText 业务作用：按精确线名整体替换Run状态，使文本字段和JSON对象键使用相同封闭集合。
// 参数说明：
// - text：最多32字节的原名称，不去空白或改大小写。
// 返回：成功后替换状态；空接收者或非法文本拒绝且保持原值。
func (s *State) UnmarshalText(text []byte) error {
	if s == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, stateNames[:])
	if err != nil {
		return err
	}
	*s = State(value)
	return nil
}

// Terminal 业务作用：判定持久状态是否属于保留与汇总所用的终态集合，不把失败重试或等待状态提前当成完成。
// 参数说明: 无。
// 返回：SUCCEEDED、FAILED、DEAD、SKIPPED和CANCELLED为true；未知状态拒绝，终态值不证明本地工作已真实退出。
func (s State) Terminal() (bool, error) {
	if _, err := s.WireName(); err != nil {
		return false, err
	}
	switch s {
	case StateSucceeded, StateFailed, StateDead, StateSkipped, StateCancelled:
		return true, nil
	default:
		return false, nil
	}
}

// MarshalJSON 业务作用：把已知Run状态编码为共享线名字符串，避免Go枚举序号进入持久消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未知状态拒绝且不交付部分编码。
func (s State) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(s), stateNames[:])
}

// UnmarshalJSON 业务作用：完整验证Run状态后整体替换接收者，复用对象时失败不能覆盖原状态或把null当成默认值。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：成功替换状态；空接收者、null、其它类型、未知名称、语法或容量失败返回ErrWireValue且保持原值。
func (s *State) UnmarshalJSON(data []byte) error {
	if s == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, stateNames[:])
	if err != nil {
		return err
	}
	*s = State(value)
	return nil
}

type DefinitionState uint8

const (
	DefinitionDisabled DefinitionState = iota + 1
	DefinitionEnabled
	DefinitionPaused
	DefinitionConflict
	DefinitionDeleted
)

var definitionStateNames = [...]string{
	"DISABLED",
	"ENABLED",
	"PAUSED",
	"CONFLICT",
	"DELETED",
}

// ParseDefinitionState 业务作用：读取任务定义的共享调度状态，冲突或删除不能因未知名称回退而重新开放调度。
// 参数说明：
// - text：精确持久线名，不规范化输入。
// 返回：已知定义状态；未知名称返回零值与ErrWireValue，不执行定义控制动作。
func ParseDefinitionState(text string) (DefinitionState, error) {
	value, err := parseWireName(text, definitionStateNames[:])
	return DefinitionState(value), err
}

// WireName 业务作用：交付任务定义的固定线名，保持多实现对调度开放、暂停与冲突的相同解释。
// 参数说明: 无。
// 返回：已知名称；零值或未声明序号返回空串与ErrWireValue。
func (s DefinitionState) WireName() (string, error) {
	return wireName(uint8(s), definitionStateNames[:])
}

// MarshalText 业务作用：让文本字段和JSON对象键写出共享定义状态名，不以本地序号表达调度资格。
// 参数说明: 无。
// 返回：独立名称字节；未知定义状态不产生文本。
func (s DefinitionState) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(s), definitionStateNames[:])
}

// UnmarshalText 业务作用：完整验证文本定义状态后才替换原事实，未知名称不能解除原冲突或暂停。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；非法名称或空接收者返回ErrWireValue且保持原值。
func (s *DefinitionState) UnmarshalText(text []byte) error {
	if s == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, definitionStateNames[:])
	if err != nil {
		return err
	}
	*s = DefinitionState(value)
	return nil
}

// MarshalJSON 业务作用：将定义状态写为共享名称字符串，不暴露本地枚举序号或自动默认值。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明状态不产生编码。
func (s DefinitionState) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(s), definitionStateNames[:])
}

// UnmarshalJSON 业务作用：整值验证定义状态，拒绝null或未知值改变复用对象的原调度事实。
// 参数说明：
// - data：受MaxWireJSONBytes限制的单个JSON线名字符串。
// 返回：成功后替换原状态；其它输入固定拒绝且不改接收者。
func (s *DefinitionState) UnmarshalJSON(data []byte) error {
	if s == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, definitionStateNames[:])
	if err != nil {
		return err
	}
	*s = DefinitionState(value)
	return nil
}

type ResultCode uint8

const (
	ResultSuccess ResultCode = iota + 1
	ResultRetry
	ResultFailPermanent
	ResultCancelled
	ResultTimeout
)

var resultCodeNames = [...]string{
	"SUCCESS",
	"RETRY",
	"FAIL_PERMANENT",
	"CANCELLED",
	"TIMEOUT",
}

// ParseResultCode 业务作用：读取Handler共享结果码，区分成功、允许重试和永久失败，不因未知结果自动重放业务。
// 参数说明：
// - text：精确线名，不去空白或按错误正文推断。
// 返回：已知结果码；未知返回零值与ErrWireValue，不执行ACK、重试或终态提交。
func ParseResultCode(text string) (ResultCode, error) {
	value, err := parseWireName(text, resultCodeNames[:])
	return ResultCode(value), err
}

// WireName 业务作用：生成Handler结果的共享名称，避免本地整数或未声明结果进入持久状态裁决。
// 参数说明: 无。
// 返回：固定结果码名称；未知序号返回空串与ErrWireValue。
func (s ResultCode) WireName() (string, error) {
	return wireName(uint8(s), resultCodeNames[:])
}

// MarshalText 业务作用：向文本字段和JSON对象键交付受检结果码名称，不让本地整数改变结果语义。
// 参数说明: 无。
// 返回：独立共享名称字节；未声明结果不产生编码。
func (s ResultCode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(s), resultCodeNames[:])
}

// UnmarshalText 业务作用：以精确文本结果码整体替换接收者，拒绝从未知结果猜测重试或成功。
// 参数说明：
// - text：最多32字节的完整结果线名。
// 返回：已知名称成功替换；其它输入或空接收者固定拒绝且保持原值。
func (s *ResultCode) UnmarshalText(text []byte) error {
	if s == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, resultCodeNames[:])
	if err != nil {
		return err
	}
	*s = ResultCode(value)
	return nil
}

// MarshalJSON 业务作用：将Handler结果编码为协议字符串，使跨语言读取不依赖Go常量顺序。
// 参数说明: 无。
// 返回：完整JSON字符串；无效结果拒绝且无部分产物。
func (s ResultCode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(s), resultCodeNames[:])
}

// UnmarshalJSON 业务作用：完整验证Handler结果后才替换原值，避免非法或缺席结果被误认为成功或可重试。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON线名字符串。
// 返回：已知结果成功替换；空接收者、未知名称、null及其它非法输入拒绝且保持原值。
func (s *ResultCode) UnmarshalJSON(data []byte) error {
	if s == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, resultCodeNames[:])
	if err != nil {
		return err
	}
	*s = ResultCode(value)
	return nil
}

// wireName 业务作用：从固定封闭目录取得线名，零值与目录外序号始终不能获得默认状态。
// 参数说明：
// - value：本包类型的本地序号，只用于索引固定目录。
// - names：对应状态或结果的固定ASCII名称目录。
// 返回：完整名称；无效序号固定拒绝。
func wireName(value uint8, names []string) (string, error) {
	if value == 0 || int(value) > len(names) {
		return "", ErrWireValue
	}
	return names[int(value)-1], nil
}

// parseWireName 业务作用：以精确名称核对封闭协议集合，避免未知值或大小写漂移获得业务含义。
// 参数说明：
// - text：候选原线名，超过32字节直接拒绝。
// - names：本包固定名称目录，不接纳运行期扩展。
// 返回：已声明的本地序号；空、超长或未知名称固定拒绝。
func parseWireName(text string, names []string) (uint8, error) {
	if len(text) == 0 || len(text) > 32 {
		return 0, ErrWireValue
	}
	for index, name := range names {
		if text == name {
			return uint8(index + 1), nil
		}
	}
	return 0, ErrWireValue
}

// encodeWireText 业务作用：只为受检封闭目录中的值建立独立文本，调用方改写字节不能改变原协议值。
// 参数说明：
// - value：本包状态或结果的本地序号。
// - names：对应固定名称目录。
// 返回：完整独立线名字节；非法值固定拒绝。
func encodeWireText(value uint8, names []string) ([]byte, error) {
	name, err := wireName(value, names)
	if err != nil {
		return nil, err
	}
	return []byte(name), nil
}

// decodeWireText 业务作用：在字节转文本前限制工作量，再按同一封闭目录裁决名称，不接纳部分输入。
// 参数说明：
// - text：稳定的原文本字节，最大32字节。
// - names：对应固定状态或结果目录。
// 返回：已知本地序号；超量、空或未知文本固定拒绝。
func decodeWireText(text []byte, names []string) (uint8, error) {
	if len(text) == 0 || len(text) > 32 {
		return 0, ErrWireValue
	}
	return parseWireName(string(text), names)
}

// encodeWireJSON 业务作用：仅对已经受检的固定ASCII线名形成JSON字符串，不调用宿主编码方法。
// 参数说明：
// - value：待验证的本地序号。
// - names：对应的固定名称集合。
// 返回：独立完整编码；非法序号不分配部分消息。
func encodeWireJSON(value uint8, names []string) ([]byte, error) {
	name, err := wireName(value, names)
	if err != nil {
		return nil, err
	}
	encoded := append([]byte{'"'}, name...)
	return append(encoded, '"'), nil
}

// decodeWireJSON 业务作用：先限制单值解析工作，再核对完整字符串与封闭线名，解析失败不展开业务原文。
// 参数说明：
// - data：单个JSON值的稳定输入，最长MaxWireJSONBytes。
// - names：待解释状态或结果的固定目录。
// 返回：完整已知序号；语法、类型、null、容量或未知值返回同一固定错误。
func decodeWireJSON(data []byte, names []string) (uint8, error) {
	if len(data) == 0 || len(data) > MaxWireJSONBytes {
		return 0, ErrWireValue
	}
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return 0, ErrWireValue
	}
	return parseWireName(text, names)
}
