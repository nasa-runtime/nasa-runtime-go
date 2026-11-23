package job

type Concurrency uint8

const (
	ConcurrencySerialQueue Concurrency = iota + 1
	ConcurrencyDiscardIfRunning
	ConcurrencyParallel
)

var concurrencyNames = [...]string{
	"SERIAL_QUEUE",
	"DISCARD_IF_RUNNING",
	"PARALLEL",
}

// ParseConcurrency 业务作用：读取任务并发策略的封闭线名，未知策略不能让串行任务意外并行。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseConcurrency(text string) (Concurrency, error) {
	value, err := parseWireName(text, concurrencyNames[:])
	return Concurrency(value), err
}

// WireName 业务作用：交付任务并发策略的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v Concurrency) WireName() (string, error) {
	return wireName(uint8(v), concurrencyNames[:])
}

// MarshalText 业务作用：将任务并发策略写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v Concurrency) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), concurrencyNames[:])
}

// UnmarshalText 业务作用：完整核对任务并发策略的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *Concurrency) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, concurrencyNames[:])
	if err != nil {
		return err
	}
	*v = Concurrency(value)
	return nil
}

// MarshalJSON 业务作用：把任务并发策略编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v Concurrency) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), concurrencyNames[:])
}

// UnmarshalJSON 业务作用：整值验证任务并发策略后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *Concurrency) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, concurrencyNames[:])
	if err != nil {
		return err
	}
	*v = Concurrency(value)
	return nil
}

type Misfire uint8

const (
	MisfireDoNothing Misfire = iota + 1
	MisfireFireOnceNow
	MisfireCatchUp
)

var misfireNames = [...]string{
	"DO_NOTHING",
	"FIRE_ONCE_NOW",
	"CATCH_UP",
}

// ParseMisfire 业务作用：读取错过触发时刻的处理策略的封闭线名，未知策略不能额外补发已错过的业务。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseMisfire(text string) (Misfire, error) {
	value, err := parseWireName(text, misfireNames[:])
	return Misfire(value), err
}

// WireName 业务作用：交付错过触发时刻的处理策略的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v Misfire) WireName() (string, error) {
	return wireName(uint8(v), misfireNames[:])
}

// MarshalText 业务作用：将错过触发时刻的处理策略写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v Misfire) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), misfireNames[:])
}

// UnmarshalText 业务作用：完整核对错过触发时刻的处理策略的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *Misfire) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, misfireNames[:])
	if err != nil {
		return err
	}
	*v = Misfire(value)
	return nil
}

// MarshalJSON 业务作用：把错过触发时刻的处理策略编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v Misfire) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), misfireNames[:])
}

// UnmarshalJSON 业务作用：整值验证错过触发时刻的处理策略后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *Misfire) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, misfireNames[:])
	if err != nil {
		return err
	}
	*v = Misfire(value)
	return nil
}

type Trigger uint8

const (
	TriggerScheduled Trigger = iota + 1
	TriggerFanoutOnly
)

var triggerNames = [...]string{
	"SCHEDULED",
	"FANOUT_ONLY",
}

// ParseTrigger 业务作用：读取普通调度与仅Fanout能力的触发声明的封闭线名，未知声明不能让仅Fanout能力进入普通调度。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseTrigger(text string) (Trigger, error) {
	value, err := parseWireName(text, triggerNames[:])
	return Trigger(value), err
}

// WireName 业务作用：交付普通调度与仅Fanout能力的触发声明的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v Trigger) WireName() (string, error) {
	return wireName(uint8(v), triggerNames[:])
}

// MarshalText 业务作用：将普通调度与仅Fanout能力的触发声明写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v Trigger) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), triggerNames[:])
}

// UnmarshalText 业务作用：完整核对普通调度与仅Fanout能力的触发声明的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *Trigger) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, triggerNames[:])
	if err != nil {
		return err
	}
	*v = Trigger(value)
	return nil
}

// MarshalJSON 业务作用：把普通调度与仅Fanout能力的触发声明编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v Trigger) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), triggerNames[:])
}

// UnmarshalJSON 业务作用：整值验证普通调度与仅Fanout能力的触发声明后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *Trigger) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, triggerNames[:])
	if err != nil {
		return err
	}
	*v = Trigger(value)
	return nil
}

type ScheduleType uint8

const (
	ScheduleCron ScheduleType = iota + 1
	ScheduleFixedRate
	ScheduleFixedDelay
	ScheduleManual
	ScheduleFanoutOnly
)

var scheduleTypeNames = [...]string{
	"CRON",
	"FIXED_RATE",
	"FIXED_DELAY",
	"MANUAL",
	"FANOUT_ONLY",
}

// ParseScheduleType 业务作用：读取任务调度类型的封闭线名，未知类型不能被解释为另一种逻辑触发时钟。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseScheduleType(text string) (ScheduleType, error) {
	value, err := parseWireName(text, scheduleTypeNames[:])
	return ScheduleType(value), err
}

// WireName 业务作用：交付任务调度类型的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v ScheduleType) WireName() (string, error) {
	return wireName(uint8(v), scheduleTypeNames[:])
}

// MarshalText 业务作用：将任务调度类型写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v ScheduleType) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), scheduleTypeNames[:])
}

// UnmarshalText 业务作用：完整核对任务调度类型的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *ScheduleType) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, scheduleTypeNames[:])
	if err != nil {
		return err
	}
	*v = ScheduleType(value)
	return nil
}

// MarshalJSON 业务作用：把任务调度类型编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v ScheduleType) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), scheduleTypeNames[:])
}

// UnmarshalJSON 业务作用：整值验证任务调度类型后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *ScheduleType) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, scheduleTypeNames[:])
	if err != nil {
		return err
	}
	*v = ScheduleType(value)
	return nil
}

type FanoutFailurePolicy uint8

const (
	FanoutReassignOnFailure FanoutFailurePolicy = iota + 1
	FanoutStrictSnapshot
	FanoutBestEffort
)

var fanoutFailurePolicyNames = [...]string{
	"REASSIGN_ON_FAILURE",
	"STRICT_SNAPSHOT",
	"BEST_EFFORT",
}

// permitsCapacityReassignment 业务作用：识别可以接续容量换节点历史的根策略。
// 参数说明: 无。
// 返回：故障改派与尽力完成均允许容量换节点；具体分片的持久权限仍由原桶核对。
func (v FanoutFailurePolicy) permitsCapacityReassignment() bool {
	return v == FanoutReassignOnFailure || v == FanoutBestEffort
}

// ParseFanoutFailurePolicy 业务作用：读取Fanout目标失效处理策略的封闭线名，未知策略不能改变重新分配或聚合责任。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseFanoutFailurePolicy(text string) (FanoutFailurePolicy, error) {
	value, err := parseWireName(text, fanoutFailurePolicyNames[:])
	return FanoutFailurePolicy(value), err
}

// WireName 业务作用：交付Fanout目标失效处理策略的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v FanoutFailurePolicy) WireName() (string, error) {
	return wireName(uint8(v), fanoutFailurePolicyNames[:])
}

// MarshalText 业务作用：将Fanout目标失效处理策略写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v FanoutFailurePolicy) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), fanoutFailurePolicyNames[:])
}

// UnmarshalText 业务作用：完整核对Fanout目标失效处理策略的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *FanoutFailurePolicy) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, fanoutFailurePolicyNames[:])
	if err != nil {
		return err
	}
	*v = FanoutFailurePolicy(value)
	return nil
}

// MarshalJSON 业务作用：把Fanout目标失效处理策略编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v FanoutFailurePolicy) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), fanoutFailurePolicyNames[:])
}

// UnmarshalJSON 业务作用：整值验证Fanout目标失效处理策略后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *FanoutFailurePolicy) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, fanoutFailurePolicyNames[:])
	if err != nil {
		return err
	}
	*v = FanoutFailurePolicy(value)
	return nil
}

type PubSubMode uint8

const (
	PubSubSharded PubSubMode = iota + 1
	PubSubBroadcast
)

var pubSubModeNames = [...]string{
	"SHARDED",
	"BROADCAST",
}

// ParsePubSubMode 业务作用：读取Fanout通知发布模式的封闭线名，未知模式不能自动降级广播或扩大通知范围。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParsePubSubMode(text string) (PubSubMode, error) {
	value, err := parseWireName(text, pubSubModeNames[:])
	return PubSubMode(value), err
}

// WireName 业务作用：交付Fanout通知发布模式的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v PubSubMode) WireName() (string, error) {
	return wireName(uint8(v), pubSubModeNames[:])
}

// MarshalText 业务作用：将Fanout通知发布模式写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v PubSubMode) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), pubSubModeNames[:])
}

// UnmarshalText 业务作用：完整核对Fanout通知发布模式的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *PubSubMode) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, pubSubModeNames[:])
	if err != nil {
		return err
	}
	*v = PubSubMode(value)
	return nil
}

// MarshalJSON 业务作用：把Fanout通知发布模式编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v PubSubMode) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), pubSubModeNames[:])
}

// UnmarshalJSON 业务作用：整值验证Fanout通知发布模式后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *PubSubMode) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, pubSubModeNames[:])
	if err != nil {
		return err
	}
	*v = PubSubMode(value)
	return nil
}

type SerialOverflowPolicy uint8

const (
	SerialOverflowSkipOldest SerialOverflowPolicy = iota + 1
	SerialOverflowSkipNewest
)

var serialOverflowPolicyNames = [...]string{
	"SKIP_OLDEST",
	"SKIP_NEWEST",
}

// ParseSerialOverflowPolicy 业务作用：读取串行等待积压溢出策略的封闭线名，未知策略不能擅自丢弃队列的另一端。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseSerialOverflowPolicy(text string) (SerialOverflowPolicy, error) {
	value, err := parseWireName(text, serialOverflowPolicyNames[:])
	return SerialOverflowPolicy(value), err
}

// WireName 业务作用：交付串行等待积压溢出策略的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v SerialOverflowPolicy) WireName() (string, error) {
	return wireName(uint8(v), serialOverflowPolicyNames[:])
}

// MarshalText 业务作用：将串行等待积压溢出策略写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v SerialOverflowPolicy) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), serialOverflowPolicyNames[:])
}

// UnmarshalText 业务作用：完整核对串行等待积压溢出策略的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *SerialOverflowPolicy) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, serialOverflowPolicyNames[:])
	if err != nil {
		return err
	}
	*v = SerialOverflowPolicy(value)
	return nil
}

// MarshalJSON 业务作用：把串行等待积压溢出策略编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v SerialOverflowPolicy) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), serialOverflowPolicyNames[:])
}

// UnmarshalJSON 业务作用：整值验证串行等待积压溢出策略后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *SerialOverflowPolicy) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, serialOverflowPolicyNames[:])
	if err != nil {
		return err
	}
	*v = SerialOverflowPolicy(value)
	return nil
}

type WireCodec uint8

const (
	WireCodecJSON WireCodec = iota + 1
	WireCodecProtobuf
	WireCodecRaw
)

var wireCodecNames = [...]string{
	"JSON",
	"PROTOBUF",
	"RAW",
}

// ParseWireCodec 业务作用：读取任务载荷编码的封闭线名，未知编码不能把正文交给错误的解码器。
// 参数说明：
// - text：精确大写线名，不去空白或更改大小写。
// 返回：已知值；未知或缺席名称返回零值与ErrWireValue，不执行策略动作。
func ParseWireCodec(text string) (WireCodec, error) {
	value, err := parseWireName(text, wireCodecNames[:])
	return WireCodec(value), err
}

// WireName 业务作用：交付任务载荷编码的固定协议名称，避免本地常量序号改变业务解释。
// 参数说明: 无。
// 返回：完整已知名称；零值或目录外序号返回空串与ErrWireValue。
func (v WireCodec) WireName() (string, error) {
	return wireName(uint8(v), wireCodecNames[:])
}

// MarshalText 业务作用：将任务载荷编码写成共享线名，使文本字段和JSON对象键不依赖本地序号。
// 参数说明: 无。
// 返回：独立名称字节；无效值不产生部分文本。
func (v WireCodec) MarshalText() ([]byte, error) {
	return encodeWireText(uint8(v), wireCodecNames[:])
}

// UnmarshalText 业务作用：完整核对任务载荷编码的名称后替换原值，失败不能带入另一策略。
// 参数说明：
// - text：最多32字节的精确线名。
// 返回：成功后替换；空接收者或非法文本返回ErrWireValue且保留原值。
func (v *WireCodec) UnmarshalText(text []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireText(text, wireCodecNames[:])
	if err != nil {
		return err
	}
	*v = WireCodec(value)
	return nil
}

// MarshalJSON 业务作用：把任务载荷编码编码为共享名称字符串，防止整数序号进入持久配置或消息。
// 参数说明: 无。
// 返回：完整JSON字符串；未声明值固定拒绝且无部分编码。
func (v WireCodec) MarshalJSON() ([]byte, error) {
	return encodeWireJSON(uint8(v), wireCodecNames[:])
}

// UnmarshalJSON 业务作用：整值验证任务载荷编码后发布新值，null或未知输入不能改变复用对象的原事实。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串，解码后仍须精确匹配线名。
// 返回：已知值成功替换；其它类型、语法、容量或未知值拒绝且保持原值。
func (v *WireCodec) UnmarshalJSON(data []byte) error {
	if v == nil {
		return ErrWireValue
	}
	value, err := decodeWireJSON(data, wireCodecNames[:])
	if err != nil {
		return err
	}
	*v = WireCodec(value)
	return nil
}

// PublishCommand 业务作用：给出已声明通知模式对应的原子发布命令，未知模式不能悄然选择广播。
// 参数说明: 无。
// 返回：SHARDED为SPUBLISH、BROADCAST为PUBLISH；未知值返回空串与ErrWireValue，不实际发布消息。
func (v PubSubMode) PublishCommand() (string, error) {
	switch v {
	case PubSubSharded:
		return "SPUBLISH", nil
	case PubSubBroadcast:
		return "PUBLISH", nil
	default:
		return "", ErrWireValue
	}
}
