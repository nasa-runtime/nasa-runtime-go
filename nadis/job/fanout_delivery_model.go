package job

import (
	"encoding/json"
	"errors"
	"log/slog"
)

var (
	ErrFanoutDeliveryRequest      = errors.New("nadis/job: fanout delivery execution declaration rejected")
	ErrFanoutDeliveryRejected     = errors.New("nadis/job: fanout delivery refused")
	ErrFanoutDeliveryVerification = errors.New("nadis/job: fanout delivery verification unavailable")
	ErrFanoutDeliveryUnknown      = errors.New("nadis/job: fanout delivery outcome unknown")
)

type FanoutDeliveryCode string

const (
	FanoutDeliveryOK               FanoutDeliveryCode = "OK"
	FanoutDeliveryAdopted          FanoutDeliveryCode = "ADOPTED"
	FanoutDeliveryRootRejected     FanoutDeliveryCode = "ROOT_REJECTED"
	FanoutDeliveryStateMismatch    FanoutDeliveryCode = "STATE_MISMATCH"
	FanoutDeliveryConflict         FanoutDeliveryCode = "CONFLICT"
	FanoutDeliveryIdentityMismatch FanoutDeliveryCode = "IDENTITY_MISMATCH"
	FanoutDeliveryStorageMismatch  FanoutDeliveryCode = "STORAGE_MISMATCH"
	FanoutDeliveryClockMismatch    FanoutDeliveryCode = "CLOCK_MISMATCH"
	FanoutDeliveryDeadlineExpired  FanoutDeliveryCode = "DEADLINE_EXPIRED"
	FanoutDeliveryIntentMismatch   FanoutDeliveryCode = "INTENT_MISMATCH"
	FanoutDeliveryPlanMismatch     FanoutDeliveryCode = "PLAN_MISMATCH"
	FanoutDeliveryIncomplete       FanoutDeliveryCode = "INCOMPLETE"
	FanoutDeliveryLimit            FanoutDeliveryCode = "LIMIT"
	FanoutDeliveryRetentionLimit   FanoutDeliveryCode = "RETENTION_LIMIT"
)

var fanoutDeliveryCodes = [...]FanoutDeliveryCode{
	FanoutDeliveryOK, FanoutDeliveryAdopted, FanoutDeliveryRootRejected,
	FanoutDeliveryStateMismatch, FanoutDeliveryConflict, FanoutDeliveryIdentityMismatch,
	FanoutDeliveryStorageMismatch, FanoutDeliveryClockMismatch, FanoutDeliveryDeadlineExpired,
	FanoutDeliveryIntentMismatch, FanoutDeliveryPlanMismatch, FanoutDeliveryIncomplete,
	FanoutDeliveryLimit, FanoutDeliveryRetentionLimit,
}

type FanoutDeliveryResultDescription struct {
	Code              FanoutDeliveryCode
	RootRefusalCode   FanoutRootWaitingCode `json:"RootRefusalCode,omitempty"`
	RedisNow          int64
	DeliveredAt       int64
	ReceiptDeadlineAt int64
	NextCursor        int32
	Completed         bool
	MessageIDs        []string
}

type FanoutDeliveryResult struct {
	description *FanoutDeliveryResultDescription
	delivered   *fanoutDeliveryConfirmation
}

type fanoutDeliveryConfirmation struct {
	plan        *fanoutDeliveryPlanState
	request     FanoutDeliveryBatchRequestDescription
	description FanoutDeliveryResultDescription
	previous    *fanoutDeliveryConfirmation
	marker      string
}

// ParseFanoutDeliveryCode 业务作用：把持久投递回执限制在固定结局集合，未知文本不能变成已投递证明。
// 参数说明：
// - text：不裁剪或改写的精确线名。
// 返回：已知类别；空值和未知名称拒绝。
func ParseFanoutDeliveryCode(text string) (FanoutDeliveryCode, error) {
	for _, code := range fanoutDeliveryCodes {
		if string(code) == text {
			return code, nil
		}
	}
	return "", ErrWireValue
}

// WireName 业务作用：只交付已定义的投递结局线名，调用方声明的其它字符串不进入共享协议。
// 参数说明: 无。
// 返回：已知精确线名；非法类别拒绝。
func (c FanoutDeliveryCode) WireName() (string, error) {
	_, err := ParseFanoutDeliveryCode(string(c))
	if err != nil {
		return "", err
	}
	return string(c), nil
}

// MarshalText 业务作用：以封闭线名交付投递类别，未定义字符串不能进入共享文本合同。
// 参数说明: 无。
// 返回：合法线名字节；非法类别拒绝。
func (c FanoutDeliveryCode) MarshalText() ([]byte, error) {
	name, err := c.WireName()
	if err != nil {
		return nil, err
	}
	return []byte(name), nil
}

// UnmarshalText 业务作用：完整验证有界投递线名后替换类别，非法输入不覆盖已有值。
// 参数说明：
// - text：不裁剪或改写的精确线名。
// 返回：合法时整体替换；空接收者、超量或未知名称拒绝。
func (c *FanoutDeliveryCode) UnmarshalText(text []byte) error {
	if c == nil || len(text) > MaxWireJSONBytes {
		return ErrWireValue
	}
	value, err := ParseFanoutDeliveryCode(string(text))
	if err != nil {
		return err
	}
	*c = value
	return nil
}

// MarshalJSON 业务作用：仅编码已定义的投递类别，禁止任意字符串成为持久回执代码。
// 参数说明: 无。
// 返回：单个合法JSON字符串；非法类别拒绝。
func (c FanoutDeliveryCode) MarshalJSON() ([]byte, error) {
	name, err := c.WireName()
	if err != nil {
		return nil, err
	}
	return json.Marshal(name)
}

// UnmarshalJSON 业务作用：原子接纳单个有界JSON线名，类型混淆或未知名称不能替换已有类别。
// 参数说明：
// - data：最多MaxWireJSONBytes的单个JSON字符串。
// 返回：合法时整体替换；空接收者、null、超量或非法文本拒绝。
func (c *FanoutDeliveryCode) UnmarshalJSON(data []byte) error {
	if c == nil || len(data) > MaxWireJSONBytes {
		return ErrWireValue
	}
	var name string
	if err := json.Unmarshal(data, &name); err != nil {
		return ErrWireValue
	}
	value, err := ParseFanoutDeliveryCode(name)
	if err != nil {
		return err
	}
	*c = value
	return nil
}

// Description 业务作用：显式交付本批持久消息、原回执期限和连续游标的独立观察副本。
// 参数说明: 无。
// 返回：完整已知结果或固定拒绝；消息ID切片独立，空句柄拒绝，描述不能重建下一批私有权威。
func (r *FanoutDeliveryResult) Description() (FanoutDeliveryResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutDeliveryResultDescription{}, ErrFanoutDeliveryRequest
	}
	v := *r.description
	v.MessageIDs = append([]string{}, v.MessageIDs...)
	return v, nil
}

// String 业务作用：默认格式化不展开根身份、消息坐标或投递链。
// 参数说明: 无。
// 返回：固定结果类别。
func (r FanoutDeliveryResult) String() string {
	return "job.FanoutDeliveryResult"
}

// GoString 业务作用：详细格式化保持原投递与前批证明私有。
// 参数说明: 无。
// 返回：固定结果类别。
func (r FanoutDeliveryResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录目标、消息或执行控制材料。
// 参数说明: 无。
// 返回：固定字符串属性，不表示业务已执行或未决责任已清除。
func (r FanoutDeliveryResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
