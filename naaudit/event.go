// Package naaudit 提供有界结构化审计事实、固定JSON到Outbox映射、有界同步接纳及同事务写入合同。
// 事实真实性与脱敏由业务入口负责，审计映射不授予认证、租户权限或持久提交凭证。
package naaudit

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	outbox "nasa/naoutbox-core"
)

const (
	MaxActorBytes        = 190
	MaxActionBytes       = 128
	MaxResourceBytes     = 4096
	MaxContextEntries    = 64
	MaxContextKeyBytes   = 128
	MaxContextValueBytes = 4096
	MaxPayloadBytes      = outbox.MaxPayloadBytes
)

var (
	ErrInvalid  = errors.New("naaudit: invalid audit declaration")
	ErrCapacity = errors.New("naaudit: audit capacity exceeded")
	ErrWrite    = errors.New("naaudit: audit write unconfirmed")
)

type AuditOutcome uint8

const (
	Success AuditOutcome = iota + 1
	Failure
)

// Valid 业务作用：只接受业务明确声明的成功或失败结局，零值不能冒充已经核实的审计事实。
// 参数说明: 无。
// 返回：Success或Failure为true，其它整数为false。
func (o AuditOutcome) Valid() bool {
	return o == Success || o == Failure
}

// MarshalJSON 业务作用：使用固定snake_case结局编码保持审计正文可互读，拒绝未确认整数。
// 参数说明: 无。
// 返回：两个明确结局的JSON字符串；非法值返回ErrInvalid，不推断成功或失败。
func (o AuditOutcome) MarshalJSON() ([]byte, error) {
	switch o {
	case Success:
		return []byte(`"success"`), nil
	case Failure:
		return []byte(`"failure"`), nil
	default:
		return nil, ErrInvalid
	}
}

type AuditEventConfig struct {
	Actor            string
	Action           string
	Resource         string
	Outcome          AuditOutcome
	OccurredAtMillis uint64
	Context          map[string]string
}

// AuditEvent只保存冻结的已声明事实，普通格式化隐藏主体、资源和附加材料。
type AuditEvent struct {
	state *auditEventState
}

type auditEventState struct {
	config  AuditEventConfig
	payload []byte
}

// NewAuditEvent 业务作用：在写入前冻结受预算约束的主体、动作、资源、结局、业务时刻与脱敏上下文。
// 参数说明：
// - config：已认证并核实的业务事实；时间完整保留uint64毫秒，Context只携带可安全存储的信息。
// 返回：独立不可变事件；非法结局、UTF8、NUL、空必填身份或越界返回ErrInvalid/ErrCapacity，不读取时钟或写入存储。
func NewAuditEvent(config AuditEventConfig) (*AuditEvent, error) {
	if !config.Outcome.Valid() || !auditText(config.Actor, MaxActorBytes, false) || !auditText(config.Action, MaxActionBytes, false) || !auditText(config.Resource, MaxResourceBytes, false) {
		return nil, ErrInvalid
	}
	if len(config.Context) > MaxContextEntries {
		return nil, ErrCapacity
	}
	for key, value := range config.Context {
		if !auditText(key, MaxContextKeyBytes, false) || !auditText(value, MaxContextValueBytes, true) {
			return nil, ErrInvalid
		}
	}
	// 不保留可变map或大字符串的原切片，后续调用方修改声明不能改变已准备的事实正文。
	frozen := cloneAuditConfig(config)
	payload, err := encodeAudit(frozen)
	if err != nil {
		return nil, err
	}
	return &AuditEvent{state: &auditEventState{
		config:  frozen,
		payload: payload,
	}}, nil
}

// auditText 业务作用：在复制审计材料前限制字节并防止跨语言字符替换，保留合法输入的原始身份。
// 参数说明：
// - value：业务提供的原文本。
// - limit：该字段允许的最大UTF8字节数。
// - allowEmpty：附加上下文值可为空，主体和上下文键不可为空。
// 返回：字节、UTF8与NUL边界全部符合为true，不trim或规范化。
func auditText(value string, limit int, allowEmpty bool) bool {
	return (allowEmpty || value != "") && len(value) <= limit && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}

// cloneAuditConfig 业务作用：隔离外部map及字符串底层保留，保证构造、快照和派生事件不共享可变声明。
// 参数说明：
// - config：已经验证字段及集合上限的审计声明。
// 返回：全部字段原字节不变、Context独立且非nil的声明副本。
func cloneAuditConfig(config AuditEventConfig) AuditEventConfig {
	cloned := AuditEventConfig{
		Actor:            strings.Clone(config.Actor),
		Action:           strings.Clone(config.Action),
		Resource:         strings.Clone(config.Resource),
		Outcome:          config.Outcome,
		OccurredAtMillis: config.OccurredAtMillis,
		Context:          make(map[string]string, len(config.Context)),
	}
	for key, value := range config.Context {
		cloned.Context[strings.Clone(key)] = strings.Clone(value)
	}
	return cloned
}

// Snapshot 业务作用：向授权业务交付独立事实快照，不允许通过可变map改写原事件。
// 参数说明: 无。
// 返回：完整原字节声明；空接收者或零值返回ErrInvalid，不生成默认审计事实。
func (e *AuditEvent) Snapshot() (AuditEventConfig, error) {
	if e == nil || e.state == nil {
		return AuditEventConfig{}, ErrInvalid
	}
	return cloneAuditConfig(e.state.config), nil
}

// WithContext 业务作用：基于原冻结事实派生新的脱敏关联上下文，相同键覆盖且不修改原事件。
// 参数说明：
// - key：1至128字节的上下文名称，不授予租户或认证权限。
// - value：最多4096字节的可安全持久化文本，可为空。
// 返回：重新通过全部预算核验的独立事件；非法值或第65个新键拒绝，原事件保持有效。
func (e *AuditEvent) WithContext(key, value string) (*AuditEvent, error) {
	if !auditText(key, MaxContextKeyBytes, false) || !auditText(value, MaxContextValueBytes, true) {
		return nil, ErrInvalid
	}
	config, err := e.Snapshot()
	if err != nil {
		return nil, err
	}
	if _, exists := config.Context[key]; !exists && len(config.Context) >= MaxContextEntries {
		return nil, ErrCapacity
	}
	config.Context[key] = value
	return NewAuditEvent(config)
}

// MarshalJSON 业务作用：交付固定字段顺序和上下文键序的原始审计JSON，不展开任意宿主编码器。
// 参数说明: 无。
// 返回：独立正文副本；零值返回ErrInvalid，调用方修改返回字节不能改变事件。
func (e AuditEvent) MarshalJSON() ([]byte, error) {
	if e.state == nil {
		return nil, ErrInvalid
	}
	return append([]byte(nil), e.state.payload...), nil
}

// UnmarshalJSON 业务作用：禁止把JSON解码的表面成功当作已验证事实，事件仅由显式声明入口建立。
// 参数说明：
// - data：外部JSON材料，本方法不读取、保留或输出其正文。
// 返回：始终ErrInvalid，原事件保持不变；业务须核实原材料后显式调用NewAuditEvent。
func (e *AuditEvent) UnmarshalJSON(data []byte) error {
	// 私有字段不能由标准解码器静默忽略后返回nil，否则旧事件可能被误当作新输入的审计事实。
	return ErrInvalid
}

// IntoOutboxEvent 业务作用：用统一映射创建可稳定重投的Outbox事件，交给明确的写入端承担持久责任。
// 参数说明: 无。
// 返回：新UUID、Audit聚合类型、actor聚合标识、action事件类型、system租户及独立JSON正文；无效事件或随机身份失败不交付事件。
func (e *AuditEvent) IntoOutboxEvent() (outbox.OutboxEvent, error) {
	if e == nil || e.state == nil {
		return outbox.OutboxEvent{}, ErrInvalid
	}
	// Context中的tenant只属于审计事实，不能被提升为Outbox的受信租户归因。
	event, err := outbox.NewOutboxEvent("Audit", e.state.config.Actor, e.state.config.Action, e.state.payload)
	if err != nil {
		return outbox.OutboxEvent{}, NewAuditWriteError(err)
	}
	return event, nil
}

// String 业务作用：阻止普通运行日志意外输出持久审计主体、资源或上下文。
// 参数说明: 无。
// 返回：固定事件类型摘要，事实读取须显式调用Snapshot或MarshalJSON。
func (e AuditEvent) String() string {
	return "naaudit.AuditEvent"
}

// GoString 业务作用：详细格式化同样保持原审计材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (e AuditEvent) GoString() string {
	return e.String()
}

// AuditSink的nil仅证明实现声明的同步记录条件，不自动推断持久性、事务提交或下游投递。
type AuditSink interface {
	// Record 业务作用：同步交付已核实并脱敏的审计事实，具体实现声明接纳与持久边界。
	// 参数说明：
	// - ctx：覆盖原调用、写入和真实收尾的预算。
	// - event：不可变审计事实，空值或非法声明须拒绝。
	// 返回：实现完成同步接纳时nil；失败须保留输入责任，不用异步日志代替持久审计。
	Record(ctx context.Context, event *AuditEvent) error
}

// TransactionalAuditSink必须加入同一业务事务，禁止缺失事务时退化为autocommit。
type TransactionalAuditSink interface {
	// RecordTransactional 业务作用：把审计事实与本地业务写加入同源原事务，任一拒绝阻止不完整提交。
	// 参数说明：
	// - ctx：已经携带原来源活跃业务事务的预算。
	// - event：需与业务共同提交或回滚的不可变审计事实。
	// 返回：nil只证明事务内追加及必要通知登记完成，最外层提交仍由宿主确认；缺失、跨源或写入失败须撤销提交资格。
	RecordTransactional(ctx context.Context, event *AuditEvent) error
}

var _ json.Marshaler = AuditOutcome(0)
var _ json.Marshaler = AuditEvent{}
var _ json.Unmarshaler = (*AuditEvent)(nil)
