package nasaga_runtime

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// Snapshot 是协调服务返回的实例事实；所有字段均为值类型，不持有可变业务正文。
type Snapshot struct {
	TenantID          string
	SagaID            string
	Workflow          string
	DefinitionVersion uint32
	DefinitionDigest  string
	BusinessKey       string
	Status            string
	ControlState      string
	Direction         string
	CurrentStep       Optional[string]
	StateVersion      uint64
	ControlVersion    uint64
	DeadlineAtMillis  Optional[int64]
	FailureCode       Optional[string]
	Traceparent       Optional[string]
	CreatedAtMillis   Optional[int64]
	UpdatedAtMillis   Optional[int64]
}

// StartDisposition 只表示创建事务裁决，不表示工作流已经完成。
type StartDisposition string

const (
	StartCommitted StartDisposition = "Committed"
	StartDuplicate StartDisposition = "Duplicate"
)

// StartReceipt 保存已通过完整性和冻结身份校验的服务端收据。
type StartReceipt struct {
	disposition   StartDisposition
	requestDigest string
	snapshot      Snapshot
}

// VerifyReceipt 业务作用：在对外确认创建成功前严格校验收据与冻结身份，拒绝其它实例的成功事实。
// 参数说明：
// - encoded：来自受信服务的 HTTP 200 原始正文；调用方仍负责认证目标和限制读取容量。
// - maximum：允许的响应字节上限，必须为正。
// - expectedRequestDigest：已有权威证据中的 request_digest；首次没有此证据时传空字符串。
// 返回：Committed/Duplicate 的完整收据；损坏、错配或容量非法返回 ErrStartReceipt，不能据此推断远端未提交。
func (s StartIntent) VerifyReceipt(encoded []byte, maximum int, expectedRequestDigest string) (StartReceipt, error) {
	if len(s.body) == 0 || maximum <= 0 || len(encoded) > maximum || !validJSONDocument(encoded) ||
		(expectedRequestDigest != "" && !lowerHex(expectedRequestDigest, 64)) {
		return StartReceipt{}, ErrStartReceipt
	}
	fields, err := protocolObject(encoded, []string{"status", "request_digest", "saga"})
	if err != nil || len(fields) != 3 {
		return StartReceipt{}, ErrStartReceipt
	}
	status, err := protocolString(fields["status"])
	if err != nil || status != string(StartCommitted) && status != string(StartDuplicate) {
		return StartReceipt{}, ErrStartReceipt
	}
	digest, err := protocolString(fields["request_digest"])
	if err != nil || !lowerHex(digest, 64) || expectedRequestDigest != "" && digest != expectedRequestDigest {
		return StartReceipt{}, ErrStartReceipt
	}
	snapshot, err := decodeSnapshot(fields["saga"])
	if err != nil {
		return StartReceipt{}, ErrStartReceipt
	}
	// Duplicate 可能指向同一业务槽位的其它实例，必须在任何成功发布前复验全部冻结身份。
	identity := s.identity
	if snapshot.TenantID != identity.TenantID || snapshot.SagaID != identity.SagaID ||
		snapshot.Workflow != identity.Workflow || snapshot.BusinessKey != identity.BusinessKey ||
		snapshot.DefinitionVersion != identity.DefinitionVersion ||
		identity.ExpectedDefinitionDigest != "" && snapshot.DefinitionDigest != identity.ExpectedDefinitionDigest ||
		snapshot.DeadlineAtMillis.Present != s.deadline.Present ||
		s.deadline.Present && snapshot.DeadlineAtMillis.Value != s.deadline.Value {
		return StartReceipt{}, ErrStartReceipt
	}
	return StartReceipt{
		disposition:   StartDisposition(status),
		requestDigest: digest,
		snapshot:      snapshot,
	}, nil
}

// Disposition 业务作用：向调用方区分首次提交与相同业务意图的重复提交。
// 参数说明: 无。
// 返回：有效收据返回 Committed 或 Duplicate，零值返回空值，不能据此确认成功。
func (r StartReceipt) Disposition() StartDisposition {
	return r.disposition
}

// RequestDigest 业务作用：保留协调服务确认的语义摘要，供后续尝试或持久记录复验。
// 参数说明: 无。
// 返回：服务端小写 SHA-256 文本；不以本地正文摘要替换，零值返回空字符串。
func (r StartReceipt) RequestDigest() string {
	return r.requestDigest
}

// Snapshot 业务作用：交付与本次冻结意图相匹配的实例事实。
// 参数说明: 无。
// 返回：独立值副本；后续流程结果仍需从协调服务读取。
func (r StartReceipt) Snapshot() Snapshot {
	return r.snapshot
}

// String 业务作用：记录创建裁决时隐藏业务身份、原因和摘要。
// 参数说明: 无。
// 返回：仅包含已校验创建状态的文本。
func (r StartReceipt) String() string {
	return "nasaga.StartReceipt{status:" + string(r.disposition) + "}"
}

// GoString 业务作用：阻止详细格式化展开收据中的业务身份。
// 参数说明: 无。
// 返回：与 String 相同的脱敏文本。
func (r StartReceipt) GoString() string {
	return r.String()
}

// decodeSnapshot 业务作用：拒绝缺少身份或顺序字段的实例快照，不把 JSON 默认零值当作权威事实。
// 参数说明：
// - encoded：已在有界入口完成完整 JSON 文档校验的 saga 字段。
// 返回：封闭状态、整数和可空字段完整合法的快照；任何字段损坏返回 ErrStartReceipt。
func decodeSnapshot(encoded []byte) (Snapshot, error) {
	fields, err := protocolObject(encoded, []string{
		"tenant_id", "saga_id", "workflow", "definition_version", "definition_digest", "business_key",
		"status", "control_state", "direction", "current_step", "state_version", "control_version",
		"deadline_at_ms", "failure_code", "traceparent", "created_at_ms", "updated_at_ms",
	})
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	var result Snapshot
	required := []struct {
		name string
		dest *string
	}{
		{
			name: "tenant_id",
			dest: &result.TenantID,
		},
		{
			name: "saga_id",
			dest: &result.SagaID,
		},
		{
			name: "workflow",
			dest: &result.Workflow,
		},
		{
			name: "definition_digest",
			dest: &result.DefinitionDigest,
		},
		{
			name: "business_key",
			dest: &result.BusinessKey,
		},
		{
			name: "status",
			dest: &result.Status,
		},
		{
			name: "control_state",
			dest: &result.ControlState,
		},
		{
			name: "direction",
			dest: &result.Direction,
		},
	}
	for _, field := range required {
		value, err := protocolString(fields[field.name])
		if err != nil {
			return Snapshot{}, ErrStartReceipt
		}
		*field.dest = value
	}
	version, err := protocolUint(fields["definition_version"], 32)
	if err != nil || version == 0 {
		return Snapshot{}, ErrStartReceipt
	}
	result.DefinitionVersion = uint32(version)
	result.StateVersion, err = protocolUint(fields["state_version"], 64)
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	result.ControlVersion, err = protocolUint(fields["control_version"], 64)
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	if !validOpaque(result.TenantID, 256) || !validOpaque(result.SagaID, 256) ||
		!validStructured(result.Workflow) || !lowerHex(result.DefinitionDigest, 64) ||
		!validOpaque(result.BusinessKey, 256) {
		return Snapshot{}, ErrStartReceipt
	}
	// 未知状态没有可确认的业务含义，不能在协议扩展时静默按 RUNNING 或零值继续使用。
	if !validSagaStatus(result.Status) {
		return Snapshot{}, ErrStartReceipt
	}
	if result.ControlState != "ACTIVE" && result.ControlState != "PAUSED" ||
		result.Direction != "FORWARD" && result.Direction != "COMPENSATING" {
		return Snapshot{}, ErrStartReceipt
	}
	result.CurrentStep, err = optionalString(fields["current_step"])
	if err != nil || result.CurrentStep.Present && !validStructured(result.CurrentStep.Value) {
		return Snapshot{}, ErrStartReceipt
	}
	result.Traceparent, err = optionalString(fields["traceparent"])
	if err != nil || result.Traceparent.Present && !validTraceparent(result.Traceparent.Value) {
		return Snapshot{}, ErrStartReceipt
	}
	result.FailureCode, err = optionalString(fields["failure_code"])
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	result.DeadlineAtMillis, err = optionalMillis(fields["deadline_at_ms"])
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	result.CreatedAtMillis, err = optionalMillis(fields["created_at_ms"])
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	result.UpdatedAtMillis, err = optionalMillis(fields["updated_at_ms"])
	if err != nil {
		return Snapshot{}, ErrStartReceipt
	}
	return result, nil
}

// validSagaStatus 业务作用：为查询条件和实例事实共用同一封闭状态集合。
// 参数说明：
// - value：协调协议的状态文本，不进行大小写转换。
// 返回：当前公开状态之一时为 true，未知状态必须由协议演进明确引入。
func validSagaStatus(value string) bool {
	switch value {
	case "RUNNING", "CANCELLING", "WAITING_RESOLUTION", "COMPENSATING", "COMPLETED", "COMPENSATED", "MANUAL_INTERVENTION", "MANUALLY_CLOSED":
		return true
	default:
		return false
	}
}

// optionalString 业务作用：读取允许缺失或 null 的文本字段，不对其它标量做字符串转换。
// 参数说明：
// - raw：已完成文档校验的原始字段值；nil 表示字段缺失。
// 返回：合法字符串保留原值；缺失/null 标记未提供，其它类型拒绝。
func optionalString(raw json.RawMessage) (Optional[string], error) {
	if raw == nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return Optional[string]{}, nil
	}
	value, err := protocolString(raw)
	if err != nil {
		return Optional[string]{}, ErrStartReceipt
	}
	return Optional[string]{
		Value:   value,
		Present: true,
	}, nil
}

// optionalMillis 业务作用：按完整 int64 毫秒范围读取可空业务时间，不混淆 epoch 零值与缺失。
// 参数说明：
// - raw：已完成文档校验的时间字段。
// 返回：缺失/null 标记未提供；精确整数保留值，浮点、指数和越界拒绝。
func optionalMillis(raw json.RawMessage) (Optional[int64], error) {
	if raw == nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return Optional[int64]{}, nil
	}
	text := string(bytes.TrimSpace(raw))
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || text == "-0" {
		return Optional[int64]{}, ErrStartReceipt
	}
	return Optional[int64]{
		Value:   value,
		Present: true,
	}, nil
}
