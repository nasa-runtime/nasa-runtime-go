package nasaga_runtime

import (
	"bytes"
	"errors"

	outbox "nasa/naoutbox-core"
)

// ParticipantResultStatus 是协调服务共同使用的已裁决尝试状态。
type ParticipantResultStatus string

const (
	ParticipantSucceeded         ParticipantResultStatus = "SUCCEEDED"
	ParticipantRejected          ParticipantResultStatus = "REJECTED"
	ParticipantUnknown           ParticipantResultStatus = "UNKNOWN"
	ParticipantHalted            ParticipantResultStatus = "HALTED"
	ParticipantCancelConfirmed   ParticipantResultStatus = "CANCEL_CONFIRMED"
	ParticipantAlreadyTerminal   ParticipantResultStatus = "ALREADY_TERMINAL"
	ParticipantResolutionPending ParticipantResultStatus = "RESOLUTION_PENDING"
)

const (
	participantResultType      = "saga.result"
	participantResultAggregate = "saga"
)

// ErrParticipantResult 表示结果身份、阶段合同或稳定业务原因码无效。
var ErrParticipantResult = errors.New("nasaga: invalid participant result")

// ParticipantResultOutcome 提供已裁决阶段结果及可选取消终态和稳定原因码。
type ParticipantResultOutcome struct {
	Status         ParticipantResultStatus
	TerminalStatus ParticipantResultStatus
	ReasonCode     string
}

// ParticipantResult 固定与原命令同身份的结果和用于持久投递的完整原文。
type ParticipantResult struct {
	identity ParticipantCommandIdentity
	outcome  ParticipantResultOutcome
	eventID  string
	body     []byte
}

type participantResultDocument struct {
	EventID           string                   `json:"event_id"`
	SagaID            string                   `json:"saga_id"`
	TenantID          string                   `json:"tenant_id"`
	Workflow          string                   `json:"workflow"`
	DefinitionVersion uint32                   `json:"definition_version"`
	DefinitionDigest  string                   `json:"definition_digest"`
	Step              string                   `json:"step"`
	Phase             ParticipantPhase         `json:"phase"`
	Attempt           uint32                   `json:"attempt"`
	EffectID          string                   `json:"effect_id"`
	CommandID         string                   `json:"command_id"`
	Status            ParticipantResultStatus  `json:"status"`
	TerminalStatus    *ParticipantResultStatus `json:"terminal_status"`
	ReasonCode        *string                  `json:"reason_code"`
}

// NewParticipantResult 业务作用：从已核对的原命令派生结果身份，并冻结协调服务可接受的阶段裁决。
// 参数说明：
// - command：已复验身份与载荷合同的命令。
// - outcome：阶段状态、可选真终态和稳定原因码；空值表示未提供可选项。
// 返回：可编码及追加到同源 Outbox 的结果；命令无效、状态不属于原阶段或附加字段不符时报错。
func NewParticipantResult(command ParticipantCommand, outcome ParticipantResultOutcome) (ParticipantResult, error) {
	identity := command.Identity()
	if identity.CommandID == "" || !validParticipantResultOutcome(identity.Phase, outcome) {
		// 不支持的状态或附加信息不能成为协调端必然拒绝的持久结果。
		return ParticipantResult{}, ErrParticipantResult
	}
	eventID := participantResultEventID(identity.CommandID)
	document := participantResultDocument{
		EventID:           eventID,
		SagaID:            identity.SagaID,
		TenantID:          identity.Definition.TenantID,
		Workflow:          identity.Definition.Workflow,
		DefinitionVersion: identity.Definition.Version,
		DefinitionDigest:  identity.DefinitionDigest,
		Step:              identity.Step,
		Phase:             identity.Phase,
		Attempt:           identity.Attempt,
		EffectID:          identity.EffectID,
		CommandID:         identity.CommandID,
		Status:            outcome.Status,
	}
	if outcome.TerminalStatus != "" {
		document.TerminalStatus = &outcome.TerminalStatus
	}
	if outcome.ReasonCode != "" {
		document.ReasonCode = &outcome.ReasonCode
	}
	body, err := encodeCanonicalSagaJSON(document)
	if err != nil {
		return ParticipantResult{}, ErrParticipantResult
	}
	identity.RecoveryOperationID = ""
	return ParticipantResult{
		identity: identity,
		outcome:  outcome,
		eventID:  eventID,
		body:     body,
	}, nil
}

// DecodeParticipantResult 业务作用：在持久结果重投之前复核原始事件身份和合法阶段结果，保留最终签名字节。
// 参数说明：
// - encoded：实际存储或收到的完整 JSON。
// - maximum：原始文档字节上限。
// 返回：业务身份、事件身份和载荷都通过验证的独立结果；损坏或超限时拒绝。
func DecodeParticipantResult(encoded []byte, maximum int) (ParticipantResult, error) {
	if maximum <= 0 {
		return ParticipantResult{}, ErrParticipantResult
	}
	if len(encoded) > maximum {
		return ParticipantResult{}, ErrBodyTooLarge
	}
	if !validJSONDocument(encoded) {
		return ParticipantResult{}, ErrParticipantResult
	}
	fields, err := protocolObject(encoded, nil)
	if err != nil {
		return ParticipantResult{}, ErrParticipantResult
	}
	identity, err := decodeParticipantIdentity(fields)
	if err != nil {
		return ParticipantResult{}, ErrParticipantResult
	}
	eventID, eventErr := protocolString(fields["event_id"])
	status, statusErr := protocolString(fields["status"])
	terminal, terminalErr := optionalString(fields["terminal_status"])
	reason, reasonErr := optionalString(fields["reason_code"])
	outcome := ParticipantResultOutcome{
		Status:         ParticipantResultStatus(status),
		TerminalStatus: ParticipantResultStatus(terminal.Value),
		ReasonCode:     reason.Value,
	}
	if errors.Join(eventErr, statusErr, terminalErr, reasonErr) != nil || eventID != participantResultEventID(identity.CommandID) ||
		terminal.Present && terminal.Value == "" || reason.Present && reason.Value == "" || !validParticipantResultOutcome(identity.Phase, outcome) {
		// 不能以损坏事件确认原业务结果，也不能给取消屏障补造正向终态。
		return ParticipantResult{}, ErrParticipantResult
	}
	return ParticipantResult{
		identity: identity,
		outcome:  outcome,
		eventID:  eventID,
		body:     bytes.Clone(encoded),
	}, nil
}

// participantResultEventID 业务作用：让同一命令在回滚、重投和进程接续后始终对应原结果事件身份。
// 参数说明：
// - commandID：已经复算的标准命令 UUID 文本。
// 返回：原 Saga 结果命名空间的 UUIDv5。
func participantResultEventID(commandID string) string {
	return deriveParticipantUUID("nasasaga-v1-rsns", []byte(commandID), []byte("result")).String()
}

// validParticipantResultOutcome 业务作用：按协调端封闭的阶段状态表复验业务结果及取消终态。
// 参数说明：
// - phase：已经证明属于原命令的阶段。
// - outcome：实际处理结果和可选稳定附加信息。
// 返回：所有状态组合和原因码有效时为真。
func validParticipantResultOutcome(phase ParticipantPhase, outcome ParticipantResultOutcome) bool {
	if outcome.ReasonCode != "" && (len(outcome.ReasonCode) > 64 || !validStructured(outcome.ReasonCode)) {
		return false
	}
	if outcome.Status == ParticipantAlreadyTerminal {
		return phase == ParticipantCancel && (outcome.TerminalStatus == ParticipantSucceeded ||
			outcome.TerminalStatus == ParticipantRejected || outcome.TerminalStatus == ParticipantHalted)
	}
	if outcome.TerminalStatus != "" {
		return false
	}
	switch phase {
	case ParticipantExecute, ParticipantResolve:
		return outcome.Status == ParticipantSucceeded || outcome.Status == ParticipantRejected ||
			outcome.Status == ParticipantUnknown || outcome.Status == ParticipantHalted
	case ParticipantCompensate:
		return outcome.Status == ParticipantSucceeded || outcome.Status == ParticipantUnknown || outcome.Status == ParticipantHalted
	case ParticipantCancel:
		return outcome.Status == ParticipantCancelConfirmed || outcome.Status == ParticipantResolutionPending
	default:
		return false
	}
}

// Outcome 业务作用：交付已验证的结果状态，供重新发布或业务观察读取。
// 参数说明: 无。
// 返回：副本包含状态、可选真终态和稳定原因码，零值结果返回空状态。
func (r ParticipantResult) Outcome() ParticipantResultOutcome {
	return r.outcome
}

// OutboxEvent 业务作用：把原结果和命令的租户及 Saga 聚合身份封装成可按原文重投的事件。
// 参数说明：
// - traceparent：调用方已经取得的可选 W3C 链路上下文，空值不设置。
// 返回：独立结果事件或合同拒绝。事务追加仍由原参与方负责确认。
func (r ParticipantResult) OutboxEvent(traceparent string) (outbox.OutboxEvent, error) {
	if r.eventID == "" || traceparent != "" && !validTraceparent(traceparent) {
		return outbox.OutboxEvent{}, ErrParticipantResult
	}
	event := outbox.OutboxEvent{
		EventID:       r.eventID,
		AggregateType: participantResultAggregate,
		AggregateID:   r.identity.SagaID,
		EventType:     participantResultType,
		Tenant:        r.identity.Definition.TenantID,
		Payload:       bytes.Clone(r.body),
	}
	if traceparent != "" {
		event.Traceparent = &traceparent
	}
	if err := outbox.ValidateEvent(event, outbox.MaxPayloadBytes); err != nil {
		return outbox.OutboxEvent{}, ErrParticipantResult
	}
	return event, nil
}
