package nasaga_runtime

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
)

// ParticipantPhase 表示协调服务和参与方共同识别的命令阶段。
type ParticipantPhase string

const (
	ParticipantExecute    ParticipantPhase = "execute"
	ParticipantCancel     ParticipantPhase = "cancel"
	ParticipantCompensate ParticipantPhase = "compensate"
	ParticipantResolve    ParticipantPhase = "resolve"
)

// ErrParticipantCommand 表示命令形状、身份或正文合同无效。
var ErrParticipantCommand = errors.New("nasaga: invalid participant command")

var errParticipantCommandEffect = errors.New("nasaga: participant effect or command identity mismatch")

// ParticipantCommandIdentity 交付由协调端字段共同派生并复验的命令身份。
type ParticipantCommandIdentity struct {
	Definition          DefinitionKey
	DefinitionDigest    string
	SagaID              string
	Step                string
	Phase               ParticipantPhase
	Attempt             uint32
	EffectID            string
	CommandID           string
	RecoveryOperationID string
}

// ParticipantCommand 固定通过 wire 合同复验的命令内容，供参与方进一步校验发送方和租约资格。
type ParticipantCommand struct {
	identity ParticipantCommandIdentity
	payload  Payload
}

// DecodeParticipantCommand 业务作用：在参与方 Inbox 和业务处理之前冻结命令身份和唯一正文入口。
// 参数说明：
// - encoded：传输层收到的原始命令 JSON。
// - envelopeLimit：允许的完整命令编码字节数。
// - payloadLimit：允许的业务正文字节数。
// 返回：身份派生与正文编码均成立的命令；格式、身份、重复字段和双重正文来源有冲突时拒绝。
func DecodeParticipantCommand(encoded []byte, envelopeLimit, payloadLimit int) (ParticipantCommand, error) {
	if envelopeLimit <= 0 || !validPayloadLimit(payloadLimit) {
		return ParticipantCommand{}, ErrParticipantCommand
	}
	if len(encoded) > envelopeLimit {
		return ParticipantCommand{}, ErrBodyTooLarge
	}
	if !validJSONDocument(encoded) {
		return ParticipantCommand{}, ErrParticipantCommand
	}
	// 延续 Rust envelope 忽略扩展字段的行为，同时拒绝任何可能覆盖身份或正文的重复键。
	fields, err := protocolObject(encoded, nil)
	if err != nil {
		return ParticipantCommand{}, ErrParticipantCommand
	}
	identity, err := decodeParticipantIdentity(fields)
	if err != nil {
		return ParticipantCommand{}, err
	}
	recovery, err := optionalString(fields["recovery_operation_id"])
	if err != nil || recovery.Present && (!validOpaque(recovery.Value, 190) ||
		identity.Phase != ParticipantCompensate && identity.Phase != ParticipantResolve) {
		// 普通 execute/cancel 不接受解除人工保护的身份。
		return ParticipantCommand{}, ErrParticipantCommand
	}
	identity.RecoveryOperationID = recovery.Value
	inline := bytes.TrimSpace(fields["payload"])
	raw := bytes.TrimSpace(fields["raw_payload"])
	hasInline := len(inline) != 0 && !bytes.Equal(inline, []byte("null"))
	hasRaw := len(raw) != 0 && !bytes.Equal(raw, []byte("null"))
	var payload Payload
	switch {
	case hasInline && hasRaw:
		// 双重正文会让签名、业务效果或重投使用不同的输入，必须在分派前拒绝。
		return ParticipantCommand{}, ErrParticipantCommand
	case hasRaw:
		payload, err = DecodePayload(raw, payloadLimit)
	case hasInline:
		payload, err = NewPayload("application/json", "", inline, payloadLimit)
	}
	if err != nil {
		return ParticipantCommand{}, errors.Join(ErrParticipantCommand, err)
	}
	return ParticipantCommand{
		identity: identity,
		payload:  payload,
	}, nil
}

// decodeParticipantIdentity 业务作用：复验跨尝试稳定的效果身份和随尝试变化的命令身份。
// 参数说明：
// - fields：从唯一字段的命令文档中读取的原始值。
// 返回：与原 UUIDv5 派生一致的公共身份；自报 ID 不一致时不授予去重或执行资格。
func decodeParticipantIdentity(fields map[string]json.RawMessage) (ParticipantCommandIdentity, error) {
	sagaID, sagaErr := protocolString(fields["saga_id"])
	tenant, tenantErr := protocolString(fields["tenant_id"])
	workflow, workflowErr := protocolString(fields["workflow"])
	version, versionErr := protocolUint(fields["definition_version"], 32)
	digest, digestErr := protocolString(fields["definition_digest"])
	step, stepErr := protocolString(fields["step"])
	phaseText, phaseErr := protocolString(fields["phase"])
	attempt, attemptErr := protocolUint(fields["attempt"], 32)
	effect, effectErr := protocolString(fields["effect_id"])
	command, commandErr := protocolString(fields["command_id"])
	if errors.Join(sagaErr, tenantErr, workflowErr, versionErr, digestErr, stepErr, phaseErr, attemptErr, effectErr, commandErr) != nil {
		return ParticipantCommandIdentity{}, ErrParticipantCommand
	}
	definition := DefinitionKey{
		TenantID: tenant,
		Workflow: workflow,
		Version:  uint32(version),
	}
	phase := ParticipantPhase(phaseText)
	if !validDefinitionKey(definition) || !validOpaque(sagaID, 256) || !lowerHex(digest, 64) || !validStructured(step) || attempt == 0 {
		return ParticipantCommandIdentity{}, ErrParticipantCommand
	}
	switch phase {
	case ParticipantExecute, ParticipantCancel, ParticipantCompensate, ParticipantResolve:
	default:
		return ParticipantCommandIdentity{}, ErrParticipantCommand
	}
	var attemptBytes [4]byte
	binary.BigEndian.PutUint32(attemptBytes[:], uint32(attempt))
	expectedEffect := participantPhaseEffect(sagaID, uint32(version), step, phase)
	expectedCommand := deriveParticipantUUID("nasasaga-v1-idns", expectedEffect[:], attemptBytes[:])
	if effect != expectedEffect.String() || command != expectedCommand.String() {
		// 尚未取得本地 Inbox 或效果权威，不能让损坏的自报 ID 占用有效身份。
		return ParticipantCommandIdentity{}, errors.Join(ErrParticipantCommand, errParticipantCommandEffect)
	}
	return ParticipantCommandIdentity{
		Definition:       definition,
		DefinitionDigest: digest,
		SagaID:           sagaID,
		Step:             step,
		Phase:            phase,
		Attempt:          uint32(attempt),
		EffectID:         effect,
		CommandID:        command,
	}, nil
}

// participantPhaseEffect 业务作用：由同一步骤的固定身份派生指定阶段的稳定效果，供执行与取消复验同一门禁。
// 参数说明：
// - sagaID：原流程实例身份。
// - version：实例固定的定义版本。
// - step：原步骤名称。
// - phase：需要查询或裁决的具体阶段。
// 返回：与 Rust 按相同字节派生的效果 UUID，重投次数不影响该值。
func participantPhaseEffect(sagaID string, version uint32, step string, phase ParticipantPhase) uuid.UUID {
	var versionBytes [4]byte
	binary.BigEndian.PutUint32(versionBytes[:], version)
	return deriveParticipantUUID("nasasaga-v1-idns", []byte(sagaID), versionBytes[:], []byte(step), []byte(phase))
}

// deriveParticipantUUID 业务作用：与 Rust 协调服务共同在固定命名空间内派生 Saga 命令和结果身份。
// 参数说明：
// - namespaceText：原协议固定的十六字节 UUID 命名空间。
// - fields：按原协议排列的业务标识及固定宽度计数。
// 返回：可以跨进程和语言复算的 UUIDv5。
func deriveParticipantUUID(namespaceText string, fields ...[]byte) uuid.UUID {
	var namespace uuid.UUID
	copy(namespace[:], namespaceText)
	var encoded bytes.Buffer
	writeSagaIdentityFields(&encoded, fields...)
	return uuid.NewSHA1(namespace, encoded.Bytes())
}

// Identity 业务作用：交付已复验的命令定位和去重身份供参与方核对本地权威。
// 参数说明: 无。
// 返回：已冻结身份的独立值，零值命令返回空身份。
func (c ParticipantCommand) Identity() ParticipantCommandIdentity {
	return c.identity
}

// Payload 业务作用：提供命令携带的唯一业务正文解释和原始字节。
// 参数说明: 无。
// 返回：有正文时返回固定 Payload 和 true；未携带正文时返回零值和 false。
func (c ParticipantCommand) Payload() (Payload, bool) {
	return c.payload, c.payload.maximum > 0
}

// VerifyPayloadContract 业务作用：在 Inbox 和业务解码前对照本地冻结步骤的原始正文合同。
// 参数说明：
// - contentType：本地步骤定义中的精确媒体类型。
// - schemaID：本地步骤定义中的精确 schema 身份。
// 返回：已复验命令未携带正文或正文合同匹配时成功，零值命令与合同冲突均拒绝。
func (c ParticipantCommand) VerifyPayloadContract(contentType, schemaID string) error {
	if c.identity.CommandID == "" || !validPayloadContract(contentType, schemaID) {
		return ErrParticipantCommand
	}
	if p, ok := c.Payload(); ok && (p.contentType != contentType || p.schemaID != schemaID) {
		return ErrParticipantCommand
	}
	return nil
}
