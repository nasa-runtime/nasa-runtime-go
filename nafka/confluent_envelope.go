package nafka

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	// ConfluentMagicByte 是共同消息格式固定的首字节。
	ConfluentMagicByte = 0
	// ConfluentHeaderLength 包含格式首字节和四字节 schema ID。
	ConfluentHeaderLength = 5
)

var (
	ErrConfluentEnvelope        = errors.New("Kafka Confluent envelope is invalid")
	ErrConfluentMagic           = errors.New("Kafka Confluent magic byte is unsupported")
	ErrConfluentPayloadTooLarge = errors.New("Kafka Confluent payload exceeds the configured limit")
	ErrSchemaID                 = errors.New("Kafka Schema Registry ID must be positive")
	ErrSchemaNotApproved        = errors.New("Kafka Schema Registry ID is not approved")
)

// ConfluentEnvelope 表示经批准的 schema ID 和不含共同线路头的原始 codec 字节。
type ConfluentEnvelope struct {
	SchemaID int32
	Payload  []byte
}

// EncodeConfluent 业务作用：给业务已编码正文添加稳定的 Registry schema ID。
// 参数说明：
// - schemaID：由对应 Registry 分配的正有符号 32 位 ID。
// - payload：业务 codec 字节。非 nil 空切片表示零长度正文，Kafka 墓碑直接发布 nil。
// - maxPayloadBytes：只限制业务正文的最大字节数。
// 返回：独立的五字节线路头及完整正文。非法 ID、nil 或超限正文返回错误。
func EncodeConfluent(schemaID int32, payload []byte, maxPayloadBytes int) ([]byte, error) {
	if schemaID <= 0 {
		return nil, ErrSchemaID
	}
	if payload == nil {
		return nil, ErrConfluentEnvelope
	}
	if len(payload) > maxPayloadBytes || len(payload) > math.MaxInt-ConfluentHeaderLength {
		return nil, ErrConfluentPayloadTooLarge
	}
	wire := make([]byte, ConfluentHeaderLength+len(payload))
	wire[0] = ConfluentMagicByte
	binary.BigEndian.PutUint32(wire[1:ConfluentHeaderLength], uint32(schemaID))
	copy(wire[ConfluentHeaderLength:], payload)
	return wire, nil
}

// DecodeConfluent 业务作用：在解释外部消息或访问 Registry 前验证格式、额度与可信 ID 白名单。
// 参数说明：
// - wire：已有的原始已提交 Kafka 正文，保留调用期间稳定。
// - maxPayloadBytes：业务正文的最大允许字节数。
// - approved：调用方按来源 Registry 配置的受信 ID 集合，空集合拒绝所有 ID。
// 返回：仅对已批准 ID 返回正文。正文借用原字节，使用者在读取期间保留原消息且不修改它。
func DecodeConfluent(wire []byte, maxPayloadBytes int, approved map[int32]struct{}) (ConfluentEnvelope, error) {
	envelope, err := parseConfluent(wire, maxPayloadBytes)
	if err != nil {
		return ConfluentEnvelope{}, err
	}
	// 消息声明的 ID 不能授权解码，也不能据此请求受信集合之外的 schema。
	if _, allowed := approved[envelope.SchemaID]; !allowed {
		return ConfluentEnvelope{}, ErrSchemaNotApproved
	}
	return envelope, nil
}

// parseConfluent 业务作用：在任何数据面策略执行前识别共同消息头并限定原始正文范围。
// 参数说明：
// - wire：待验证的完整 Kafka 正文。
// - maxPayloadBytes：去掉线路头后的业务字节上限。
// 返回：还需业务批准的有效 schema ID 和借用正文。畸形、非正 ID 或超限时拒绝。
func parseConfluent(wire []byte, maxPayloadBytes int) (ConfluentEnvelope, error) {
	if len(wire) < ConfluentHeaderLength {
		return ConfluentEnvelope{}, ErrConfluentEnvelope
	}
	if wire[0] != ConfluentMagicByte {
		return ConfluentEnvelope{}, ErrConfluentMagic
	}
	id := int32(binary.BigEndian.Uint32(wire[1:ConfluentHeaderLength]))
	if id <= 0 {
		return ConfluentEnvelope{}, ErrSchemaID
	}
	if len(wire)-ConfluentHeaderLength > maxPayloadBytes {
		return ConfluentEnvelope{}, ErrConfluentPayloadTooLarge
	}
	return ConfluentEnvelope{
		SchemaID: id,
		Payload:  wire[ConfluentHeaderLength:len(wire):len(wire)],
	}, nil
}
