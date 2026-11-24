package nafka

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"unicode/utf8"
)

var (
	ErrTransferSchemaUnapproved = errors.New("Kafka transfer message schema ID is not approved")
	ErrTransferSchemaMismatch   = errors.New("Kafka transfer schema evidence differs from the approved contract")
)

// TransferRegistries 绑定经批准的双端 Registry 名称与各自的查读能力。
type TransferRegistries struct {
	SourceName      string
	DestinationName string
	Source          SchemaRegistryReader
	Destination     SchemaRegistryReader
}

type transferSchemaResolver struct {
	source      SchemaRegistryReader
	destination SchemaRegistryReader
	approved    map[int32]TransferSchemaMapping
}

// newTransferSchemaResolver 业务作用：把已批准的 schema 路由绑定到两端独立 Registry，不依赖运行时消息选客户端。
// 参数说明：
// - policy：已通过计划复验的冻结正文策略。
// - registries：来源与目标角色声明及对应读取能力。
// 返回：原文透传无需解析器，映射策略只有双端完全匹配时才返回独立能力。
func newTransferSchemaResolver(policy TransferPayloadPolicy, registries *TransferRegistries) (*transferSchemaResolver, error) {
	if policy.Kind == TransferPayloadOpaque {
		return nil, nil
	}
	if registries == nil || registries.Source == nil || registries.Destination == nil ||
		registries.SourceName != policy.SourceRegistry || registries.DestinationName != policy.DestinationRegistry {
		return nil, ErrTransferContract
	}
	approved := make(map[int32]TransferSchemaMapping, len(policy.Schemas))
	for _, mapping := range policy.Schemas {
		approved[mapping.SourceID] = mapping
	}
	return &transferSchemaResolver{
		source:      registries.Source,
		destination: registries.Destination,
		approved:    approved,
	}, nil
}

// rewrite 业务作用：先以批准映射限权，再用两端定义证据只改写 Confluent schema ID。
// 参数说明：
// - ctx：schema 查询和目标证据的共同期限。
// - wire：原始 Kafka 载荷，nil 表示墓碑。
// - limit：当前目标允许的原始消息最大字节数。
// 返回：保持原有正文的目标字节。未知格式、ID 或定义时拒绝转发，墓碑不访问 Registry。
func (r *transferSchemaResolver) rewrite(ctx context.Context, wire []byte, limit int) ([]byte, error) {
	if r == nil || wire == nil {
		return wire, nil
	}
	envelope, err := parseConfluent(wire, limit-ConfluentHeaderLength)
	if err != nil {
		return nil, ErrTransferSchemaUnapproved
	}
	// 原文自报的 schema ID 不能授权远端查读，批准表命中后才接触独立 Registry。
	mapping, allowed := r.approved[envelope.SchemaID]
	if !allowed {
		return nil, ErrTransferSchemaUnapproved
	}
	source, err := r.source.SchemaByID(ctx, mapping.SourceID)
	if err != nil {
		return nil, classifyTransferSchemaError(err)
	}
	target, err := r.destination.SchemaByID(ctx, mapping.DestinationID)
	if err != nil {
		return nil, classifyTransferSchemaError(err)
	}
	if err := ctx.Err(); err != nil {
		return nil, classifyTransferSchemaError(err)
	}
	var kind RegistrySchemaType
	switch mapping.Kind {
	case TransferSchemaAvro:
		kind = RegistrySchemaAvro
	case TransferSchemaProtobuf:
		kind = RegistrySchemaProtobuf
	case TransferSchemaJSON:
		kind = RegistrySchemaJSON
	}
	if !sameTransferDefinition(source, mapping.SourceID, kind, mapping.SchemaFingerprint) ||
		!sameTransferDefinition(target, mapping.DestinationID, kind, mapping.SchemaFingerprint) {
		return nil, ErrTransferSchemaMismatch
	}
	result := slices.Clone(wire)
	// 只替换四字节 ID，Protobuf message indexes、业务负载和线路魔数原样保留。
	binary.BigEndian.PutUint32(result[1:ConfluentHeaderLength], uint32(mapping.DestinationID))
	return result, nil
}

// sameTransferDefinition 业务作用：核对实际 Registry 的正 ID、类型和完整定义的共同 SHA-256。
// 参数说明：
// - candidate：目前由对应角色读取的 Registry 定义。
// - id：该角色可用于当前记录的唯一批准 ID。
// - kind：双方必须一致的编码类别。
// - fingerprint：已冻结的 UTF-8 schema 原文摘要。
// 返回：实际证据全部匹配时为 true，不执行 schema 转换或注册。
func sameTransferDefinition(candidate RegisteredSchema, id int32, kind RegistrySchemaType, fingerprint string) bool {
	if candidate.ID != id || candidate.Type != kind || candidate.Schema == "" || !utf8.ValidString(candidate.Schema) {
		return false
	}
	digest := sha256.Sum256([]byte(candidate.Schema))
	return hex.EncodeToString(digest[:]) == fingerprint
}

// classifyTransferSchemaError 业务作用：隔离 Registry 错误细节并保留 stop、容量、传输与正文合同区别。
// 参数说明：
// - err：读取已批准 ID 的实际失败。
// 返回：可由转发控制面解释的稳定类别，不保留 Registry 返回的私有正文。
func classifyTransferSchemaError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return ErrTransferTimeout
	case errors.Is(err, ErrSchemaRegistryClosed):
		return ErrClosed
	case errors.Is(err, ErrSchemaRegistryCapacity):
		return ErrCapacity
	case errors.Is(err, ErrSchemaRegistryTransport), errors.Is(err, ErrSchemaRegistryStatus):
		return ErrTransferObservation
	default:
		return ErrTransferSchemaMismatch
	}
}
