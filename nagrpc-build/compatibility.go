package nagrpc_build

import (
	"errors"
	"maps"
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var ErrIncompatible = errors.New("nagrpc-build: incompatible protobuf or RPC contract")

// CompatibilityRule 是发布调用可用于匹配的固定 protobuf 或 RPC 规则。
type CompatibilityRule string

const (
	MessageRemoved        CompatibilityRule = "GRPC_COMPAT_MESSAGE_REMOVED"
	FieldReused           CompatibilityRule = "GRPC_COMPAT_FIELD_REUSED"
	FieldNotReserved      CompatibilityRule = "GRPC_COMPAT_FIELD_NOT_RESERVED"
	EnumRemoved           CompatibilityRule = "GRPC_COMPAT_ENUM_REMOVED"
	EnumNumberReused      CompatibilityRule = "GRPC_COMPAT_ENUM_NUMBER_REUSED"
	EnumNotReserved       CompatibilityRule = "GRPC_COMPAT_ENUM_NOT_RESERVED"
	ServiceRemoved        CompatibilityRule = "GRPC_COMPAT_SERVICE_REMOVED"
	MethodRemoved         CompatibilityRule = "GRPC_COMPAT_METHOD_REMOVED"
	RPCTypeChanged        CompatibilityRule = "GRPC_COMPAT_RPC_TYPE_CHANGED"
	RPCCardinalityChanged CompatibilityRule = "GRPC_COMPAT_RPC_CARDINALITY_CHANGED"
)

// CompatibilityError 报告首个确定违反的原协议规则，诊断只公开固定分类。
type CompatibilityError struct {
	Rule CompatibilityRule
}

// Error 业务作用：输出可在构建发布中匹配的固定规则。
// 参数说明: 无。
// 返回：分类标识，不包含 proto 文本、本机路径或配置。
func (e *CompatibilityError) Error() string {
	return string(e.Rule)
}

// Unwrap 业务作用：使调用方统一识别所有兼容门禁拒绝。
// 参数说明: 无。
// 返回：兼容违例类别。
func (e *CompatibilityError) Unwrap() error {
	return ErrIncompatible
}

// CheckDescriptorCompatibility 业务作用：以已经批准的完整 protobuf descriptor 检查候选的旧 wire 与 RPC 合同。
// 参数说明：
// - baseline：协议所有者批准的旧完整描述符，调用期间不得并发修改。
// - candidate：待采用的完整候选描述符，调用期间不得并发修改。
// 返回：原消息、枚举、服务与 RPC 形状兼容时成功。非法描述符及明确兼容规则分别报告。
func CheckDescriptorCompatibility(baseline, candidate []byte) error {
	previous, err := ParseDescriptor(baseline)
	if err != nil {
		return err
	}
	next, err := ParseDescriptor(candidate)
	if err != nil {
		return err
	}
	return compareDescriptors(previous, next)
}

type descriptorSymbols struct {
	messages map[protoreflect.FullName]protoreflect.MessageDescriptor
	enums    map[protoreflect.FullName]protoreflect.EnumDescriptor
	services map[protoreflect.FullName]protoreflect.ServiceDescriptor
}

// indexSymbols 业务作用：按全限定 protobuf 名称收集经过链接的跨文件合同。
// 参数说明：
// - files：已审核的完整文件注册表。
// 返回：独立比较索引，保留 nested 消息与枚举身份。
func indexSymbols(files *protoregistry.Files) descriptorSymbols {
	result := descriptorSymbols{
		messages: make(map[protoreflect.FullName]protoreflect.MessageDescriptor),
		enums:    make(map[protoreflect.FullName]protoreflect.EnumDescriptor),
		services: make(map[protoreflect.FullName]protoreflect.ServiceDescriptor),
	}
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		for i := range file.Services().Len() {
			service := file.Services().Get(i)
			result.services[service.FullName()] = service
		}
		for i := range file.Enums().Len() {
			enum := file.Enums().Get(i)
			result.enums[enum.FullName()] = enum
		}
		result.indexMessages(file.Messages())
		return true
	})
	return result
}

// indexMessages 业务作用：沿已验证的 protobuf lexical scope 收集消息及其嵌套枚举。
// 参数说明：
// - messages：当前文件或父消息的已链接直接子消息。
// 返回：当前层和子层都使用生成 API 保留的全限定身份。
func (index descriptorSymbols) indexMessages(messages protoreflect.MessageDescriptors) {
	for i := range messages.Len() {
		message := messages.Get(i)
		index.messages[message.FullName()] = message
		for n := range message.Enums().Len() {
			enum := message.Enums().Get(n)
			index.enums[enum.FullName()] = enum
		}
		index.indexMessages(message.Messages())
	}
}

// compareDescriptors 业务作用：依固定全限定名称顺序检查旧协议，确保审核规则稳定且与文件排序无关。
// 参数说明：
// - baseline：已审核的旧协议。
// - candidate：已审核的候选。
// 返回：全部旧合同兼容时成功，首个破坏性的规则固定返回。
func compareDescriptors(baseline, candidate *Descriptor) error {
	old, next := indexSymbols(baseline.files), indexSymbols(candidate.files)
	for _, name := range slices.Sorted(maps.Keys(old.messages)) {
		message := next.messages[name]
		if message == nil {
			return &CompatibilityError{Rule: MessageRemoved}
		}
		if err := compareMessage(old.messages[name], message); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(old.enums)) {
		enum := next.enums[name]
		if enum == nil {
			return &CompatibilityError{Rule: EnumRemoved}
		}
		if err := compareEnum(old.enums[name], enum); err != nil {
			return err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(old.services)) {
		service := next.services[name]
		if service == nil {
			return &CompatibilityError{Rule: ServiceRemoved}
		}
		if err := compareRPCs(old.services[name], service); err != nil {
			return err
		}
	}
	return nil
}

// compareMessage 业务作用：按原编号复验字段，并在删除时要求保留原编号或名称。
// 参数说明：
// - old：原消息及字段声明。
// - next：同全限定消息的候选。
// 返回：原字段身份保留或已保留删除位置时成功，错误返回固定规则。
func compareMessage(old, next protoreflect.MessageDescriptor) error {
	for i := range old.Fields().Len() {
		field := old.Fields().Get(i)
		current := next.Fields().ByNumber(field.Number())
		if current == nil {
			if !next.ReservedNames().Has(field.Name()) && !next.ReservedRanges().Has(field.Number()) {
				return &CompatibilityError{Rule: FieldNotReserved}
			}
			continue
		}
		if field.Name() != current.Name() || field.Cardinality() != current.Cardinality() ||
			field.Kind() != current.Kind() || field.HasPresence() != current.HasPresence() ||
			field.HasOptionalKeyword() != current.HasOptionalKeyword() || !sameOneof(field.ContainingOneof(), current.ContainingOneof()) ||
			fieldTypeName(field) != fieldTypeName(current) {
			// 同一字段号的业务 API 和 wire 类型均必须保持，否则旧消息可能被静默解释成其它字段。
			return &CompatibilityError{Rule: FieldReused}
		}
	}
	return nil
}

// fieldTypeName 业务作用：使消息及枚举字段沿已链接的全限定身份比较具体目标。
// 参数说明：
// - field：协议字段的已审核描述。
// 返回：引用类型的完整名称，标量字段返回空值。
func fieldTypeName(field protoreflect.FieldDescriptor) protoreflect.FullName {
	if message := field.Message(); message != nil {
		return message.FullName()
	}
	if enum := field.Enum(); enum != nil {
		return enum.FullName()
	}
	return ""
}

// sameOneof 业务作用：确认现有字段仍属于同一声明和 presence 组。
// 参数说明：
// - old：原字段的 oneof，允许缺省。
// - next：候选字段的 oneof，允许缺省。
// 返回：分组缺省一致或名称、索引与合成属性均匹配时为 true。
func sameOneof(old, next protoreflect.OneofDescriptor) bool {
	if old == nil || next == nil {
		return old == next
	}
	return old.FullName() == next.FullName() && old.Index() == next.Index() && old.IsSynthetic() == next.IsSynthetic()
}

// compareEnum 业务作用：保留每个旧枚举数字的规范名称，并核对原别名及保留声明。
// 参数说明：
// - old：原全限定枚举。
// - next：候选同名枚举。
// 返回：原值兼容时成功；数字被重新解释或删除未保留时拒绝。
func compareEnum(old, next protoreflect.EnumDescriptor) error {
	for i := range old.Values().Len() {
		value := old.Values().Get(i)
		number := value.Number()
		current := next.Values().ByNumber(number)
		nameReserved := next.ReservedNames().Has(value.Name())
		if current == nil {
			if !nameReserved && !next.ReservedRanges().Has(number) {
				return &CompatibilityError{Rule: EnumNotReserved}
			}
			continue
		}
		byName := next.Values().ByName(value.Name())
		// 保持同数字的首选名称，避免旧 wire 数据在生成 JSON 中得到另一枚举含义。
		if current.Name() != old.Values().ByNumber(number).Name() ||
			byName != nil && byName.Number() != number || byName == nil && !nameReserved {
			return &CompatibilityError{Rule: EnumNumberReused}
		}
	}
	return nil
}

// compareRPCs 业务作用：保留既有 gRPC 路径对应的消息类型与双向流形状。
// 参数说明：
// - old：原服务的完整业务方法。
// - next：候选同名服务的描述。
// 返回：全部原方法与类型、流方向均兼容时成功。
func compareRPCs(old, next protoreflect.ServiceDescriptor) error {
	for i := range old.Methods().Len() {
		method := old.Methods().Get(i)
		current := next.Methods().ByName(method.Name())
		switch {
		case current == nil:
			return &CompatibilityError{Rule: MethodRemoved}
		case current.Input().FullName() != method.Input().FullName() || current.Output().FullName() != method.Output().FullName():
			return &CompatibilityError{Rule: RPCTypeChanged}
		case current.IsStreamingClient() != method.IsStreamingClient() || current.IsStreamingServer() != method.IsStreamingServer():
			return &CompatibilityError{Rule: RPCCardinalityChanged}
		}
	}
	return nil
}
