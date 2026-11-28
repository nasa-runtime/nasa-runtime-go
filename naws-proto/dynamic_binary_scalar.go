package naws_proto

import (
	"encoding/binary"
	"math"
)

const (
	schemaWireF64 uint64 = 1
	schemaWireF32 uint64 = 5
)

// wireType 业务作用：由编译类型确定字段及元素的线协议语义，消息不能自行选择类型。
// 参数说明: 无。
// 返回：整数和枚举为 0、F64 为 1、引用为 2、F32 为 5。
func (typ SchemaType) wireType() uint64 {
	switch typ.Kind {
	case SchemaF64:
		return schemaWireF64
	case SchemaF32:
		return schemaWireF32
	case SchemaString, SchemaBytes, SchemaMessage, SchemaList:
		return wtLen
	default:
		return wtVarint
	}
}

// readTLVScalar 业务作用：按原生 TLV 标量规则读取并复核枚举、符号宽度和浮点位。
// 参数说明：
// - typ：已编译的标量类型。
// - reader：当前物理字段内容的有界游标。
// 返回：完整原种类；非法数值、截断或不适用类型时拒绝。
func readTLVScalar(typ SchemaType, reader *reader) (SchemaValue, error) {
	switch typ.Kind {
	case SchemaF32:
		bytes, err := reader.take(4)
		if err != nil {
			return nil, err
		}
		return NewFixedF32Bits(binary.LittleEndian.Uint32(bytes)), nil
	case SchemaF64:
		bytes, err := reader.take(8)
		if err != nil {
			return nil, err
		}
		return NewFixedF64Bits(binary.LittleEndian.Uint64(bytes)), nil
	}
	number, err := reader.readVarint()
	if err != nil {
		return nil, err
	}
	switch typ.Kind {
	case SchemaBool:
		if number > 1 {
			return nil, ErrSchemaValue
		}
		return NewFixedBool(number == 1), nil
	case SchemaI8, SchemaI16, SchemaI32, SchemaI64:
		signed := zigzagDec(number)
		if !schemaIntegerFits(typ.Kind, signed) {
			return nil, ErrVarintOverflow
		}
		return NewFixedSigned(signed), nil
	case SchemaChar:
		if number > math.MaxUint16 {
			return nil, ErrVarintOverflow
		}
		return NewFixedChar(uint16(number)), nil
	case SchemaEnum:
		if number >= uint64(len(typ.Variants)) {
			return nil, ErrSchemaValue
		}
		return SchemaOrdinal(number), nil
	default:
		return nil, ErrSchemaValue
	}
}

// writeTLVScalar 业务作用：保留字段的声明类型，使用 Java TLV 的有符号和浮点编码约定。
// 参数说明：
// - typ：已编译的标量类型。
// - value：待编码的确切动态值。
// - writer：与整条消息共用的有界输出。
// 返回：符合类型的完整字节，TLV 的 NaN 按协议归一化。
func writeTLVScalar(typ SchemaType, value SchemaValue, writer *schemaBinaryWriter) error {
	if typ.Kind == SchemaEnum {
		index, ok := value.(SchemaOrdinal)
		if !ok || uint64(index) >= uint64(len(typ.Variants)) {
			return ErrSchemaValue
		}
		return writer.writeVarint(uint64(index))
	}
	fixed, ok := value.(FixedValue)
	if !ok {
		return ErrSchemaValue
	}
	switch typ.Kind {
	case SchemaBool:
		if fixed.kind == FixedValueBool {
			return writer.writeVarint(fixed.bits)
		}
	case SchemaI8, SchemaI16, SchemaI32, SchemaI64:
		if fixed.kind == FixedValueSigned {
			value := int64(fixed.bits)
			if !schemaIntegerFits(typ.Kind, value) {
				return ErrVarintOverflow
			}
			return writer.writeVarint(zigzagEnc(value))
		}
	case SchemaChar:
		if fixed.kind == FixedValueChar {
			return writer.writeVarint(fixed.bits)
		}
	case SchemaF32:
		if fixed.kind == FixedValueF32 {
			bits := uint32(fixed.bits)
			if math.IsNaN(float64(math.Float32frombits(bits))) {
				bits = 0x7fc00000
			}
			var bytes [4]byte
			binary.LittleEndian.PutUint32(bytes[:], bits)
			return writer.writeRaw(bytes[:])
		}
	case SchemaF64:
		if fixed.kind == FixedValueF64 {
			bits := fixed.bits
			if math.IsNaN(math.Float64frombits(bits)) {
				bits = 0x7ff8000000000000
			}
			var bytes [8]byte
			binary.LittleEndian.PutUint64(bytes[:], bits)
			return writer.writeRaw(bytes[:])
		}
	}
	return ErrSchemaValue
}
