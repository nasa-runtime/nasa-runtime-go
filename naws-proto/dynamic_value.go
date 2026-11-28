package naws_proto

import (
	"errors"
	"math"
	"unicode/utf8"
)

// ErrSchemaValue 表示动态值与原计划的封闭类型或字段约束不一致。
var ErrSchemaValue = errors.New("proto: invalid dynamic schema value")

// SchemaValue 是动态布局的封闭值。使用 FixedValue 表示定宽标量，nil 表示协议空值。
type SchemaValue interface {
	schemaValue()
}

// SchemaText 持有协议 UTF-8 字符串，长度受原字段和完整消息约束。
type SchemaText string

// SchemaBytesValue 是不解释内部内容的正文。编码期间调用者须保持切片稳定。
type SchemaBytesValue []byte

// SchemaOrdinal 保存枚举声明顺序中的零基身份。
type SchemaOrdinal uint32

// SchemaListValue 按原顺序保存同类型成员。编码期间调用者须保持内容稳定。
type SchemaListValue []SchemaValue

// SchemaObject 按声明字段名保存动态值。编码期间调用者须保持对象及其成员稳定。
type SchemaObject map[string]SchemaValue

// schemaValue 业务作用：让定宽标量在动态计划中保留同一整数宽度和浮点原始位。
// 参数说明: 无。
// 返回：无返回值。仅用于限定可参与动态计划的值类型。
func (FixedValue) schemaValue() {}

// schemaValue 业务作用：将原生字符串纳入动态字段的 UTF-8 和长度检查。
// 参数说明: 无。
// 返回：无返回值。字符串与字节保持独立类型。
func (SchemaText) schemaValue() {}

// schemaValue 业务作用：为动态计划保留明确的原始字节类型。
// 参数说明: 无。
// 返回：无返回值。线协议解释由实际字段定义决定。
func (SchemaBytesValue) schemaValue() {}

// schemaValue 业务作用：让动态枚举值按固定成员索引裁决。
// 参数说明: 无。
// 返回：无返回值。编码时仍须复核索引。
func (SchemaOrdinal) schemaValue() {}

// schemaValue 业务作用：使同类型成员以有序集合参加共享资源预算。
// 参数说明: 无。
// 返回：无返回值。成员按编译字段验证。
func (SchemaListValue) schemaValue() {}

// schemaValue 业务作用：使已声明字段名映射可以进入动态对象校验。
// 参数说明: 无。
// 返回：无返回值。实际字段查找仍只使用原 schema。
func (SchemaObject) schemaValue() {}

type schemaValueBudget struct {
	values int
	bytes  int
	depth  int
}

// checkValue 业务作用：在构造输出前限制整个调用方动态对象，防止通过深引用或预构造集合绕过消息额度。
// 参数说明：
// - value：调用者持有且在本次调用期间稳定的值。
// - depth：从根对象开始的实际展开深度。
// 返回：值、原字节、名称及深度在范围内时成功；超限或未知值类型不分配输出。
func (b *schemaValueBudget) checkValue(value SchemaValue, depth int) error {
	if depth > b.depth || b.values == 0 {
		// 循环引用会在固定深度停止，无法借调用方内存对象绕过声明目录的大小边界。
		return ErrLengthExceeds
	}
	b.values--
	switch typed := value.(type) {
	case nil, FixedValue, SchemaOrdinal:
		return nil
	case SchemaText:
		if len(typed) > b.bytes {
			return ErrLengthExceeds
		}
		if !utf8.ValidString(string(typed)) {
			return ErrUtf8
		}
		b.bytes -= len(typed)
	case SchemaBytesValue:
		if len(typed) > b.bytes {
			return ErrLengthExceeds
		}
		b.bytes -= len(typed)
	case SchemaListValue:
		if len(typed) > b.values {
			return ErrLengthExceeds
		}
		for _, child := range typed {
			if err := b.checkValue(child, depth+1); err != nil {
				return err
			}
		}
	case SchemaObject:
		if len(typed) > b.values {
			return ErrLengthExceeds
		}
		for key, child := range typed {
			if len(key) > b.bytes {
				return ErrLengthExceeds
			}
			if !utf8.ValidString(key) {
				return ErrUtf8
			}
			b.bytes -= len(key)
			if err := b.checkValue(child, depth+1); err != nil {
				return err
			}
		}
	default:
		return ErrSchemaValue
	}
	return nil
}

// useSchemaValue 业务作用：为展开后的原字段、嵌入对象和列表成员共享同一个处理额度。
// 参数说明：
// - remaining：本次模式操作尚可接纳的动态值数。
// 返回：成功占一个额度或 ErrLengthExceeds。
func useSchemaValue(remaining *int) error {
	if *remaining == 0 {
		return ErrLengthExceeds
	}
	*remaining--
	return nil
}

// defaultValue 业务作用：为缺省字段提供 Java 协议定义的原种类零值。
// 参数说明：
// - nullable：字段是否允许显式空值。
// 返回：非空定宽标量的原零值，其余字段缺省为 nil。
func (typ SchemaType) defaultValue(nullable bool) SchemaValue {
	if nullable {
		return nil
	}
	switch typ.Kind {
	case SchemaBool:
		return NewFixedBool(false)
	case SchemaI8, SchemaI16, SchemaI32, SchemaI64:
		return NewFixedSigned(0)
	case SchemaChar:
		return NewFixedChar(0)
	case SchemaF32:
		return NewFixedF32Bits(0)
	case SchemaF64:
		return NewFixedF64Bits(0)
	default:
		return nil
	}
}

// schemaValueIsNull 业务作用：识别显式值与定宽零句柄共用的协议空值表示。
// 参数说明：
// - value：当前动态值。
// 返回：字段值为协议 null 时为 true；数值零和空数组仍是各自的原种类。
func schemaValueIsNull(value SchemaValue) bool {
	fixed, ok := value.(FixedValue)
	return value == nil || ok && fixed.kind == FixedValueNull
}

// schemaIntegerFits 业务作用：复核完整有符号整数能否由本字段宽度精确承载。
// 参数说明：
// - kind：已经编译的有符号整数类型。
// - value：保留完整 i64 的原值。
// 返回：原值无需截断即可表示时为 true。
func schemaIntegerFits(kind SchemaKind, value int64) bool {
	switch kind {
	case SchemaI8:
		return value >= math.MinInt8 && value <= math.MaxInt8
	case SchemaI16:
		return value >= math.MinInt16 && value <= math.MaxInt16
	case SchemaI32:
		return value >= math.MinInt32 && value <= math.MaxInt32
	default:
		return kind == SchemaI64
	}
}
