package naws_proto

import (
	"encoding/binary"
	"errors"
	"log/slog"
	"math"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

var ErrFixedSchema = errors.New("proto: invalid fixed schema plan")
var ErrFixedValue = errors.New("proto: invalid fixed value")
var ErrFixedLength = errors.New("proto: fixed message length mismatch")

type FixedKind string

const (
	FixedBool FixedKind = "bool"
	FixedI8   FixedKind = "i8"
	FixedI16  FixedKind = "i16"
	FixedI32  FixedKind = "i32"
	FixedI64  FixedKind = "i64"
	FixedChar FixedKind = "char"
	FixedF32  FixedKind = "f32"
	FixedF64  FixedKind = "f64"
)

type FixedType struct {
	Kind FixedKind `json:"kind"`
}

type FixedFieldDescriptor struct {
	Tag         uint32    `json:"tag"`
	Name        string    `json:"name"`
	Type        FixedType `json:"type"`
	Nullable    bool      `json:"nullable"`
	MaxBytes    int       `json:"maxBytes"`
	MaxElements int       `json:"maxElements"`
}

type FixedSchemaDescriptor struct {
	SchemaID string                 `json:"schemaId"`
	Fields   []FixedFieldDescriptor `json:"fields"`
}

type FixedLimits struct {
	MaxFields       int
	MaxMessageBytes int
	MaxValues       int
}

// FixedPlan 固定唯一FAST_FIXED布局，只接受非空primitive字段，不执行反射、表达式或远程schema查找。
type FixedPlan struct {
	state *fixedPlanState
}

type fixedPlanState struct {
	schema  FixedSchemaDescriptor
	limits  FixedLimits
	indices map[string]int
	size    int
}

// DefaultFixedLimits 业务作用：为独立定宽对象提供有限的声明和运行预算，不从消息正文提高额度。
// 参数说明: 无。
// 返回：展开字段4096、消息1MiB与动态值65536；单个固定对象仍最多256字段。
func DefaultFixedLimits() FixedLimits {
	return FixedLimits{
		MaxFields:       4096,
		MaxMessageBytes: 1 << 20,
		MaxValues:       65536,
	}
}

// DefaultFixedField 业务作用：为明确tag、名字及primitive类型构造标准字段声明，保持跨语言描述的完整预算元数据。
// 参数说明：
// - tag：对象内唯一正编号，后续编译按该编号排序。
// - name：精确字段身份，不自动trim或改变大小写。
// - kind：明确的定宽primitive类型，编译时再检查其合法性。
// 返回：非空字段及64KiB/1024的标准字段预算；不代表整个schema已经有效。
func DefaultFixedField(tag uint32, name string, kind FixedKind) FixedFieldDescriptor {
	return FixedFieldDescriptor{
		Tag:         tag,
		Name:        name,
		Type:        FixedType{Kind: kind},
		MaxBytes:    65536,
		MaxElements: 1024,
	}
}

// NewFixedPlan 业务作用：整批冻结并验证非空primitive声明，完整布局可用后才交付定宽编解码能力。
// 参数说明：
// - schema：唯一对象描述，身份和字段名字最多128个UTF8字节且无控制字符，最多256字段。
// - limits：完整正预算，字段最多65536、消息最多64MiB、动态值最多1000000。
// 返回：按tag升序的独立计划；重复/非法字段、可空或变量类型、预算或完整长度不成立均无部分计划，无IO或后台任务。
func NewFixedPlan(schema FixedSchemaDescriptor, limits FixedLimits) (*FixedPlan, error) {
	if limits.MaxFields <= 0 || limits.MaxFields > 65536 || limits.MaxMessageBytes <= 0 || limits.MaxMessageBytes > 64<<20 || limits.MaxValues <= 0 || limits.MaxValues > 1000000 || !schemaNameValid(schema.SchemaID) || len(schema.Fields) > 256 || len(schema.Fields) > limits.MaxFields {
		return nil, ErrFixedSchema
	}
	fields := make([]FixedFieldDescriptor, len(schema.Fields))
	indices := make(map[string]int, len(fields))
	tags := make(map[uint32]struct{}, len(fields))
	size := 0
	for index, field := range schema.Fields {
		width := field.Type.Kind.width()
		if width == 0 || field.Nullable || field.Tag == 0 || field.Tag > math.MaxInt32 || !schemaNameValid(field.Name) || field.MaxBytes <= 0 || field.MaxBytes > limits.MaxMessageBytes || field.MaxElements <= 0 || field.MaxElements > limits.MaxValues {
			return nil, ErrFixedSchema
		}
		_, nameExists := indices[field.Name]
		_, tagExists := tags[field.Tag]
		if nameExists || tagExists {
			return nil, ErrFixedSchema
		}
		// 每次累加前复验布局总长度，不能因各字段分别合法而交付永远超出消息额度的计划。
		if width > limits.MaxMessageBytes-size {
			return nil, ErrLengthExceeds
		}
		size += width
		indices[field.Name] = index
		tags[field.Tag] = struct{}{}
		field.Name = strings.Clone(field.Name)
		fields[index] = field
	}
	sort.Slice(fields, func(left, right int) bool {
		return fields[left].Tag < fields[right].Tag
	})
	for index, field := range fields {
		indices[field.Name] = index
	}
	return &FixedPlan{state: &fixedPlanState{
		schema: FixedSchemaDescriptor{
			SchemaID: strings.Clone(schema.SchemaID),
			Fields:   fields,
		},
		limits:  limits,
		indices: indices,
		size:    size,
	}}, nil
}

// schemaNameValid 业务作用：限制声明身份的完整字节及字符范围，保留跨语言协议原文而不引入隐式别名。
// 参数说明：
// - value：原schema或字段名字。
// 返回：非空、最多128字节、合法UTF8且无Unicode控制字符时true；空白本身不被自动改写。
func schemaNameValid(value string) bool {
	return value != "" && len(value) <= 128 && utf8.ValidString(value) && !strings.ContainsFunc(value, unicode.IsControl)
}

// width 业务作用：给出FAST_FIXED允许的唯一primitive宽度，拒绝引用、枚举或未知类型进入定宽布局。
// 参数说明: 无。
// 返回：1、2、4或8字节；不受支持的类型为0，不隐式采用其它编码。
func (k FixedKind) width() int {
	switch k {
	case FixedBool, FixedI8:
		return 1
	case FixedI16, FixedChar:
		return 2
	case FixedI32, FixedF32:
		return 4
	case FixedI64, FixedF64:
		return 8
	default:
		return 0
	}
}

// Descriptor 业务作用：显式交付原编译描述的独立副本，用于协议协商而不授予原计划修改权限。
// 参数说明: 无。
// 返回：tag升序字段及原预算元数据；零值计划拒绝，修改返回切片不会改变原布局。
func (p *FixedPlan) Descriptor() (FixedSchemaDescriptor, error) {
	if p == nil || p.state == nil {
		return FixedSchemaDescriptor{}, ErrFixedSchema
	}
	schema := p.state.schema
	schema.Fields = append([]FixedFieldDescriptor{}, schema.Fields...)
	return schema, nil
}

// Size 业务作用：交付原固定布局必须使用的准确消息长度，供宿主在协议帧分配前限定容量。
// 参数说明: 无。
// 返回：完整固定字节数，空对象为0；零值计划拒绝，不表示消息已经通过验证。
func (p *FixedPlan) Size() (int, error) {
	if p == nil || p.state == nil {
		return 0, ErrFixedSchema
	}
	return p.state.size, nil
}

// Encode 业务作用：按原排序布局编码完整primitive对象，完整验证先于输出，避免截断窄化或部分帧交付。
// 参数说明：
// - object：最多原字段数的精确名字与类型化值，缺失primitive按零或false；nil与空对象等价，调用期间不得并发改写。
// 返回：独立小端定宽字节，无bitmap/tag/长度前缀；未知字段、null、类型、整数范围或预算失败返回nil，不执行用户方法。
func (p *FixedPlan) Encode(object map[string]FixedValue) ([]byte, error) {
	if p == nil || p.state == nil {
		return nil, ErrFixedSchema
	}
	state := p.state
	if len(object) > len(state.schema.Fields) || len(state.schema.Fields) >= state.limits.MaxValues {
		return nil, ErrLengthExceeds
	}
	nameBytes := 0
	for name := range object {
		// 任意外部名字先受长度与总预算约束，再进入受限哈希查找，不能用无界未知键扩大工作。
		if len(name) > 128 || len(name) > state.limits.MaxMessageBytes-nameBytes {
			return nil, ErrLengthExceeds
		}
		nameBytes += len(name)
		if _, exists := state.indices[name]; !exists {
			return nil, ErrFixedValue
		}
	}
	values := make([]FixedValue, len(state.schema.Fields))
	for index, field := range state.schema.Fields {
		value, exists := object[field.Name]
		if !exists {
			value = fixedDefault(field.Type.Kind)
		}
		if !fixedMatches(field.Type.Kind, value) {
			return nil, ErrFixedValue
		}
		values[index] = value
	}
	// 所有字段与预算已经成立才分配最终输出，任何后续调用都不会看到半完成的业务帧。
	body := make([]byte, state.size)
	offset := 0
	for index, field := range state.schema.Fields {
		width := field.Type.Kind.width()
		fixedWrite(body[offset:offset+width], values[index].bits)
		offset += width
	}
	return body, nil
}

// Decode 业务作用：只按原计划的准确长度和类型解读完整定宽帧，布尔非法或预算不足不发布部分对象。
// 参数说明：
// - body：原FAST_FIXED业务区，调用期间不得并发修改；返回后可复用原输入。
// 返回：独立类型化对象，浮点保留全部原始位、char保留UTF16码元；错误返回nil，不借用输入切片。
func (p *FixedPlan) Decode(body []byte) (map[string]FixedValue, error) {
	if p == nil || p.state == nil {
		return nil, ErrFixedSchema
	}
	state := p.state
	if len(body) > state.limits.MaxMessageBytes || len(state.schema.Fields) >= state.limits.MaxValues {
		return nil, ErrLengthExceeds
	}
	if len(body) != state.size {
		return nil, ErrFixedLength
	}
	values := make([]FixedValue, len(state.schema.Fields))
	offset := 0
	for index, field := range state.schema.Fields {
		width := field.Type.Kind.width()
		value, err := fixedRead(field.Type.Kind, body[offset:offset+width])
		if err != nil {
			return nil, err
		}
		values[index] = value
		offset += width
	}
	result := make(map[string]FixedValue, len(values))
	for index, field := range state.schema.Fields {
		result[field.Name] = values[index]
	}
	return result, nil
}

// fixedWrite 业务作用：按已验证布局写出低位小端字节，保持有符号整数和浮点原始位，不做zigzag或NaN归一化。
// 参数说明：
// - target：编译阶段已确定为1、2、4或8字节的原输出区间。
// - bits：已经通过目标字段类型及范围验证的原始位。
// 返回：只写当前字段区间，不访问外部缓冲或调用宿主代码。
func fixedWrite(target []byte, bits uint64) {
	switch len(target) {
	case 1:
		target[0] = byte(bits)
	case 2:
		binary.LittleEndian.PutUint16(target, uint16(bits))
	case 4:
		binary.LittleEndian.PutUint32(target, uint32(bits))
	case 8:
		binary.LittleEndian.PutUint64(target, bits)
	}
}

// fixedRead 业务作用：按原primitive解释固定字节，显式符号扩展整数并拒绝非0/1布尔编码。
// 参数说明：
// - kind：原计划已验证的字段种类。
// - body：按原宽度切分的完整字段，不与返回值共享可变内存。
// 返回：同种类的独立值；非法布尔固定拒绝，不截断输入或隐式转换类型。
func fixedRead(kind FixedKind, body []byte) (FixedValue, error) {
	switch kind {
	case FixedBool:
		if body[0] > 1 {
			return FixedValue{}, ErrFixedValue
		}
		return NewFixedBool(body[0] == 1), nil
	case FixedI8:
		return NewFixedSigned(int64(int8(body[0]))), nil
	case FixedI16:
		return NewFixedSigned(int64(int16(binary.LittleEndian.Uint16(body)))), nil
	case FixedI32:
		return NewFixedSigned(int64(int32(binary.LittleEndian.Uint32(body)))), nil
	case FixedI64:
		return NewFixedSigned(int64(binary.LittleEndian.Uint64(body))), nil
	case FixedChar:
		return NewFixedChar(binary.LittleEndian.Uint16(body)), nil
	case FixedF32:
		return NewFixedF32Bits(binary.LittleEndian.Uint32(body)), nil
	case FixedF64:
		return NewFixedF64Bits(binary.LittleEndian.Uint64(body)), nil
	default:
		return FixedValue{}, ErrFixedSchema
	}
}

// String 业务作用：默认格式化不展开schema名字、字段身份或业务值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p FixedPlan) String() string {
	return "naws_proto.FixedPlan"
}

// GoString 业务作用：详细格式化同样保持原协议描述私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p FixedPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构化日志不隐式遍历schema或业务对象。
// 参数说明: 无。
// 返回：固定摘要，不执行编解码。
func (p FixedPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
