package naws_proto

import (
	"errors"
	"math"
	"slices"
	"sort"
)

// ErrSchemaPlan 表示描述、模式或编译约束不能形成受支持的动态布局。
var ErrSchemaPlan = errors.New("proto: invalid dynamic schema plan")

// SchemaKind 是动态目录的封闭类型身份，与线协议中的字段类型分别解释。
type SchemaKind string

const (
	SchemaBool    SchemaKind = SchemaKind(FixedBool)
	SchemaI8      SchemaKind = SchemaKind(FixedI8)
	SchemaI16     SchemaKind = SchemaKind(FixedI16)
	SchemaI32     SchemaKind = SchemaKind(FixedI32)
	SchemaI64     SchemaKind = SchemaKind(FixedI64)
	SchemaChar    SchemaKind = SchemaKind(FixedChar)
	SchemaF32     SchemaKind = SchemaKind(FixedF32)
	SchemaF64     SchemaKind = SchemaKind(FixedF64)
	SchemaString  SchemaKind = "string"
	SchemaBytes   SchemaKind = "bytes"
	SchemaEnum    SchemaKind = "enum"
	SchemaMessage SchemaKind = "message"
	SchemaList    SchemaKind = "list"
)

// SchemaType 指定字段类型，枚举、对象引用和集合分别携带自己的定义。
type SchemaType struct {
	Kind             SchemaKind  `json:"kind"`
	Variants         []string    `json:"variants,omitempty"`
	SchemaRef        string      `json:"schemaRef,omitempty"`
	Element          *SchemaType `json:"element,omitempty"`
	NullableElements bool        `json:"nullableElements,omitempty"`
}

// FieldDescriptor 声明唯一字段身份、类型、可空性及编码资源额度。
type FieldDescriptor struct {
	Tag         uint32     `json:"tag"`
	Name        string     `json:"name"`
	Type        SchemaType `json:"type"`
	Nullable    bool       `json:"nullable"`
	MaxBytes    int        `json:"maxBytes"`
	MaxElements int        `json:"maxElements"`
}

// SchemaDescriptor 声明一个对象及其完整字段集，SchemaID 与目录键一致。
type SchemaDescriptor struct {
	SchemaID string            `json:"schemaId"`
	Fields   []FieldDescriptor `json:"fields"`
}

// SchemaLimits 同时限制定义展开和动态值的实际数量、深度与编码字节。
type SchemaLimits struct {
	MaxDepth        int
	MaxFields       int
	MaxMessageBytes int
	MaxValues       int
}

// SchemaPlan 冻结原模式、完整字段布局、可达引用和边界，允许并发共享。
type SchemaPlan struct {
	state *compiledSchema
}

type compiledSchema struct {
	id        string
	mode      Mode
	fields    []compiledSchemaField
	fixedSize int
	limits    SchemaLimits
}

type compiledSchemaField struct {
	description FieldDescriptor
	nested      *compiledSchema
}

type schemaCompiler struct {
	catalog   map[string]SchemaDescriptor
	mode      Mode
	limits    SchemaLimits
	path      []string
	remaining int
}

// DefaultSchemaLimits 业务作用：为动态计划和消息设定有限的缺省资源合同。
// 参数说明: 无。
// 返回：深度 8、累计展开字段 4096、完整消息 1 MiB 和动态值 65536。
func DefaultSchemaLimits() SchemaLimits {
	limits := DefaultFixedLimits()
	return SchemaLimits{
		MaxDepth:        8,
		MaxFields:       limits.MaxFields,
		MaxMessageBytes: limits.MaxMessageBytes,
		MaxValues:       limits.MaxValues,
	}
}

// DefaultSchemaField 业务作用：生成使用标准额度的字段定义，供宿主显式组装目录。
// 参数说明：
// - tag：对象内唯一正编号。
// - name：保留原字节的精确字段名。
// - typ：字段的静态类型定义。
// 返回：非空字段及 64 KiB、1024 元素的标准限额；编译时再校验完整声明。
func DefaultSchemaField(tag uint32, name string, typ SchemaType) FieldDescriptor {
	return FieldDescriptor{
		Tag:         tag,
		Name:        name,
		Type:        typ,
		MaxBytes:    64 << 10,
		MaxElements: 1024,
	}
}

// CompileSchemaPlan 业务作用：从调用期间稳定的封闭目录创建仅属于一种模式的完整计划。
// 参数说明：
// - schemaID：根对象在目录中的确切身份。
// - catalog：最多 1024 个对象定义；嵌套只能使用这里的具名引用。
// - mode：外层及所有可达对象共用的线协议模式。
// - limits：正深度、展开字段数、消息字节和动态值上限。
// 返回：独立且不可变的计划；非法定义或无法完成布局时返回错误，累计字段超限为 ErrLengthExceeds。
func CompileSchemaPlan(schemaID string, catalog map[string]SchemaDescriptor, mode Mode, limits SchemaLimits) (*SchemaPlan, error) {
	if mode > FastFixed || len(catalog) > 1024 || limits.MaxDepth < 1 || limits.MaxDepth > 32 ||
		limits.MaxFields < 1 || limits.MaxFields > 65536 || limits.MaxMessageBytes < 1 ||
		limits.MaxMessageBytes > 64<<20 || limits.MaxValues < 1 || limits.MaxValues > 1000000 {
		return nil, ErrSchemaPlan
	}
	compiler := schemaCompiler{
		catalog:   catalog,
		mode:      mode,
		limits:    limits,
		remaining: limits.MaxFields,
	}
	compiled, err := compiler.compile(schemaID)
	if err != nil {
		return nil, err
	}
	return &SchemaPlan{state: compiled}, nil
}

// compile 业务作用：以当前引用路径和共享展开额度递归建立完整布局。
// 参数说明：
// - id：当前对象名称，必须与原目录键及定义的 SchemaID 一致。
// 返回：当前固定模式的独立对象计划；循环、身份冲突、字段重复或边界超限时整组失败。
func (c *schemaCompiler) compile(id string) (*compiledSchema, error) {
	if len(c.path) >= c.limits.MaxDepth || slices.Contains(c.path, id) || !schemaNameValid(id) {
		// 拒绝当前链上的循环与过深引用，已从其它分支编译的对象仍须独立计入展开额度。
		return nil, ErrSchemaPlan
	}
	descriptor, found := c.catalog[id]
	count := len(descriptor.Fields)
	if !found || descriptor.SchemaID != id || count > 256 || c.mode == BitpackTlv && count > 64 {
		return nil, ErrSchemaPlan
	}
	if count > c.remaining {
		return nil, ErrLengthExceeds
	}
	c.remaining -= count
	c.path = append(c.path, id)
	defer func() {
		c.path = c.path[:len(c.path)-1]
	}()
	ordered := slices.Clone(descriptor.Fields)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].Tag < ordered[j].Tag
	})
	plan := &compiledSchema{
		id:     id,
		mode:   c.mode,
		fields: make([]compiledSchemaField, 0, count),
		limits: c.limits,
	}
	names := make(map[string]struct{}, count)
	var lastTag uint32
	for _, definition := range ordered {
		if definition.Tag <= lastTag || definition.Tag > math.MaxInt32 || !schemaNameValid(definition.Name) ||
			definition.MaxBytes < 1 || definition.MaxBytes > c.limits.MaxMessageBytes ||
			definition.MaxElements < 1 || definition.MaxElements > c.limits.MaxValues {
			return nil, ErrSchemaPlan
		}
		if _, exists := names[definition.Name]; exists {
			return nil, ErrSchemaPlan
		}
		names[definition.Name] = struct{}{}
		lastTag = definition.Tag
		field, err := c.compileField(definition)
		if err != nil {
			return nil, err
		}
		plan.fields = append(plan.fields, field)
		width := FixedKind(definition.Type.Kind).width()
		if plan.fixedSize >= 0 && width > 0 && !definition.Nullable {
			plan.fixedSize += width
		} else {
			plan.fixedSize = -1
		}
	}
	if c.mode == FastFixed && plan.fixedSize < 0 {
		// 任何可空或引用类型都使定宽模式无法判定偏移，不能用另一种模式隐式编码。
		return nil, ErrSchemaPlan
	}
	return plan, nil
}

// compileField 业务作用：冻结字段类型，并沿同一模式接管其可达对象的定义。
// 参数说明：
// - definition：完成 tag、名称及额度校验的字段。
// 返回：独立的字段计划；直接对象和对象列表引用必须解析成功。
func (c *schemaCompiler) compileField(definition FieldDescriptor) (compiledSchemaField, error) {
	typ, err := freezeSchemaType(definition.Type)
	if err != nil {
		return compiledSchemaField{}, err
	}
	definition.Type = typ
	field := compiledSchemaField{description: definition}
	if typ.Kind == SchemaList {
		typ = *typ.Element
	}
	if typ.Kind == SchemaMessage {
		field.nested, err = c.compile(typ.SchemaRef)
		if err != nil {
			return compiledSchemaField{}, err
		}
	}
	return field, nil
}

// freezeSchemaType 业务作用：验证封闭类型的有效属性，并在有界范围内复制可变枚举与集合描述。
// 参数说明：
// - typ：本字段或集合元素定义。
// 返回：固定独立的定义；未知或多层集合、非法枚举、无效引用名不交付部分类型。
func freezeSchemaType(typ SchemaType) (SchemaType, error) {
	if typ.Kind != SchemaEnum && typ.Variants != nil || typ.Kind != SchemaMessage && typ.SchemaRef != "" ||
		typ.Kind != SchemaList && (typ.Element != nil || typ.NullableElements) {
		return SchemaType{}, ErrSchemaPlan
	}
	switch typ.Kind {
	case SchemaEnum:
		if len(typ.Variants) < 1 || len(typ.Variants) > 1024 {
			return SchemaType{}, ErrSchemaPlan
		}
		seen := make(map[string]struct{}, len(typ.Variants))
		for _, variant := range typ.Variants {
			if _, duplicate := seen[variant]; duplicate || !schemaNameValid(variant) {
				return SchemaType{}, ErrSchemaPlan
			}
			seen[variant] = struct{}{}
		}
		typ.Variants = slices.Clone(typ.Variants)
	case SchemaMessage:
		if !schemaNameValid(typ.SchemaRef) {
			return SchemaType{}, ErrSchemaPlan
		}
	case SchemaList:
		if typ.Element == nil || typ.Element.Kind == SchemaList {
			return SchemaType{}, ErrSchemaPlan
		}
		element, err := freezeSchemaType(*typ.Element)
		if err != nil {
			return SchemaType{}, err
		}
		typ.Element = &element
	case SchemaString, SchemaBytes:
	default:
		if FixedKind(typ.Kind).width() == 0 {
			return SchemaType{}, ErrSchemaPlan
		}
	}
	return typ, nil
}

// Descriptor 业务作用：公开可用于协商的根对象规范定义，保留会话计划的唯一布局。
// 参数说明: 无。
// 返回：按 tag 升序排列的独立副本；修改返回的字段、枚举或元素定义不会改变原计划。
func (p *SchemaPlan) Descriptor() (SchemaDescriptor, error) {
	if p == nil || p.state == nil {
		return SchemaDescriptor{}, ErrSchemaPlan
	}
	fields := make([]FieldDescriptor, len(p.state.fields))
	for i, field := range p.state.fields {
		fields[i] = field.description
		fields[i].Type = copySchemaType(field.description.Type)
	}
	return SchemaDescriptor{
		SchemaID: p.state.id,
		Fields:   fields,
	}, nil
}

// Mode 业务作用：读取编译时为整组对象确立的模式，供宿主发布协议能力。
// 参数说明: 无。
// 返回：确切模式；未编译的计划拒绝。
func (p *SchemaPlan) Mode() (Mode, error) {
	if p == nil || p.state == nil {
		return 0, ErrSchemaPlan
	}
	return p.state.mode, nil
}

// FixedSize 业务作用：向 FAST_FIXED 发送者提供唯一固定布局的正文大小。
// 参数说明: 无。
// 返回：当前模式为 FAST_FIXED 时给出字节数和 true，包括合法空对象；其它计划返回 false。
func (p *SchemaPlan) FixedSize() (int, bool) {
	if p == nil || p.state == nil || p.state.mode != FastFixed {
		return 0, false
	}
	return p.state.fixedSize, true
}

// copySchemaType 业务作用：复制已校验的类型描述供外部读取，保持原计划的私有值语义。
// 参数说明：
// - typ：编译后已经冻结且集合最多一层的描述。
// 返回：原类型值与完全独立的可变子字段。
func copySchemaType(typ SchemaType) SchemaType {
	typ.Variants = slices.Clone(typ.Variants)
	if typ.Element != nil {
		element := copySchemaType(*typ.Element)
		typ.Element = &element
	}
	return typ
}
