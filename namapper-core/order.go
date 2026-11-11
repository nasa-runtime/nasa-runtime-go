package namapper_core

import (
	"encoding/json"
	"errors"
	"strings"
)

const MaxOrderFields = 1024
const MaxOrderTerms = 64
const MaxOrderNameBytes = 64
const MaxOrderSegmentBytes = 63
const MaxOrderDirectionJSONBytes = 32

var ErrOrderInvalid = errors.New("namapper: invalid order catalog")
var ErrOrderCapacity = errors.New("namapper: order capacity exceeded")
var ErrOrderField = errors.New("namapper: order field not authorized")
var ErrOrderDirection = errors.New("namapper: invalid order direction")

type OrderDirection uint8

const (
	Asc OrderDirection = iota + 1
	Desc
)

type OrderFieldConfig struct {
	Name string
	SQL  string
}

type OrderRequest struct {
	Field     string         `json:"field"`
	Direction OrderDirection `json:"direction"`
}

type OrderCatalog struct {
	state *orderCatalogState
}

type orderCatalogState struct {
	fields map[string]string
}

type orderTerm struct {
	field     string
	direction OrderDirection
}

// ParseOrderDirection 业务作用：把显式方向名称转换为有限排序关键字，不将任意文本写入SQL。
// 参数说明：
// - value：精确的Asc或Desc，不trim或按未知值选择默认方向。
// 返回：已知方向或ErrOrderDirection，零值不代表升序。
func ParseOrderDirection(value string) (OrderDirection, error) {
	switch value {
	case "Asc":
		return Asc, nil
	case "Desc":
		return Desc, nil
	default:
		return 0, ErrOrderDirection
	}
}

// MarshalJSON 业务作用：按明确的Asc或Desc名称交付方向，拒绝把无效整数序列化成可执行材料。
// 参数说明: 无。
// 返回：已知方向的JSON字符串；零值和未知枚举返回ErrOrderDirection。
func (d OrderDirection) MarshalJSON() ([]byte, error) {
	switch d {
	case Asc:
		return []byte(`"Asc"`), nil
	case Desc:
		return []byte(`"Desc"`), nil
	default:
		return nil, ErrOrderDirection
	}
}

// UnmarshalJSON 业务作用：在有界解码并确认合法方向后整体替换，不让失败输入改变旧的排序策略。
// 参数说明：
// - body：最多MaxOrderDirectionJSONBytes，只接受解析后精确Asc或Desc的JSON字符串。
// 返回：合法时替换；空值、数字、未知方向或超限拒绝，原方向保持不变。
func (d *OrderDirection) UnmarshalJSON(body []byte) error {
	if d == nil || len(body) > MaxOrderDirectionJSONBytes {
		return ErrOrderDirection
	}
	var value string
	if err := json.Unmarshal(body, &value); err != nil {
		return ErrOrderDirection
	}
	next, err := ParseOrderDirection(value)
	if err != nil {
		return err
	}
	*d = next
	return nil
}

// NewOrderCatalog 业务作用：冻结业务排序名称到已批准静态字段的映射，防止请求材料或候选改动改变SQL权限。
// 参数说明：
// - fields：1至MaxOrderFields项；名称为有界ASCII标识符，SQL为一到两段普通字段或别名字段。
// 返回：不可变目录；重复名称、非法字段、空目录或超限拒绝，不调用宿主方法、访问数据库或批准字段实际存在。
func NewOrderCatalog(fields []OrderFieldConfig) (*OrderCatalog, error) {
	if len(fields) == 0 {
		return nil, ErrOrderInvalid
	}
	if len(fields) > MaxOrderFields {
		return nil, ErrOrderCapacity
	}
	result := make(map[string]string, len(fields))
	for _, field := range fields {
		if !orderIdentifier(field.Name, MaxOrderNameBytes) || !orderSQLField(field.SQL) {
			return nil, ErrOrderInvalid
		}
		if _, exists := result[field.Name]; exists {
			return nil, ErrOrderInvalid
		}
		result[strings.Clone(field.Name)] = strings.Clone(field.SQL)
	}
	return &OrderCatalog{state: &orderCatalogState{fields: result}}, nil
}

// OrderBy 业务作用：仅从冻结白名单选择字段和有限方向，按业务顺序生成完整ORDER BY节点。
// 参数说明：
// - requests：最多MaxOrderTerms项的原始请求；名称精确匹配，调用期间不得修改。
// 返回：合法非空请求得到完整节点和true；空请求得到有效空文本节点和false；未知字段、方向或容量拒绝且无部分SQL。
func (c *OrderCatalog) OrderBy(requests []OrderRequest) (SQLNode, bool, error) {
	if c == nil || c.state == nil {
		return SQLNode{}, false, ErrOrderInvalid
	}
	if len(requests) > MaxOrderTerms {
		return SQLNode{}, false, ErrOrderCapacity
	}
	// 全部字段和方向先取得同一冻结目录的批准，后续才构造SQL，避免前缀成功掩盖后项拒绝。
	terms := make([]orderTerm, len(requests))
	for i, request := range requests {
		if !orderIdentifier(request.Field, MaxOrderNameBytes) {
			return SQLNode{}, false, ErrOrderField
		}
		field, ok := c.state.fields[request.Field]
		if !ok {
			return SQLNode{}, false, ErrOrderField
		}
		if request.Direction != Asc && request.Direction != Desc {
			return SQLNode{}, false, ErrOrderDirection
		}
		terms[i] = orderTerm{
			field:     field,
			direction: request.Direction,
		}
	}
	if len(requests) == 0 {
		node, _ := SQLText("")
		return node, false, nil
	}
	var out strings.Builder
	out.WriteString(" ORDER BY ")
	for i, term := range terms {
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(term.field)
		if term.direction == Asc {
			out.WriteString(" ASC")
		} else {
			out.WriteString(" DESC")
		}
	}
	node, err := SQLText(out.String())
	return node, err == nil, err
}

// orderSQLField 业务作用：将目录字段限制为普通列或别名列，拒绝表达式、引用、注释和额外路径段。
// 参数说明：
// - field：宿主候选的静态SQL字段，最多两段各MaxOrderSegmentBytes字节。
// 返回：全部ASCII字段段合法才true，不改写大小写或自动引用。
func orderSQLField(field string) bool {
	if len(field) > 2*MaxOrderSegmentBytes+1 {
		return false
	}
	first, second, qualified := strings.Cut(field, ".")
	return orderIdentifier(first, MaxOrderSegmentBytes) && (!qualified || orderIdentifier(second, MaxOrderSegmentBytes))
}

// orderIdentifier 业务作用：核实普通ASCII名称边界，防止动态字段把运算符或命令材料带入排序片段。
// 参数说明：
// - value：不做规范化的名称。
// - maximum：该名称用途的已知字节上限。
// 返回：首字母或下划线，后续仅字母、数字和下划线且长度合法时true。
func orderIdentifier(value string, maximum int) bool {
	if len(value) == 0 || len(value) > maximum {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}

// String 业务作用：默认目录诊断不展开已批准字段、业务名称或内部映射。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c OrderCatalog) String() string {
	return "namapper_core.OrderCatalog"
}

// GoString 业务作用：详细格式化同样保护排序目录的业务材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c OrderCatalog) GoString() string {
	return c.String()
}
