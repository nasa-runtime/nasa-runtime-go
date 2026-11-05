package nalog

import (
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// frozenField 在调用方求值阶段冻结正文，格式切换和文件投递不再执行应用回调。
type frozenField struct {
	key   string
	text  string
	json  []byte
	group []frozenField
}

type fieldSegment struct {
	groups []string
	fields []frozenField
}

// freezeFields 业务作用：一次求值属性并复制编码结果，隔离派生 logger 与调用方可变对象。
// 参数说明：
// - attrs：本次附加的属性，调用期间保持稳定。
// 返回：只读字段树；空属性和空组省略，异常属性使用不含原始正文的稳定标记。
func freezeFields(attrs []slog.Attr) []frozenField {
	return freezeFieldsAt(attrs, 0)
}

// freezeFieldsAt 业务作用：限制分组递归深度，防止惰性属性持续生成自引用组。
// 参数说明：
// - attrs：当前层属性。
// - depth：已经进入的分组层数。
// 返回：冻结字段；超过 64 层的属性改为稳定错误标记，不再执行其回调。
func freezeFieldsAt(attrs []slog.Attr, depth int) []frozenField {
	var fields []frozenField
	for _, attr := range attrs {
		value := slog.StringValue("!ERROR:log group depth limit")
		if depth < 64 {
			value = resolveFieldValue(attr.Value)
		}
		if value.Kind() == slog.KindGroup {
			children := freezeFieldsAt(value.Group(), depth+1)
			if len(children) == 0 {
				continue
			}
			if attr.Key == "" {
				fields = append(fields, children...)
			} else {
				fields = append(fields, frozenField{
					key:   attr.Key,
					group: children,
				})
			}
			continue
		}
		if attr.Key == "" && value.Kind() == slog.KindAny && value.Any() == nil {
			continue
		}
		field := freezeScalar(value)
		field.key = attr.Key
		fields = append(fields, field)
	}
	return fields
}

// resolveFieldValue 业务作用：在输出锁外解析惰性属性，限制循环并避免暴露 panic 正文。
// 参数说明：
// - value：可能实现 LogValuer 的字段值。
// 返回：非惰性值；递归过深或 panic 返回稳定错误标记，回调仍在日志调用者中执行。
func resolveFieldValue(value slog.Value) (result slog.Value) {
	defer func() {
		if recover() != nil {
			result = slog.StringValue("!ERROR:log value panicked")
		}
	}()
	for range 64 {
		if value.Kind() != slog.KindLogValuer {
			return value
		}
		value = value.LogValuer().LogValue()
	}
	return slog.StringValue("!ERROR:log value recursion limit")
}

// freezeScalar 业务作用：为两种输出格式保留标量类型与独立字节副本。
// 参数说明：
// - value：已经解析的非分组值。
// 返回：数值和布尔类型保留在 JSON 中；无法编码或回调异常时输出稳定字符串标记。
func freezeScalar(value slog.Value) (field frozenField) {
	defer func() {
		if recover() != nil {
			field = frozenField{
				text: `"!ERROR:log field panicked"`,
				json: []byte(`"!ERROR:log field panicked"`),
			}
		}
	}()
	var native any
	switch value.Kind() {
	case slog.KindString:
		native = value.String()
		field.text = quoteField(value.String())
	case slog.KindInt64:
		native = value.Int64()
		field.text = strconv.FormatInt(value.Int64(), 10)
	case slog.KindUint64:
		native = value.Uint64()
		field.text = strconv.FormatUint(value.Uint64(), 10)
	case slog.KindBool:
		native = value.Bool()
		field.text = strconv.FormatBool(value.Bool())
	case slog.KindFloat64:
		native = value.Float64()
		field.text = strconv.FormatFloat(value.Float64(), 'g', -1, 64)
	case slog.KindDuration:
		native = int64(value.Duration())
		field.text = value.Duration().String()
	case slog.KindTime:
		native = value.Time().Format(time.RFC3339Nano)
		field.text = quoteField(native.(string))
	default:
		native = value.Any()
		if err, ok := native.(error); ok {
			native = err.Error()
		}
	}
	encoded, err := json.Marshal(native)
	if err != nil {
		encoded = []byte(`"!ERROR:unsupported log field"`)
		field.text = string(encoded)
	}
	field.json = encoded
	if field.text == "" {
		if text, ok := native.(string); ok {
			field.text = quoteField(text)
		} else {
			field.text = string(encoded)
		}
	}
	return field
}

// quoteField 业务作用：保护文本属性边界，防止空白或控制字符伪造附加字段。
// 参数说明：
// - text：字段键或字符串值。
// 返回：必要时带引号和转义的独立文本。
func quoteField(text string) string {
	if text == "" || strings.ContainsAny(text, "=\"\\") || strings.IndexFunc(text, func(r rune) bool {
		return unicode.IsSpace(r) || !unicode.IsPrint(r)
	}) >= 0 {
		return strconv.Quote(text)
	}
	return text
}

// encodeFields 业务作用：按派生作用域编码完整属性，保持多次 With 的同一分组不丢字段。
// 参数说明：
// - segments：按派生顺序保存的不可变属性段，分组深度只会增加。
// 返回：文本属性和单个 JSON 对象；系统元数据由调用方放在独立命名空间。
func encodeFields(segments []fieldSegment) (string, []byte) {
	var text strings.Builder
	var encoded strings.Builder
	encoded.WriteByte('{')
	depth := 0
	first := true
	for _, segment := range segments {
		if len(segment.fields) == 0 {
			continue
		}
		for depth < len(segment.groups) {
			if !first {
				encoded.WriteByte(',')
			}
			key, _ := json.Marshal(segment.groups[depth])
			encoded.Write(key)
			encoded.WriteString(":{")
			first = true
			depth++
		}
		appendJSONFields(&encoded, segment.fields, &first)
		appendTextFields(&text, strings.Join(segment.groups, "."), segment.fields)
	}
	for range depth {
		encoded.WriteByte('}')
	}
	encoded.WriteByte('}')
	return text.String(), []byte(encoded.String())
}

// appendJSONFields 业务作用：把冻结字段写入当前 JSON 对象，不重新执行应用编码函数。
// 参数说明：
// - out：当前事件的编码缓冲。
// - fields：属于当前作用域的字段。
// - first：当前对象是否尚无成员，用于保持合法分隔符。
// 返回：追加完整字段并更新成员状态；重名用户字段保留原顺序。
func appendJSONFields(out *strings.Builder, fields []frozenField, first *bool) {
	for _, field := range fields {
		if !*first {
			out.WriteByte(',')
		}
		*first = false
		key, _ := json.Marshal(field.key)
		out.Write(key)
		out.WriteByte(':')
		if field.group == nil {
			out.Write(field.json)
		} else {
			out.WriteByte('{')
			childFirst := true
			appendJSONFields(out, field.group, &childFirst)
			out.WriteByte('}')
		}
	}
}

// appendTextFields 业务作用：在文本事件中保留属性的完整分组路径。
// 参数说明：
// - out：当前事件的属性文本。
// - prefix：已进入的分组路径，空表示根级。
// - fields：待输出的冻结字段。
// 返回：追加以空格分隔的 key=value，不添加额外换行。
func appendTextFields(out *strings.Builder, prefix string, fields []frozenField) {
	for _, field := range fields {
		key := field.key
		if prefix != "" {
			key = prefix + "." + key
		}
		if field.group != nil {
			appendTextFields(out, key, field.group)
			continue
		}
		out.WriteByte(' ')
		out.WriteString(quoteField(key))
		out.WriteByte('=')
		out.WriteString(field.text)
	}
}
