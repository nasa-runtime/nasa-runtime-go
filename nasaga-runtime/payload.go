package nasaga_runtime

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// DefaultPayloadLimit 是标准 JSON 解码入口允许的最大业务正文字节数。
const DefaultPayloadLimit = 1 << 20

var ErrPayload = errors.New("nasaga: invalid payload contract or encoding")

// Payload 固定媒体类型、schema 与原始业务字节，不向调用方暴露内部切片。
type Payload struct {
	contentType string
	schemaID    string
	body        []byte
	maximum     int
}

// NewPayload 业务作用：在正文进入签名、摘要或持久消息前冻结解释合同与原始字节。
// 参数说明：
// - contentType：小写规范媒体类型，不含参数，最多 128 字节。
// - schemaID：不含首尾空白或控制字符的 UTF-8 schema 身份，最多 256 字节；非 JSON 必须非空。
// - body：原始业务正文，调用期间不得并发改写；JSON 的空白、字段顺序和整数文本原样保留。
// - maximum：允许的最大正文字节数，必须为正且能安全计算整数数组编码上界。
// 返回：独立不可变正文；合同、JSON 或容量非法时拒绝，不发布部分结果。
func NewPayload(contentType, schemaID string, body []byte, maximum int) (Payload, error) {
	value := Payload{
		contentType: contentType,
		schemaID:    schemaID,
		maximum:     maximum,
	}
	if !validPayloadContract(contentType, schemaID) || !validPayloadLimit(maximum) {
		return Payload{}, ErrPayload
	}
	if len(body) > maximum {
		return Payload{}, ErrBodyTooLarge
	}
	if contentType == "application/json" && !validJSONDocument(body) {
		return Payload{}, ErrPayload
	}
	value.body = bytes.Clone(body)
	return value, nil
}

// DecodePayload 业务作用：严格读取 HTTP 的整数数组正文，拒绝类型别名、重复字段和默认零值替代。
// 参数说明：
// - encoded：完整 JSON 对象，必须精确包含 content_type、schema_id 和 body。
// - maximum：业务 body 的正字节上限，外层 JSON 同时受四倍容量加固定字段余量约束。
// 返回：全部字段和正文校验通过后的快照；失败不返回部分正文。
func DecodePayload(encoded []byte, maximum int) (Payload, error) {
	if !validPayloadLimit(maximum) {
		return Payload{}, ErrPayload
	}
	// 先限制整个 wire 文档，再启动解码，避免仅限制解码结果却允许无界空白或字段。
	if len(encoded) > maximum*4+4096 {
		return Payload{}, ErrBodyTooLarge
	}
	if !validJSONDocument(encoded) {
		return Payload{}, ErrPayload
	}
	fields, err := protocolObject(encoded, []string{"content_type", "schema_id", "body"})
	if err != nil || len(fields) != 3 {
		return Payload{}, ErrPayload
	}
	contentType, err := protocolString(fields["content_type"])
	if err != nil {
		return Payload{}, err
	}
	schemaID, err := protocolString(fields["schema_id"])
	if err != nil {
		return Payload{}, err
	}
	body, err := protocolBytes(fields["body"], maximum)
	if err != nil {
		return Payload{}, err
	}
	return NewPayload(contentType, schemaID, body, maximum)
}

// MarshalJSON 业务作用：按 Saga HTTP 的 Vec<u8> 投影输出整数数组，避免默认 Base64 改变协议。
// 参数说明: 无。
// 返回：完整 JSON 对象；零值 Payload 不具备有效解释合同并返回错误。
func (p Payload) MarshalJSON() ([]byte, error) {
	if !validPayloadContract(p.contentType, p.schemaID) || !validPayloadLimit(p.maximum) || len(p.body) > p.maximum {
		return nil, ErrPayload
	}
	contentType, _ := json.Marshal(p.contentType)
	schemaID, _ := json.Marshal(p.schemaID)
	encoded := make([]byte, 0, len(p.body)*4+len(contentType)+len(schemaID)+64)
	encoded = append(encoded, `{"content_type":`...)
	encoded = append(encoded, contentType...)
	encoded = append(encoded, `,"schema_id":`...)
	encoded = append(encoded, schemaID...)
	encoded = append(encoded, `,"body":[`...)
	for index, value := range p.body {
		if index != 0 {
			encoded = append(encoded, ',')
		}
		encoded = strconv.AppendUint(encoded, uint64(value), 10)
	}
	return append(encoded, ']', '}'), nil
}

// UnmarshalJSON 业务作用：使标准 JSON 入口也执行严格校验，并仅在成功后替换旧正文。
// 参数说明：
// - encoded：完整 Payload JSON，采用 DefaultPayloadLimit 的业务字节上限。
// 返回：成功发布新快照；失败保留接收者原值，不把部分解码字段带入下一次业务。
func (p *Payload) UnmarshalJSON(encoded []byte) error {
	value, err := DecodePayload(encoded, DefaultPayloadLimit)
	if err != nil {
		return err
	}
	*p = value
	return nil
}

// ContentType 业务作用：提供已经冻结的正文解释类型。
// 参数说明: 无。
// 返回：构造时通过合同校验的媒体类型，不包含传输参数。
func (p Payload) ContentType() string {
	return p.contentType
}

// SchemaID 业务作用：提供定义与参与能力需要共同确认的 schema 身份。
// 参数说明: 无。
// 返回：固定 schema 文本；无 schema 的 JSON 返回空字符串。
func (p Payload) SchemaID() string {
	return p.schemaID
}

// Body 业务作用：向业务提供原始字节副本，防止调用方改变重试或摘要使用的正文。
// 参数说明: 无。
// 返回：独立副本，不重新解析或编码其中的业务 JSON。
func (p Payload) Body() []byte {
	return bytes.Clone(p.body)
}

// String 业务作用：观察正文大小和媒体类型时隐藏业务字节与 schema 材料。
// 参数说明: 无。
// 返回：不包含业务正文的容量摘要。
func (p Payload) String() string {
	return fmt.Sprintf("nasaga.Payload{content_type:%s,body_bytes:%d}", p.contentType, len(p.body))
}

// GoString 业务作用：保证详细格式化也不展开业务正文字段。
// 参数说明: 无。
// 返回：与 String 相同的脱敏摘要。
func (p Payload) GoString() string {
	return p.String()
}

// validPayloadLimit 业务作用：防止计算整数数组及字符串转义上界时发生整数溢出。
// 参数说明：
// - maximum：业务正文的字节上限。
// 返回：上限为正且四倍展开与固定字段余量可由 int 表达时为 true。
func validPayloadLimit(maximum int) bool {
	return maximum > 0 && maximum <= (int(^uint(0)>>1)-4096)/4
}

// validPayloadContract 业务作用：在任何解码副作用前校验媒体类型与 schema 的唯一解释。
// 参数说明：
// - contentType：正文或定义步骤冻结的媒体类型。
// - schemaID：同一解释合同的 schema 身份。
// 返回：符合 Saga 小写媒体类型与 schema 限制时为 true。
func validPayloadContract(contentType, schemaID string) bool {
	kind, subtype, found := strings.Cut(contentType, "/")
	if !found || kind == "" || subtype == "" || len(contentType) > 128 || len(schemaID) > 256 || !utf8.ValidString(schemaID) || strings.TrimSpace(schemaID) != schemaID {
		return false
	}
	for _, c := range kind + subtype {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$&^_.+-", c)) {
			return false
		}
	}
	for _, c := range schemaID {
		if unicode.IsControl(c) {
			return false
		}
	}
	return contentType == "application/json" || schemaID != ""
}

// protocolBytes 业务作用：逐项读取 0..255 整数，拒绝 null、浮点、字符串或数组长度超限。
// 参数说明：
// - raw：已通过 JSON 文档校验的单个 body 值。
// - maximum：解码后的业务字节上限。
// 返回：完整字节数组；非法元素或超限时不返回部分结果。
func protocolBytes(raw []byte, maximum int) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	token, err := decoder.Token()
	if err != nil || token != json.Delim('[') {
		return nil, ErrPayload
	}
	result := make([]byte, 0, min(maximum, len(raw)/2))
	for decoder.More() {
		if len(result) == maximum {
			return nil, ErrBodyTooLarge
		}
		token, err := decoder.Token()
		number, ok := token.(json.Number)
		if err != nil || !ok {
			return nil, ErrPayload
		}
		value, err := strconv.ParseUint(string(number), 10, 8)
		if err != nil {
			return nil, ErrPayload
		}
		result = append(result, byte(value))
	}
	token, err = decoder.Token()
	if err != nil || token != json.Delim(']') {
		return nil, ErrPayload
	}
	return result, nil
}
