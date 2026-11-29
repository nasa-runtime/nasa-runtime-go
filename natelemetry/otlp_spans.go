package natelemetry

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"
)

type otlpJSONAttribute struct {
	Key   string        `json:"key"`
	Value otlpJSONValue `json:"value"`
}

type otlpJSONValue struct {
	String string `json:"stringValue"`
}

type otlpJSONResource struct {
	Attributes []otlpJSONAttribute `json:"attributes"`
}

type otlpJSONScope struct {
	Name string `json:"name"`
}

type otlpJSONStatus struct {
	Code uint8 `json:"code"`
}

type otlpJSONSpan struct {
	TraceID      string              `json:"traceId"`
	SpanID       string              `json:"spanId"`
	ParentSpanID string              `json:"parentSpanId,omitempty"`
	Name         string              `json:"name"`
	Kind         SpanKind            `json:"kind"`
	Start        string              `json:"startTimeUnixNano"`
	End          string              `json:"endTimeUnixNano"`
	Status       otlpJSONStatus      `json:"status"`
	Attributes   []otlpJSONAttribute `json:"attributes,omitempty"`
}

type otlpJSONScopeSpans struct {
	Scope otlpJSONScope  `json:"scope"`
	Spans []otlpJSONSpan `json:"spans"`
}

type otlpJSONResourceSpans struct {
	Resource   otlpJSONResource     `json:"resource"`
	ScopeSpans []otlpJSONScopeSpans `json:"scopeSpans"`
}

type otlpJSONSpanRequest struct {
	Resources []otlpJSONResourceSpans `json:"resourceSpans"`
}

// encodeOTLPSpanJSON 业务作用：将完整跨度批次编码为 OTLP/HTTP JSON 的资源、作用域和跨度结构。
// 参数说明：
// - resource：启动冻结的服务及可选部署属性。
// - batch：通过完整身份和字节预算验证的原批次。
// 返回：无符号纳秒按协议使用十进制字符串。两个 ID 保留固定宽度小写十六进制，根跨度省略父 ID。
func encodeOTLPSpanJSON(resource []SpanAttribute, batch []SpanRecord) ([]byte, error) {
	spans := make([]otlpJSONSpan, len(batch))
	for index, record := range batch {
		span := otlpJSONSpan{
			TraceID:    record.Context.TraceIDHex(),
			SpanID:     record.Context.SpanIDHex(),
			Name:       record.Name,
			Kind:       record.Kind,
			Start:      strconv.FormatUint(record.StartUnixNano, 10),
			End:        strconv.FormatUint(record.EndUnixNano, 10),
			Status:     otlpJSONStatus{Code: otlpSpanStatus(record.HTTPStatusCode)},
			Attributes: otlpJSONAttributes(record.Attributes),
		}
		if record.ParentSpanID != [8]byte{} {
			span.ParentSpanID = hex.EncodeToString(record.ParentSpanID[:])
		}
		spans[index] = span
	}
	scope := otlpJSONScopeSpans{
		Scope: otlpJSONScope{Name: "nasa"},
		Spans: spans,
	}
	group := otlpJSONResourceSpans{
		Resource:   otlpJSONResource{Attributes: otlpJSONAttributes(resource)},
		ScopeSpans: []otlpJSONScopeSpans{scope},
	}
	return json.Marshal(otlpJSONSpanRequest{Resources: []otlpJSONResourceSpans{group}})
}

// otlpJSONAttributes 业务作用：以 OTLP AnyValue 的 stringValue 表达资源或跨度属性。
// 参数说明：
// - attributes：已经固定且有序的简短键值对。
// 返回：保留原顺序、文字及空值的独立结构。
func otlpJSONAttributes(attributes []SpanAttribute) []otlpJSONAttribute {
	if len(attributes) == 0 {
		return nil
	}
	result := make([]otlpJSONAttribute, len(attributes))
	for index, attribute := range attributes {
		result[index] = otlpJSONAttribute{
			Key:   attribute.Key,
			Value: otlpJSONValue{String: attribute.Value},
		}
	}
	return result
}

// encodeOTLPSpanProtobuf 业务作用：用规范字段编号构造 OTLP ExportTraceServiceRequest。
// 参数说明：
// - resource：已冻结有序资源属性。
// - batch：完整原批次，身份已通过非零与采样校验。
// 返回：保留原二进制 ID 和无符号固定宽度纳秒的独立请求。
func encodeOTLPSpanProtobuf(resource []SpanAttribute, batch []SpanRecord) []byte {
	scope := appendOTLPBytes(nil, 1, []byte("nasa"))
	scopeSpans := appendOTLPBytes(nil, 1, scope)
	for _, record := range batch {
		span := appendOTLPBytes(nil, 1, record.Context.traceID[:])
		span = appendOTLPBytes(span, 2, record.Context.spanID[:])
		if record.ParentSpanID != [8]byte{} {
			span = appendOTLPBytes(span, 4, record.ParentSpanID[:])
		}
		span = appendOTLPBytes(span, 5, []byte(record.Name))
		span = protowire.AppendVarint(protowire.AppendTag(span, 6, protowire.VarintType), uint64(record.Kind))
		span = protowire.AppendFixed64(protowire.AppendTag(span, 7, protowire.Fixed64Type), record.StartUnixNano)
		span = protowire.AppendFixed64(protowire.AppendTag(span, 8, protowire.Fixed64Type), record.EndUnixNano)
		for _, attribute := range record.Attributes {
			span = appendOTLPBytes(span, 9, otlpProtobufAttribute(attribute))
		}
		status := protowire.AppendVarint(protowire.AppendTag(nil, 3, protowire.VarintType), uint64(otlpSpanStatus(record.HTTPStatusCode)))
		span = appendOTLPBytes(span, 15, status)
		scopeSpans = appendOTLPBytes(scopeSpans, 2, span)
	}
	resourceSpans := appendOTLPBytes(nil, 1, otlpProtobufResource(resource))
	resourceSpans = appendOTLPBytes(resourceSpans, 2, scopeSpans)
	return appendOTLPBytes(nil, 1, resourceSpans)
}

// otlpProtobufResource 业务作用：为 trace 与 metrics 输出同一启动资源身份和属性顺序。
// 参数说明：
// - resource：包含服务、实例及可选部署字段的完整固定属性。
// 返回：完整 OTLP Resource 消息。
func otlpProtobufResource(resource []SpanAttribute) []byte {
	var payload []byte
	for _, attribute := range resource {
		payload = appendOTLPBytes(payload, 1, otlpProtobufAttribute(attribute))
	}
	return payload
}

// otlpProtobufAttribute 业务作用：以 KeyValue 字段封装固定字符串属性，为 Resource 和 Span 保持同一 wire 表达。
// 参数说明：
// - attribute：已经冻结的字符串键与值。
// 返回：完整 KeyValue 消息字节。
func otlpProtobufAttribute(attribute SpanAttribute) []byte {
	value := appendOTLPBytes(nil, 1, []byte(attribute.Value))
	keyValue := appendOTLPBytes(nil, 1, []byte(attribute.Key))
	return appendOTLPBytes(keyValue, 2, value)
}

// appendOTLPBytes 业务作用：把嵌套 protobuf 消息或原始字节写入对应 OTLP 字段。
// 参数说明：
// - destination：编码方独占的当前消息缓冲。
// - field：主消息中协议固定的字段号。
// - payload：本字段完整内容。
// 返回：附加标签、长度及字节后的消息缓冲。
func appendOTLPBytes(destination []byte, field protowire.Number, payload []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(destination, field, protowire.BytesType), payload)
}

// otlpSpanStatus 业务作用：以已经观测到的 HTTP 状态映射跨度结束分类。
// 参数说明：
// - httpStatus：实际状态码，零表示当前跨度无 HTTP 状态。
// 返回：500 及以上为 OTLP ERROR，其余为 OK，与同一应用观测口径一致。
func otlpSpanStatus(httpStatus uint16) uint8 {
	if httpStatus >= http.StatusInternalServerError {
		return 2
	}
	return 1
}
