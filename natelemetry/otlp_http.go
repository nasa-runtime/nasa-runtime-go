package natelemetry

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"time"
)

const otlpHTTPTimeout = 5 * time.Second

var (
	ErrOTLPConfig    = errors.New("natelemetry: invalid OTLP HTTP configuration")
	ErrOTLPTransport = errors.New("natelemetry: OTLP HTTP transport failed")
	ErrOTLPStatus    = errors.New("natelemetry: OTLP HTTP status refused")
)

// OTLPEncoding 指定 Collector 接收的 OTLP/HTTP 载荷格式。
type OTLPEncoding string

const (
	OTLPJSON     OTLPEncoding = "json"
	OTLPProtobuf OTLPEncoding = "protobuf"
)

// OTLPResource 是应用启动时冻结的服务、实例与部署身份。
type OTLPResource struct {
	ServiceName       string
	ServiceInstanceID string
	Attributes        []SpanAttribute
}

// OTLPHTTPConfig 指向完整的 Collector URL，传输连接由原宿主拥有。
type OTLPHTTPConfig struct {
	Endpoint  string
	Encoding  OTLPEncoding
	Resource  OTLPResource
	Transport http.RoundTripper
}

type otlpHTTP struct {
	endpoint  string
	encoding  OTLPEncoding
	resource  []SpanAttribute
	transport http.RoundTripper
}

// NewOTLPHTTPSpanSink 业务作用：为有界跨度任务构造固定 Collector 提交入口，复用宿主提供的原传输。
// 参数说明：
// - config：完整 http(s) 端点、服务及实例身份、可选部署属性、编码和并发安全的原传输。
// 返回：可用于 StartSpanExporter 的同步 Sink。配置无效时拒绝，不接管传输或发请求。
func NewOTLPHTTPSpanSink(config OTLPHTTPConfig) (SpanSink, error) {
	client, err := newOTLPHTTP(config)
	if err != nil {
		return nil, err
	}
	return client.sendSpans, nil
}

// ValidateOTLPHTTPEndpoint 业务作用：在应用启动计划阶段校验 Collector 目的地，不接触网络或传输配置。
// 参数说明：
// - endpoint：宿主提供的完整 http(s) 端点。
// 返回：合法完整 URL 时成功。隐含凭据、片段或其它协议返回固定错误。
func ValidateOTLPHTTPEndpoint(endpoint string) error {
	if endpoint == "" || len(endpoint) > 8192 || strings.TrimSpace(endpoint) != endpoint {
		return ErrOTLPConfig
	}
	target, err := url.Parse(endpoint)
	if err != nil || target.Hostname() == "" || target.User != nil || target.Fragment != "" ||
		(target.Scheme != "http" && target.Scheme != "https") {
		return ErrOTLPConfig
	}
	return nil
}

// newOTLPHTTP 业务作用：在任何导出前固定目的地、wire 格式和队列外的资源身份。
// 参数说明：
// - config：宿主提供的受信 Collector 目的与固定资源身份。
// 返回：完整冻结的提交入口。畸形地址、隐含 URL 凭据、非法编码或属性身份冲突时返回固定错误。
func newOTLPHTTP(config OTLPHTTPConfig) (*otlpHTTP, error) {
	if ValidateOTLPHTTPEndpoint(config.Endpoint) != nil || !validOTLPTransport(config.Transport) {
		return nil, ErrOTLPConfig
	}
	encoding := config.Encoding
	if encoding == "" {
		encoding = OTLPJSON
	}
	if encoding != OTLPJSON && encoding != OTLPProtobuf {
		return nil, ErrOTLPConfig
	}
	identity := config.Resource
	if identity.ServiceName == "" || identity.ServiceInstanceID == "" || len(identity.Attributes) > MaxSpanAttributes-2 {
		return nil, ErrOTLPConfig
	}
	resource := make([]SpanAttribute, 0, len(identity.Attributes)+2)
	resource = append(resource,
		SpanAttribute{
			Key:   "service.name",
			Value: identity.ServiceName,
		},
		SpanAttribute{
			Key:   "service.instance.id",
			Value: identity.ServiceInstanceID,
		},
	)
	resource = append(resource, identity.Attributes...)
	if _, err := spanTextSize("nasa", SpanInternal, resource); err != nil {
		return nil, ErrOTLPConfig
	}
	seen := make(map[string]struct{}, len(resource))
	for _, attribute := range resource {
		if _, duplicate := seen[attribute.Key]; duplicate {
			// 两个同名值无法提供唯一部署身份，不能根据顺序覆盖已经冻结的服务属性。
			return nil, ErrOTLPConfig
		}
		seen[attribute.Key] = struct{}{}
	}
	return &otlpHTTP{
		endpoint:  strings.Clone(config.Endpoint),
		encoding:  encoding,
		resource:  cloneSpanAttributes(resource),
		transport: config.Transport,
	}, nil
}

// validOTLPTransport 业务作用：在导出器启动前拒绝接口包裹的空传输对象。
// 参数说明：
// - transport：原宿主持有的传输，启动阶段不会调用其方法。
// 返回：直接或间接有效对象时为真，无对象时返回 false。
func validOTLPTransport(transport http.RoundTripper) bool {
	if transport == nil {
		return false
	}
	value := reflect.ValueOf(transport)
	switch value.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return !value.IsNil()
	default:
		return true
	}
}

// sendSpans 业务作用：把原批跨度转换成选择的完整 OTLP 格式，并同步取得本轮 HTTP 结果。
// 参数说明：
// - ctx：原批提交的取消范围。
// - batch：独占的完整跨度批次，最多原导出器固定批容量。
// 返回：Collector 的 2xx 表示接收，传输及状态失败按固定类拒绝。声明错误发生在发请求前。
func (e *otlpHTTP) sendSpans(ctx context.Context, batch []SpanRecord) error {
	if ctx == nil || len(batch) > spanBatchSize {
		return ErrSpanInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(batch) == 0 {
		return nil
	}
	for _, span := range batch {
		if !span.Context.Valid() || !span.Context.Sampled() || span.EndUnixNano < span.StartUnixNano {
			return ErrSpanInvalid
		}
		if _, err := spanTextSize(span.Name, span.Kind, span.Attributes); err != nil {
			return err
		}
	}
	if e.encoding == OTLPProtobuf {
		return e.post(ctx, "application/x-protobuf", encodeOTLPSpanProtobuf(e.resource, batch))
	}
	payload, err := encodeOTLPSpanJSON(e.resource, batch)
	if err != nil {
		return ErrSpanInvalid
	}
	return e.post(ctx, "application/json", payload)
}

// post 业务作用：向固定 Collector 提交一个完整批次，使用真实 HTTP 状态并关闭原响应。
// 参数说明：
// - ctx：原任务的取消范围，另外限制单次调用最多五秒。
// - contentType：由已验证的 OTLP 编码确定的媒体类型。
// - payload：独立完整的本次协议实体。
// 返回：完整 2xx 回执时成功。其它结果不跟随重定向或请求重放，也不把错误正文交给业务或日志。
func (e *otlpHTTP) post(ctx context.Context, contentType string, payload []byte) error {
	call, cancel := context.WithTimeout(ctx, otlpHTTPTimeout)
	defer cancel()
	if err := call.Err(); err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(call, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return ErrOTLPConfig
	}
	request.Header.Set("Content-Type", contentType)
	request.Header.Set("User-Agent", "nasa-runtime-go")
	// 只把一次 POST 移交给原传输，不提供请求重放工厂，也不会由 HTTP Client 跟随重定向。
	request.GetBody = nil
	response, err := e.transport.RoundTrip(request)
	if response != nil && response.Body != nil {
		defer response.Body.Close()
	}
	if err != nil || response == nil {
		return errors.Join(ErrOTLPTransport, call.Err())
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return ErrOTLPStatus
	}
	return nil
}
