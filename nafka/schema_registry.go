package nafka

import (
	"container/list"
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	json "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	"nasa/nabase/httpclient"
)

var (
	ErrSchemaRegistryConfig    = errors.New("Kafka Schema Registry configuration is invalid")
	ErrSchemaRegistryClosed    = errors.New("Kafka Schema Registry client is closed")
	ErrSchemaRegistryCapacity  = errors.New("Kafka Schema Registry request capacity is exhausted")
	ErrSchemaRegistryTransport = errors.New("Kafka Schema Registry request did not complete")
	ErrSchemaRegistryStatus    = errors.New("Kafka Schema Registry rejected the request")
	ErrSchemaRegistryResponse  = errors.New("Kafka Schema Registry response is invalid")
	ErrSchemaRegistrySize      = errors.New("Kafka Schema Registry response exceeds the configured limit")
	ErrSchemaNotFound          = errors.New("Kafka Schema Registry does not contain the schema ID")
)

// RegistrySchemaType 对应 Confluent Registry 声明的 schema 协议类型。
type RegistrySchemaType string

const (
	RegistrySchemaAvro     RegistrySchemaType = "AVRO"
	RegistrySchemaProtobuf RegistrySchemaType = "PROTOBUF"
	RegistrySchemaJSON     RegistrySchemaType = "JSON"
)

// RegisteredSchema 保存对应 Registry 中的正 ID、类型及完整定义。
type RegisteredSchema struct {
	ID     int32
	Type   RegistrySchemaType
	Schema string
}

// SchemaRegistryReader 由数据面按已经批准的 ID 查询独立 Registry。
type SchemaRegistryReader interface {
	// SchemaByID 业务作用：获取对应 Registry 的全局定义，用于验证业务批准的 schema 合同。
	// 参数说明：
	// - ctx：本次查询的等待范围。
	// - id：业务已经批准的正 schema ID。
	// 返回：可核对所属 ID 与类型的完整定义，缺失或无证据时返回错误。
	SchemaByID(ctx context.Context, id int32) (RegisteredSchema, error)
}

// SchemaRegistryClient 组合数据面读取与独立授权的控制面操作。
type SchemaRegistryClient interface {
	SchemaRegistryReader
	// IsCompatible 业务作用：向 Registry 查询候选定义是否符合已经发布的兼容合同。
	// 参数说明：
	// - ctx：本次调用的等待范围。
	// - subject：Registry 中的目标逻辑主题。
	// - version：目标已发布版本的正整数文本或 latest。
	// - kind：候选 schema 的协议类型。
	// - schema：候选定义的 UTF-8 文本。
	// 返回：Registry 确认的兼容布尔值或查询错误。
	IsCompatible(ctx context.Context, subject, version string, kind RegistrySchemaType, schema string) (bool, error)
	// Register 业务作用：执行由业务显式开启的候选定义注册。
	// 参数说明：
	// - ctx：本次调用的等待范围。
	// - subject：目标定义的 Registry 主题。
	// - kind：候选 schema 的协议类型。
	// - schema：候选定义的 UTF-8 文本。
	// 返回：Registry 实际分配的正 ID，未能确认时保留结果未知。
	Register(ctx context.Context, subject string, kind RegistrySchemaType, schema string) (int32, error)
}

// SchemaRegistryAuthorization 持有一个 Registry 认证域的固定凭据。
type SchemaRegistryAuthorization struct {
	header string
}

// NewSchemaRegistryBearer 业务作用：冻结用于单个 Registry 认证的 Bearer token。
// 参数说明：
// - token：非空可见 ASCII token，最多 4096 字节。
// 返回：可用于构造 Registry 客户端的认证材料，非法字段拒绝。
func NewSchemaRegistryBearer(token string) (SchemaRegistryAuthorization, error) {
	if !replayToken(token, 4096) {
		return SchemaRegistryAuthorization{}, ErrSchemaRegistryConfig
	}
	return SchemaRegistryAuthorization{header: "Bearer " + token}, nil
}

// NewSchemaRegistryBasic 业务作用：为独立 Registry 域冻结 HTTP Basic 凭据。
// 参数说明：
// - username：非空 UTF-8 用户名，不能包含冒号和控制字符。
// - password：非空可见 ASCII 密码，最多 4096 字节。
// 返回：可用于构造客户端的认证材料；输入不合法时不生成 Authorization。
func NewSchemaRegistryBasic(username, password string) (SchemaRegistryAuthorization, error) {
	if len(username) < 1 || len(username) > 255 || !utf8.ValidString(username) || strings.Contains(username, ":") ||
		strings.IndexFunc(username, unicode.IsControl) >= 0 || !replayToken(password, 4096) {
		return SchemaRegistryAuthorization{}, ErrSchemaRegistryConfig
	}
	encoded := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return SchemaRegistryAuthorization{header: "Basic " + encoded}, nil
}

// String 业务作用：避免调用方输出配置时泄露 Registry 认证材料。
// 参数说明: 无。
// 返回：不带凭据的固定诊断文本。
func (a SchemaRegistryAuthorization) String() string {
	return "SchemaRegistryAuthorization(<redacted>)"
}

// GoString 业务作用：详细格式化时保持认证值的私有边界。
// 参数说明: 无。
// 返回：与普通格式化相同的脱敏结果。
func (a SchemaRegistryAuthorization) GoString() string {
	return a.String()
}

// ConfluentRegistryOptions 管理单一 Registry 的固定连接、认证和请求额度。
type ConfluentRegistryOptions struct {
	Endpoint              string
	Authorization         SchemaRegistryAuthorization
	UserAgent             *string
	TLS                   *SchemaRegistryTLS
	RequestTimeout        time.Duration
	MaxResponseBytes      int
	MaxConcurrentRequests int
	CacheCapacity         int
	CacheTTL              time.Duration
	NegativeCacheTTL      time.Duration
	MaxPendingLookups     int
	AutoRegister          bool
}

// DefaultConfluentRegistryOptions 业务作用：为独立 Registry 提供固定调用预算。
// 参数说明：
// - endpoint：包含可选部署路径的 Registry HTTP(S) 基址。
// 返回：默认三秒、1 MiB 和 256 并发，正负缓存分别五分钟和五秒，尚未连接。
func DefaultConfluentRegistryOptions(endpoint string) ConfluentRegistryOptions {
	return ConfluentRegistryOptions{
		Endpoint:              endpoint,
		RequestTimeout:        3 * time.Second,
		MaxResponseBytes:      1 << 20,
		MaxConcurrentRequests: 256,
		CacheCapacity:         defaultSchemaCacheCapacity,
		CacheTTL:              defaultSchemaCacheTTL,
		NegativeCacheTTL:      defaultSchemaNegativeTTL,
		MaxPendingLookups:     defaultSchemaPending,
	}
}

// ConfluentSchemaRegistry 使用独立 HTTP 池查询冻结的 Confluent Registry。
type ConfluentSchemaRegistry struct {
	endpoint     url.URL
	headers      http.Header
	client       *httpclient.Client
	lookups      schemaRegistryLookups
	autoRegister bool
	maxSchema    int
}

// NewConfluentSchemaRegistry 业务作用：冻结一个 Registry 的认证、基址及 HTTP 资源边界。
// 参数说明：
// - options：固定 HTTP(S) 基址、认证、TLS 材料、总期限及容量，UserAgent 省略时使用 nasa-runtime-go。
// 返回：独立只读客户端。普通明文只允许本地回环，远程连接按 TLS 服务端身份认证。
func NewConfluentSchemaRegistry(options ConfluentRegistryOptions) (*ConfluentSchemaRegistry, error) {
	if options.CacheCapacity == 0 {
		options.CacheCapacity = defaultSchemaCacheCapacity
	}
	if options.MaxPendingLookups == 0 {
		options.MaxPendingLookups = defaultSchemaPending
	}
	if options.CacheTTL == 0 {
		options.CacheTTL = defaultSchemaCacheTTL
	}
	if options.NegativeCacheTTL == 0 {
		options.NegativeCacheTTL = defaultSchemaNegativeTTL
	}
	if options.CacheCapacity < 1 || options.CacheCapacity > 65536 || options.MaxPendingLookups < 1 || options.MaxPendingLookups > 65536 ||
		options.CacheTTL <= 0 || options.CacheTTL > maxSchemaCacheTTL || options.NegativeCacheTTL <= 0 || options.NegativeCacheTTL > maxSchemaCacheTTL {
		return nil, ErrSchemaRegistryConfig
	}
	endpoint, err := url.Parse(options.Endpoint)
	if err != nil || endpoint.Hostname() == "" || endpoint.Opaque != "" || endpoint.User != nil ||
		endpoint.RawQuery != "" || endpoint.ForceQuery || strings.Contains(options.Endpoint, "#") ||
		endpoint.Scheme != "https" && endpoint.Scheme != "http" {
		return nil, ErrSchemaRegistryConfig
	}
	if endpoint.Scheme == "http" {
		if options.TLS != nil {
			return nil, ErrSchemaRegistryConfig
		}
		// 认证和 schema 定义可能明文可见，只有显式本地回环 Registry 可以使用 HTTP。
		switch endpoint.Hostname() {
		case "localhost", "127.0.0.1", "::1":
		default:
			return nil, ErrSchemaRegistryConfig
		}
	}
	if endpoint.Port() != "" {
		if port, err := strconv.ParseUint(endpoint.Port(), 10, 16); err != nil || port == 0 {
			return nil, ErrSchemaRegistryConfig
		}
	}
	if strings.HasSuffix(endpoint.Host, ":") || len(options.Endpoint) > httpclient.MaxURLBytes {
		return nil, ErrSchemaRegistryConfig
	}
	if strings.HasPrefix(endpoint.Host, "[") {
		if address, err := netip.ParseAddr(endpoint.Hostname()); err != nil || !address.Is6() || address.Zone() != "" {
			return nil, ErrSchemaRegistryConfig
		}
	}
	headers := make(http.Header)
	headers.Set("Accept", "application/vnd.schemaregistry.v1+json")
	if auth := options.Authorization.header; auth != "" {
		headers.Set("Authorization", auth)
	}
	if options.UserAgent != nil {
		headers.Set("User-Agent", *options.UserAgent)
	}
	// 构造时校验凭据和头的共同约束，无效基址不能在首次业务请求时改用其它地址。
	if _, err := httpclient.NewRequest(httpclient.RequestConfig{URL: endpoint.String(), Headers: headers, External: true}); err != nil {
		return nil, ErrSchemaRegistryConfig
	}
	config := httpclient.DefaultConfig()
	config.Timeout = options.RequestTimeout
	config.MaxResponseBytes = options.MaxResponseBytes
	config.MaxInFlight = options.MaxConcurrentRequests
	client, err := newSchemaRegistryTransport(config, options.TLS)
	if err != nil {
		return nil, ErrSchemaRegistryConfig
	}
	return &ConfluentSchemaRegistry{
		endpoint: *endpoint,
		headers:  headers,
		client:   client,
		lookups: schemaRegistryLookups{
			entries:     make(map[int32]*list.Element),
			flights:     make(map[int32]*schemaLookupFlight),
			capacity:    options.CacheCapacity,
			maxFlights:  min(options.CacheCapacity, options.MaxConcurrentRequests),
			maxRequests: options.MaxConcurrentRequests,
			maxPending:  options.MaxPendingLookups,
			positiveTTL: options.CacheTTL,
			negativeTTL: options.NegativeCacheTTL,
			stopping:    make(chan struct{}),
			done:        make(chan struct{}),
		},
		autoRegister: options.AutoRegister,
		maxSchema:    options.MaxResponseBytes,
	}, nil
}

// String 业务作用：隔离客户端内部认证字段和远端请求正文的默认输出。
// 参数说明: 无。
// 返回：不包含连接细节或凭据的固定诊断。
func (r *ConfluentSchemaRegistry) String() string {
	return "ConfluentSchemaRegistry(<redacted>)"
}

// GoString 业务作用：对客户端详细格式化继续使用同一凭据隔离策略。
// 参数说明: 无。
// 返回：不展开内部请求头的固定诊断。
func (r *ConfluentSchemaRegistry) GoString() string {
	return r.String()
}

// SchemaRegistryStatusError 提供已经实际收到的 HTTP 状态，并隔离响应正文。
type SchemaRegistryStatusError struct {
	StatusCode int
}

// Error 业务作用：将 Registry 拒绝归入公开错误分类，隔离远端文本。
// 参数说明: 无。
// 返回：固定状态拒绝消息，HTTP 状态通过 StatusCode 读取。
func (e *SchemaRegistryStatusError) Error() string {
	return ErrSchemaRegistryStatus.Error()
}

// Unwrap 业务作用：让调用方按错误类别识别明确的 Registry 状态拒绝。
// 参数说明: 无。
// 返回：不包含远端数据的共同状态错误。
func (e *SchemaRegistryStatusError) Unwrap() error {
	return ErrSchemaRegistryStatus
}

// fetchSchema 业务作用：在唯一共享轮次内读取真实 Registry 定义，拒绝不能独立解释的外部引用。
// 参数说明：
// - ctx：本次实际 HTTP 查询的调用上下文。
// - id：所属 Registry 的正有符号 32 位 ID。
// 返回：完成类型及正文校验的定义，明确缺失、超限、远端拒绝及不完整应答分别报告。
func (r *ConfluentSchemaRegistry) fetchSchema(ctx context.Context, id int32) (RegisteredSchema, error) {
	endpoint := r.endpoint.JoinPath("schemas", "ids", strconv.FormatInt(int64(id), 10))
	request, err := httpclient.NewRequest(httpclient.RequestConfig{
		Method:   http.MethodGet,
		URL:      endpoint.String(),
		Headers:  r.headers,
		External: true,
	})
	if err != nil {
		return RegisteredSchema{}, ErrSchemaRegistryConfig
	}
	response, err := r.sendRegistryHTTP(ctx, request)
	if err != nil {
		var status *SchemaRegistryStatusError
		if errors.As(err, &status) && status.StatusCode == http.StatusNotFound {
			return RegisteredSchema{}, ErrSchemaNotFound
		}
		return RegisteredSchema{}, err
	}
	return decodeRegisteredSchema(id, response.Body)
}

// sendRegistryHTTP 业务作用：使用独立 HTTP 池执行一次 Registry 请求，归一化传输、状态和应答失败。
// 参数说明：
// - ctx：实际 HTTP 任务的运行范围。
// - request：已经绑定到预先声明 Registry 的完整请求。
// 返回：实际读取的成功应答或有界固定错误。默认诊断不展开凭据和远端正文。
func (r *ConfluentSchemaRegistry) sendRegistryHTTP(ctx context.Context, request *httpclient.Request) (*httpclient.Response, error) {
	response, err := r.client.Do(ctx, request)
	switch {
	case err == nil:
		return response, nil
	case errors.Is(err, httpclient.ErrStatus) && response != nil:
		return nil, &SchemaRegistryStatusError{StatusCode: response.StatusCode}
	case errors.Is(err, httpclient.ErrResponseLimit):
		return nil, ErrSchemaRegistrySize
	case errors.Is(err, httpclient.ErrClosed):
		return nil, ErrSchemaRegistryClosed
	case errors.Is(err, httpclient.ErrBusy):
		return nil, ErrSchemaRegistryCapacity
	case ctx.Err() != nil:
		return nil, ctx.Err()
	default:
		return nil, ErrSchemaRegistryTransport
	}
}

// decodeRegisteredSchema 业务作用：只接受能独立核验的完整 schema 定义和确定类型。
// 参数说明：
// - id：已明确请求的 Registry ID。
// - body：通过 HTTP 字节额度校验的独立响应。
// 返回：完整定义，重复字段、外部引用、非法类型及空内容不交付业务方。
func decodeRegisteredSchema(id int32, body []byte) (RegisteredSchema, error) {
	var fields struct {
		Schema     string              `json:"schema"`
		SchemaType *RegistrySchemaType `json:"schemaType"`
		References jsontext.Value      `json:"references"`
	}
	if err := json.Unmarshal(body, &fields); err != nil || fields.Schema == "" {
		return RegisteredSchema{}, ErrSchemaRegistryResponse
	}
	if len(fields.References) != 0 {
		var references []jsontext.Value
		if err := json.Unmarshal(fields.References, &references); err != nil || references == nil || len(references) != 0 {
			return RegisteredSchema{}, ErrSchemaRegistryResponse
		}
	}
	kind := RegistrySchemaAvro
	if fields.SchemaType != nil {
		kind = *fields.SchemaType
	}
	switch kind {
	case RegistrySchemaAvro, RegistrySchemaProtobuf, RegistrySchemaJSON:
		return RegisteredSchema{
			ID:     id,
			Type:   kind,
			Schema: fields.Schema,
		}, nil
	default:
		return RegisteredSchema{}, ErrSchemaRegistryResponse
	}
}
