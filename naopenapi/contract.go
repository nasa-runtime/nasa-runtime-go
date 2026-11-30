// Package naopenapi 根据宿主已审核并冻结的静态路由合同生成有界、确定的OpenAPI 3.1文档。
// 不扫描handler、不推断DTO或动态路由，不把生成成功当作认证、授权或请求验证已安装的证据。
package naopenapi

import (
	"bytes"
	"errors"
	"log/slog"
)

const MaxSchemaBytes = 1 << 20

var ErrContract = errors.New("naopenapi: invalid static contract")
var ErrSchema = errors.New("naopenapi: invalid schema contract")
var ErrConflict = errors.New("naopenapi: conflicting static contracts")
var ErrCapacity = errors.New("naopenapi: document capacity exceeded")

type ParameterLocation string

const (
	Query  ParameterLocation = "query"
	Header ParameterLocation = "header"
)

type SchemaContract struct {
	Name       string
	JSONSchema string
}

type ParameterContract struct {
	Name     string
	Location ParameterLocation
	Required bool
	Schema   SchemaContract
}

// MediaContract 描述同一 HTTP 状态下的一种额外报文表示。
type MediaContract struct {
	MediaType string
	Schema    *SchemaContract
}

type ResponseContract struct {
	Status          uint16
	Description     string
	MediaType       *string
	Schema          *SchemaContract
	AdditionalMedia []MediaContract
}

// AuthenticationContract 描述端点已审核的请求头凭据与实际身份拒绝表示。
// 空方案表示端点明确公开；AuthRequired 在此合同存在时仅描述后续授权。
type AuthenticationContract struct {
	SchemeID       string
	Header         string
	AllowAnonymous bool
	Responses      []ResponseContract
}

type RouteContract struct {
	Method                  string
	Path                    string
	OperationID             string
	Consumes                *string
	Produces                *string
	RequestSchema           *SchemaContract
	ResponseSchema          *SchemaContract
	Parameters              []ParameterContract
	SuccessStatus           uint16
	AdditionalResponses     []ResponseContract
	Streaming               bool
	AuthRequired            bool
	Authentication          *AuthenticationContract
	PreserveMediaParameters bool
	PlaintextRequestSchema  *SchemaContract
	PlaintextResponseSchema *SchemaContract
}

// Limits 限定完整输入、生成工作与最终文档，所有字段必须显式为正；不是进程总并发额度。
type Limits struct {
	MaxRoutes        int
	MaxInputBytes    int
	MaxDocumentBytes int
	MaxSchemas       int
	MaxParameters    int
	MaxResponses     int
	MaxSchemaValues  int
	MaxSchemaDepth   int
}

type Document struct {
	state *documentState
}

type documentState struct {
	body    []byte
	routes  int
	schemas int
}

type DocumentInfo struct {
	Routes  int
	Schemas int
	Bytes   int
}

// DefaultLimits 业务作用：为静态启动合同提供完整生成额度，不以零值表示无限工作。
// 参数说明: 无。
// 返回：4096路由、16MiB输入和输出、4096schema、16384参数与额外响应、65536schema节点及64层深度。
func DefaultLimits() Limits {
	return Limits{
		MaxRoutes:        4096,
		MaxInputBytes:    16 << 20,
		MaxDocumentBytes: 16 << 20,
		MaxSchemas:       4096,
		MaxParameters:    16384,
		MaxResponses:     16384,
		MaxSchemaValues:  65536,
		MaxSchemaDepth:   64,
	}
}

// Bytes 业务作用：向宿主交付独立完整文档，防止调用方修改已生成的原合同。
// 参数说明: 无。
// 返回：有效文档的JSON副本；零值拒绝，不运行生成、路由安装或IO。
func (d *Document) Bytes() ([]byte, error) {
	if d == nil || d.state == nil {
		return nil, ErrContract
	}
	return bytes.Clone(d.state.body), nil
}

// Info 业务作用：观察完整生成结果的固定规模，不展开业务路径、schema或正文。
// 参数说明: 无。
// 返回：独立路由、schema及字节计数；schema计数包含标准Problem，零值拒绝。
func (d *Document) Info() (DocumentInfo, error) {
	if d == nil || d.state == nil {
		return DocumentInfo{}, ErrContract
	}
	return DocumentInfo{
		Routes:  d.state.routes,
		Schemas: d.state.schemas,
		Bytes:   len(d.state.body),
	}, nil
}

// String 业务作用：默认格式化不隐式展开可能含业务结构或默认值的文档。
// 参数说明: 无。
// 返回：固定类型摘要，需要正文时显式调用Bytes。
func (d Document) String() string {
	return "naopenapi.Document"
}

// GoString 业务作用：详细格式化保持文档私有，避免隐式诊断存储完整schema。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d Document) GoString() string {
	return d.String()
}

// LogValue 业务作用：结构化日志不自动遍历完整静态业务合同。
// 参数说明: 无。
// 返回：固定摘要，不执行IO或生成。
func (d Document) LogValue() slog.Value {
	return slog.StringValue(d.String())
}
