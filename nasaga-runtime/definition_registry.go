package nasaga_runtime

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"

	"nasa/nabudget"
)

var (
	ErrDefinitionRegistryRequest = errors.New("nasaga: invalid definition registry request")
	ErrDefinitionRecord          = errors.New("nasaga: invalid definition registry record")
)

// DefinitionLifecycle 是协调服务确认的定义生命周期。
type DefinitionLifecycle string

const (
	DefinitionCandidate  DefinitionLifecycle = "candidate"
	DefinitionActive     DefinitionLifecycle = "active"
	DefinitionDeprecated DefinitionLifecycle = "deprecated"
	DefinitionRetired    DefinitionLifecycle = "retired"
)

// DefinitionRecord 保存 Registry 返回的完整流程制品及其持久状态。
type DefinitionRecord struct {
	Artifact          DefinitionArtifact
	Lifecycle         DefinitionLifecycle
	CatalogGeneration uint64
	PublishedAtMillis int64
	ActivatedAtMillis Optional[int64]
}

// GetDefinition 业务作用：读取一个确切定义，并核验其流程摘要和当前存储事实。
// 参数说明：
// - budget：签名、发送和完整记录验证的请求总预算。
// - key：原租户、流程名称及定义版本。
// - traceparent：可选合法 W3C 链路上下文。
// 返回：与原路径身份一致的完整记录，响应畸形或结果不明确时返回 Unknown。
func (c *HTTPClient) GetDefinition(budget *nabudget.RequestBudget, key DefinitionKey, traceparent string) (DefinitionRecord, error) {
	if c == nil || c.transport == nil || !validDefinitionKey(key) {
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return DefinitionRecord{}, err
	}
	defer permit.Release()
	response, err := c.transport.Exchange(budget, http.MethodGet, definitionRegistryRoute(key), nil, traceparent)
	if err != nil {
		return DefinitionRecord{}, err
	}
	return acceptDefinitionRecord(budget, response, key, DefinitionArtifact{})
}

// PublishDefinition 业务作用：提交同一发布者冻结并签名的原定义，并核验 Registry 的持久回执。
// 参数说明：
// - budget：签名信封投递及完整记录核验的总预算。
// - signed：冻结的 Ed25519 制品，本文档覆盖实际配置的在线发布身份。
// - traceparent：可选合法 W3C 链路上下文。
// 返回：和原签名制品完全一致的持久记录。响应身份或内容不一致时保留 Unknown。
func (c *HTTPClient) PublishDefinition(budget *nabudget.RequestBudget, signed SignedDefinitionArtifact, traceparent string) (DefinitionRecord, error) {
	if c == nil || c.transport == nil || signed.signature == "" || signed.artifact.owner != c.transport.signer.producer {
		// 在线认证主体必须与长期定义签名绑定的发布者一致，拒绝带着旁路身份发送。
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return DefinitionRecord{}, err
	}
	defer permit.Release()
	body, err := signed.MarshalJSON()
	if err != nil {
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	response, err := c.transport.Exchange(budget, http.MethodPost, "/registry/definitions", body, traceparent)
	if err != nil {
		return DefinitionRecord{}, err
	}
	return acceptDefinitionRecord(budget, response, signed.artifact.key, signed.artifact)
}

// definitionRegistryRoute 业务作用：把租户、流程和版本绑定到唯一命名定义路径。
// 参数说明：
// - key：已经校验的原业务键。
// 返回：独立编码每一个变量路径段的 Registry 路径。
func definitionRegistryRoute(key DefinitionKey) string {
	return "/registry/definitions/" + url.PathEscape(key.TenantID) + "/" + url.PathEscape(key.Workflow) + "/" + strconv.FormatUint(uint64(key.Version), 10)
}

// acceptDefinitionRecord 业务作用：把同一请求的完整 Registry 回执绑定到原业务键和可选签名制品。
// 参数说明：
// - budget：包括记录解析和内容复验的原请求总预算。
// - response：传输完整保存的有界 HTTP 回执。
// - key：请求的原 Registry 业务键。
// - expected：发布时的原制品，单纯读取时为空。
// 返回：已复验流程 seal 及请求归属的 Registry 事实。回执损坏或期限耗尽时保留 Unknown。
func acceptDefinitionRecord(budget *nabudget.RequestBudget, response HTTPResponse, key DefinitionKey, expected DefinitionArtifact) (DefinitionRecord, error) {
	if !jsonResponse(response) || !validJSONDocument(response.body) {
		return DefinitionRecord{}, httpUnknownFailure(response.status, ErrDefinitionRecord)
	}
	record, err := decodeDefinitionRecord(response.body)
	// 跨租户或不同 owner、定义内容的回执不能确认原定义已经持久化。
	if err != nil || record.Artifact.key != key || expected.document != "" && record.Artifact.document != expected.document {
		return DefinitionRecord{}, httpUnknownFailure(response.status, ErrDefinitionRecord)
	}
	if err := budget.Check(); err != nil {
		return DefinitionRecord{}, httpUnknownFailure(response.status, err)
	}
	return record, nil
}
