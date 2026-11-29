package nasaga_runtime

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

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

// DefinitionLifecycleAction 选择定义生命周期的受审计动作。
type DefinitionLifecycleAction string

const (
	DefinitionActivate  DefinitionLifecycleAction = "activate"
	DefinitionDeprecate DefinitionLifecycleAction = "deprecate"
	DefinitionRetire    DefinitionLifecycleAction = "retire"
)

// DefinitionChangeRequest 固定一次流程定义状态变化的持久操作身份与前置流程 seal。
type DefinitionChangeRequest struct {
	Key          DefinitionKey
	ExpectedSeal string
	OperationID  string
	Reason       string
}

type definitionRecordExpectation struct {
	key       DefinitionKey
	document  string
	seal      string
	lifecycle DefinitionLifecycle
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
	return acceptDefinitionRecord(budget, response, definitionRecordExpectation{key: key})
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
	return acceptDefinitionRecord(budget, response, definitionRecordExpectation{
		key:      signed.artifact.key,
		document: signed.artifact.document,
	})
}

// ChangeDefinitionLifecycle 业务作用：凭明确的流程 seal 提交一次可持久重放的 Registry 状态动作。
// 参数说明：
// - budget：送达和完整业务回执验证共用的请求预算。
// - action：协调服务的激活、弃用或退休入口。
// - request：原定义键、期望 seal、稳定操作身份和审计原因。
// - traceparent：可选合法 W3C 链路上下文。
// 返回：匹配请求身份、流程 seal 和目标状态的动作记录。重复请求可能取得原始动作的持久记录。
func (c *HTTPClient) ChangeDefinitionLifecycle(budget *nabudget.RequestBudget, action DefinitionLifecycleAction, request DefinitionChangeRequest, traceparent string) (DefinitionRecord, error) {
	var target DefinitionLifecycle
	switch action {
	case DefinitionActivate:
		target = DefinitionActive
	case DefinitionDeprecate:
		target = DefinitionDeprecated
	case DefinitionRetire:
		target = DefinitionRetired
	default:
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	if c == nil || c.transport == nil || !validDefinitionKey(request.Key) || len(request.ExpectedSeal) != 64 ||
		!validOpaque(request.OperationID, 190) || !validOpaque(request.Reason, 512) {
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	seal := strings.ToLower(request.ExpectedSeal)
	if !lowerHex(seal, 64) {
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	permit, err := c.beginCall(budget)
	if err != nil {
		return DefinitionRecord{}, err
	}
	defer permit.Release()
	// expected_sha256 绑定步骤合同的 seal，协调服务将其与审计身份在同一次状态事务核对。
	body, err := json.Marshal(struct {
		ExpectedSeal string `json:"expected_sha256"`
		OperationID  string `json:"operation_id"`
		Reason       string `json:"reason"`
	}{
		ExpectedSeal: seal,
		OperationID:  request.OperationID,
		Reason:       request.Reason,
	})
	if err != nil {
		return DefinitionRecord{}, httpLocalFailure(ErrDefinitionRegistryRequest)
	}
	route := definitionRegistryRoute(request.Key) + "/" + string(action)
	response, err := c.transport.Exchange(budget, http.MethodPost, route, body, traceparent)
	if err != nil {
		return DefinitionRecord{}, err
	}
	return acceptDefinitionRecord(budget, response, definitionRecordExpectation{
		key:       request.Key,
		seal:      seal,
		lifecycle: target,
	})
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
// - expected：原 Registry 业务键、可选签名文档或状态动作的 seal 和目标状态。
// 返回：已复验流程 seal 及请求归属的 Registry 事实。回执损坏或期限耗尽时保留 Unknown。
func acceptDefinitionRecord(budget *nabudget.RequestBudget, response HTTPResponse, expected definitionRecordExpectation) (DefinitionRecord, error) {
	if !jsonResponse(response) || !validJSONDocument(response.body) {
		return DefinitionRecord{}, httpUnknownFailure(response.status, ErrDefinitionRecord)
	}
	record, err := decodeDefinitionRecord(response.body)
	// 跨租户或不同 owner、定义内容的回执不能确认原定义已经持久化。
	if err != nil || record.Artifact.key != expected.key || expected.document != "" && record.Artifact.document != expected.document ||
		expected.seal != "" && record.Artifact.seal != expected.seal || expected.lifecycle != "" && record.Lifecycle != expected.lifecycle {
		return DefinitionRecord{}, httpUnknownFailure(response.status, ErrDefinitionRecord)
	}
	if err := budget.Check(); err != nil {
		return DefinitionRecord{}, httpUnknownFailure(response.status, err)
	}
	return record, nil
}
