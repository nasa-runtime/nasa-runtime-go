package nasaga_runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

var ErrCapability = errors.New("nasaga: invalid HTTP capability")

// HTTPCapabilitySpec 指定这个副本对冻结流程中一个步骤的服务地址和建议租期。
type HTTPCapabilitySpec struct {
	Definition            DefinitionArtifact
	Step                  string
	ReplicaIdentity       string
	AdvertisedOrigin      string
	EffectiveSagaBasePath string
	RequestedLeaseMillis  uint64
}

// HTTPCapability 是已冻结的一个逐副本 HTTP 步骤声明，可用于重复登记。
type HTTPCapability struct {
	document       capabilityDocument
	definitionSeal string
}

type capabilityDocument struct {
	PayloadContract       *definitionPayloadDocument `json:"payload_contract,omitempty"`
	Tenant                string                     `json:"tenant"`
	Owner                 string                     `json:"owner"`
	ReplicaIdentity       string                     `json:"replica_identity"`
	Workflow              string                     `json:"workflow"`
	DefinitionVersion     uint32                     `json:"definition_version"`
	Step                  string                     `json:"step"`
	Compensation          DefinitionCompensation     `json:"compensation"`
	CancelMode            DefinitionCancelMode       `json:"cancel_mode"`
	AllowUnknown          bool                       `json:"allow_unknown"`
	ResolutionMode        *DefinitionResolutionMode  `json:"resolution_mode"`
	Transport             string                     `json:"transport"`
	Endpoint              string                     `json:"endpoint"`
	EffectiveSagaBasePath string                     `json:"effective_saga_base_path"`
	ResultContractDigest  string                     `json:"result_contract_digest"`
	RouteGeneration       uint64                     `json:"route_generation"`
	RequestedLeaseMillis  uint64                     `json:"requested_lease_ms"`
}

// NewHTTPCapability 业务作用：从冻结定义和实际结果凭据派生可登记的逐副本步骤路由。
// 参数说明：
// - spec：已冻结的流程制品、具体步骤、稳定副本、对外地址及建议租期。
// - resultSigner：为该步骤拥有者发送 HTTP 结果时实际使用的签名器。
// 返回：可以重复登记的独立声明；步骤、身份、地址、路径或租期非法时拒绝。
func NewHTTPCapability(spec HTTPCapabilitySpec, resultSigner *HTTPSigner) (HTTPCapability, error) {
	origin, err := validatedHTTPBase(spec.AdvertisedOrigin)
	if err != nil || origin.Path != "" || !validCapabilityBasePath(spec.EffectiveSagaBasePath) ||
		!validStructured(spec.Step) || !validStructured(spec.ReplicaIdentity) || spec.RequestedLeaseMillis == 0 {
		return HTTPCapability{}, ErrCapability
	}
	step, err := capabilityDefinitionStep(spec.Definition, spec.Step)
	if err != nil || resultSigner == nil || resultSigner.maximum < 1 || resultSigner.producer != step.Owner {
		// 能力必须引用已冻结的业务步骤，且结果签名权属于同一逻辑 owner。
		return HTTPCapability{}, ErrCapability
	}
	document := capabilityDocument{
		Tenant:                spec.Definition.key.TenantID,
		Owner:                 step.Owner,
		ReplicaIdentity:       spec.ReplicaIdentity,
		Workflow:              spec.Definition.key.Workflow,
		DefinitionVersion:     spec.Definition.key.Version,
		Step:                  step.Name,
		Compensation:          step.Compensation,
		CancelMode:            step.CancelMode,
		Transport:             "http",
		Endpoint:              origin.String(),
		EffectiveSagaBasePath: spec.EffectiveSagaBasePath,
		ResultContractDigest:  httpResultContractDigest(resultSigner),
		RouteGeneration:       1,
		RequestedLeaseMillis:  spec.RequestedLeaseMillis,
	}
	if step.PayloadContract != nil {
		document.PayloadContract = &definitionPayloadDocument{
			ContentType: step.PayloadContract.ContentType,
			SchemaID:    step.PayloadContract.SchemaID,
		}
	}
	if step.Resolution.Mode != "" {
		mode := step.Resolution.Mode
		document.AllowUnknown = true
		document.ResolutionMode = &mode
	}
	return HTTPCapability{
		document:       document,
		definitionSeal: spec.Definition.seal,
	}, nil
}

// capabilityDefinitionStep 业务作用：从原规范文档选出对应步骤，避免用单独传入的可变声明替换服务合同。
// 参数说明：
// - artifact：经过流程构造或 Registry 验证的不可变制品。
// - name：需要登记的确切步骤名。
// 返回：原文中这一项的合同。零值制品或查无步骤时拒绝。
func capabilityDefinitionStep(artifact DefinitionArtifact, name string) (DefinitionStep, error) {
	if artifact.document == "" {
		return DefinitionStep{}, ErrCapability
	}
	var document struct {
		Steps []json.RawMessage `json:"steps"`
	}
	if err := json.Unmarshal([]byte(artifact.document), &document); err != nil {
		return DefinitionStep{}, ErrCapability
	}
	for _, raw := range document.Steps {
		step, err := decodeDefinitionStep(raw)
		if err != nil {
			return DefinitionStep{}, ErrCapability
		}
		if step.Name == name {
			return step, nil
		}
	}
	return DefinitionStep{}, ErrCapability
}

// validCapabilityBasePath 业务作用：只登记可以无歧义追加固定命令路由的规范有效路径。
// 参数说明：
// - path：已经包含应用 context 的 Saga 路径。
// 返回：非根且无回退、编码或空路径段时为 true。
func validCapabilityBasePath(path string) bool {
	if len(path) == 0 || len(path) > 4096-len("/commands") || path[0] != '/' ||
		strings.HasSuffix(path, "/") || strings.Contains(path, "//") {
		return false
	}
	for _, c := range path {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("/_.-~", c)) {
			return false
		}
	}
	for _, segment := range strings.Split(path, "/") {
		if segment == "." || segment == ".." {
			return false
		}
	}
	return true
}

// httpResultContractDigest 业务作用：按协调服务共同持有的实际 HMAC 合同形成结果凭据摘要。
// 参数说明：
// - signer：已经验证的 HTTP 结果签名器。
// 返回：仅用于能力与结果通道匹配的 SHA-256 小写 hex。
func httpResultContractDigest(signer *HTTPSigner) string {
	var text [64]byte
	hex.Encode(text[:], signer.key[:])
	digest := sha256.New()
	writeSagaIdentityFields(digest, []byte("napp-saga-http-result"), text[:])
	clear(text[:])
	return hex.EncodeToString(digest.Sum(nil))
}

// MarshalJSON 业务作用：交付 Registry 登记使用的稳定定序 JSON，供传输签名使用。
// 参数说明: 无。
// 返回：原副本能力的独立字节；零值声明不能登记。
func (c HTTPCapability) MarshalJSON() ([]byte, error) {
	if c.document.RouteGeneration == 0 {
		return nil, ErrCapability
	}
	return encodeCanonicalSagaJSON(c.document)
}

// capabilityDigest 业务作用：计算与 Registry 存储相同的能力摘要，绑定实际路由代次。
// 参数说明: 无。
// 返回：排除建议租期后的规范文档 SHA-256，编码失败返回错误。
func (c HTTPCapability) capabilityDigest() (string, error) {
	c.document.RequestedLeaseMillis = 0
	body, err := c.MarshalJSON()
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:]), nil
}
