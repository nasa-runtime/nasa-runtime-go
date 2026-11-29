package nasaga_runtime

import (
	"errors"
	"strings"
)

var ErrDefinition = errors.New("nasaga: invalid workflow definition")

// DefinitionKey 唯一定位租户中的不可变流程定义。
type DefinitionKey struct {
	TenantID string
	Workflow string
	Version  uint32
}

// DefinitionCompensation 声明步骤成功后是否可纳入逆序补偿。
type DefinitionCompensation string

const (
	DefinitionCompensable    DefinitionCompensation = "compensable"
	DefinitionNonCompensable DefinitionCompensation = "non-compensable"
)

// DefinitionCancelMode 固定步骤超时后的取消屏障。
type DefinitionCancelMode string

const (
	DefinitionLocalFenceable        DefinitionCancelMode = "local-fenceable"
	DefinitionExternallyCancellable DefinitionCancelMode = "externally-cancellable"
	DefinitionResolveOnly           DefinitionCancelMode = "resolve-only"
)

// DefinitionResolutionMode 选择外部效果未知时的唯一裁决通道。
type DefinitionResolutionMode string

const (
	DefinitionResolveCallback DefinitionResolutionMode = "callback"
	DefinitionResolvePoll     DefinitionResolutionMode = "poll"
	DefinitionResolveManual   DefinitionResolutionMode = "manual"
)

// DefinitionTimeoutPolicy 固定执行期限之后收到成功结果的业务裁决。
type DefinitionTimeoutPolicy string

const (
	DefinitionAcceptLateSuccess     DefinitionTimeoutPolicy = "accept-late-success"
	DefinitionCompensateLateSuccess DefinitionTimeoutPolicy = "compensate-late-success"
)

// DefinitionResolution 固定未知结果的处理方式和总预算。零值表示本地步骤的结果可直接确定。
type DefinitionResolution struct {
	Mode         DefinitionResolutionMode
	BudgetMillis uint64
}

// DefinitionPayloadContract 固定步骤正文的媒体类型与 schema。
type DefinitionPayloadContract struct {
	ContentType string
	SchemaID    string
}

// DefinitionStep 声明一个有序步骤的执行归属和失败裁决。空 PayloadContract 使用无 schema 的 JSON。
type DefinitionStep struct {
	Name            string
	Owner           string
	Compensation    DefinitionCompensation
	CancelMode      DefinitionCancelMode
	Resolution      DefinitionResolution
	TimeoutMillis   uint64
	TimeoutPolicy   DefinitionTimeoutPolicy
	PayloadContract *DefinitionPayloadContract
}

// DefinitionSpec 提供发布者及完整正向执行顺序。
type DefinitionSpec struct {
	Key   DefinitionKey
	Owner string
	Steps []DefinitionStep
}

// DefinitionArtifact 保留一份可独立签名的规范文档和供实例引用的流程摘要。
type DefinitionArtifact struct {
	key      DefinitionKey
	owner    string
	seal     string
	document string
}

// NewDefinitionArtifact 业务作用：验证流程语义和顺序并冻结可签名发布的完整文档。
// 参数说明：
// - spec：完整定义、发布身份和有序步骤，调用期间应保持稳定。
// - maximum：未签名规范 JSON 文档的正字节上限。
// 返回：真实流程 seal 与规范文档。非法声明、重复步骤或文档超限时拒绝整体交付。
func NewDefinitionArtifact(spec DefinitionSpec, maximum int) (DefinitionArtifact, error) {
	key := spec.Key
	if !validDefinitionKey(key) || !validStructured(spec.Owner) || len(spec.Steps) == 0 || maximum < 1 {
		return DefinitionArtifact{}, ErrDefinition
	}
	if len(spec.Steps) > maximum/minDefinitionStepJSONSize {
		return DefinitionArtifact{}, ErrBodyTooLarge
	}
	document := definitionDocument{
		Tenant:            key.TenantID,
		WorkflowOwner:     spec.Owner,
		Workflow:          key.Workflow,
		DefinitionVersion: key.Version,
		Steps:             make([]definitionStepDocument, 0, len(spec.Steps)),
	}
	seen := make(map[string]struct{}, len(spec.Steps))
	for index, step := range spec.Steps {
		if _, exists := seen[step.Name]; exists {
			// 重名会使不同步骤共享效果身份及补偿证据，不能生成可发布流程。
			return DefinitionArtifact{}, ErrDefinition
		}
		frozen, err := freezeDefinitionStep(step, index == len(spec.Steps)-1)
		if err != nil {
			return DefinitionArtifact{}, err
		}
		seen[step.Name] = struct{}{}
		document.Steps = append(document.Steps, frozen)
	}
	document.Seal = digestDefinition(document)
	encoded, err := encodeDefinitionDocument(document, maximum)
	if err != nil {
		return DefinitionArtifact{}, err
	}
	return DefinitionArtifact{
		key: DefinitionKey{
			TenantID: strings.Clone(key.TenantID),
			Workflow: strings.Clone(key.Workflow),
			Version:  key.Version,
		},
		owner:    strings.Clone(spec.Owner),
		seal:     document.Seal,
		document: encoded,
	}, nil
}

// validDefinitionKey 业务作用：使制品与所有 Registry 操作采用相同的逻辑定位约束。
// 参数说明：
// - key：按原身份提供的租户、流程和定义版本。
// 返回：全部字段的协议形状与版本范围均成立时为 true。
func validDefinitionKey(key DefinitionKey) bool {
	return validOpaque(key.TenantID, 256) && validStructured(key.Workflow) && key.Version != 0
}

// Key 业务作用：交付该制品将要发布的固定 Registry 身份。
// 参数说明: 无。
// 返回：租户、流程与定义版本的独立值。零值制品返回空键。
func (a DefinitionArtifact) Key() DefinitionKey {
	return a.key
}

// Owner 业务作用：交付文档绑定的流程发布主体，供宿主选择相同的在线认证身份。
// 参数说明: 无。
// 返回：原发布主体，零值制品返回空字符串。
func (a DefinitionArtifact) Owner() string {
	return a.owner
}

// Seal 业务作用：交付由全部有序步骤计算出的流程摘要，供实例和参与合同固定。
// 参数说明: 无。
// 返回：小写 SHA-256 十六进制值，零值制品返回空值。
func (a DefinitionArtifact) Seal() string {
	return a.seal
}

// CanonicalDocument 业务作用：交付已冻结的签名原文，供发布者保存或验证。
// 参数说明: 无。
// 返回：完整原始 JSON，零值制品返回空字符串。
func (a DefinitionArtifact) CanonicalDocument() string {
	return a.document
}

// String 业务作用：公开诊断只标识定义制品类型。
// 参数说明: 无。
// 返回：不展开业务流程和原始文档的固定名称。
func (a DefinitionArtifact) String() string {
	return "nasaga.DefinitionArtifact"
}

// GoString 业务作用：使详细格式化保持制品内容私有。
// 参数说明: 无。
// 返回：与 String 相同的固定名称。
func (a DefinitionArtifact) GoString() string {
	return a.String()
}
