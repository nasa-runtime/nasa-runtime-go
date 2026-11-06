package napp

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"

	"nasa/naml"
	"nasa/nasecret"
)

// MaxSecretProviderMetadataBytes 限制完整provider目录的名称、类型、目标、mount和bootstrap引用原文，停用项也计费。
const MaxSecretProviderMetadataBytes = 64 << 10

var (
	// ErrSecretProviderDeclarationsInvalid 表示provider声明结构、字段类型或启用项的必填合同不成立。
	ErrSecretProviderDeclarationsInvalid = errors.New("napp: invalid secret provider declarations")
	// ErrSecretProviderDeclarationsLimit 表示完整目录或引用元数据超过固定预算。
	ErrSecretProviderDeclarationsLimit = errors.New("napp: secret provider declaration capacity exceeded")
)

// SecretProviderDeclarationState 只描述provider计划规模，不包含网络目标、凭据引用或发流资格。
type SecretProviderDeclarationState struct {
	// Declarations 包含停用项，最多16项。
	Declarations int
	// Enabled 是完整声明且明确启用的项目数，不表示存在消费者或已经创建adapter。
	Enabled int
	// MetadataBytes 是所有声明原文累计占用的引用预算。
	MetadataBytes int
}

// SecretProviderDeclarations 是无外部读取的不可变启动声明，固定独立env/file信任根的引用形式。
// 计划不保留整份候选、不读取凭据、不授予网络或文件权限，不接管环境或根句柄。
type SecretProviderDeclarations struct {
	plans []secretProviderDeclaration
	state SecretProviderDeclarationState
}

type secretProviderDeclaration struct {
	name     string
	enabled  bool
	kind     string
	endpoint string
	mount    string
	token    secretFragment
	timeout  uint64
	maximum  uint64
}

// ParseSecretProviderDeclarations 业务作用：在任何bootstrap凭据或网络读取前冻结完整provider声明及其有限成本。
// 参数说明：
// - ctx：节点读取、逐项校验与交付前的取消和期限，不抢占同步日志。
// - source：已经求值的候选，调用期间保持句柄稳定；本入口不重新求值表达式。
// 返回：缺失secret_providers得到空计划；所有条目结构合法且启用项完整时交付，否则不交付部分目录。
func ParseSecretProviderDeclarations(ctx context.Context, source *naml.Resolution) (result *SecretProviderDeclarations, err error) {
	defer func() {
		observeSecretProviderDeclarations(result != nil && err == nil, err)
	}()
	if ctx == nil || source == nil {
		return nil, ErrSecretProviderDeclarationsInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frozen := *source
	value, found, err := frozen.Lookup(ctx, "secret_providers")
	if err != nil {
		return nil, err
	}
	plan := &SecretProviderDeclarations{plans: make([]secretProviderDeclaration, 0)}
	if found {
		mapping, ok := value.(map[string]any)
		if !ok {
			return nil, ErrSecretProviderDeclarationsInvalid
		}
		if len(mapping) > nasecret.MaxProviders {
			return nil, ErrSecretProviderDeclarationsLimit
		}
		names := make([]string, 0, len(mapping))
		for name := range mapping {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			declaration, err := plan.parseProviderDeclaration(name, mapping[name])
			if err != nil {
				return nil, err
			}
			plan.plans = append(plan.plans, declaration)
			if declaration.enabled {
				plan.state.Enabled++
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan.state.Declarations = len(plan.plans)
	return plan, nil
}

// parseProviderDeclaration 业务作用：区分所有条目的结构门禁和启用条目的业务门禁，不让停用项跳过容量限制。
// 参数说明：
// - name：精确注册名，1至64字节ASCII字母数字-_.，不做规范化。
// - value：只允许七个声明字段的已求值对象，缺失enabled表示停用。
// 返回：已复制元数据的私有声明；未知字段、非字面量类型或启用项不完整时拒绝整批计划。
func (p *SecretProviderDeclarations) parseProviderDeclaration(name string, value any) (secretProviderDeclaration, error) {
	var result secretProviderDeclaration
	mapping, ok := value.(map[string]any)
	if !ok || !secretReferenceText(name, 64) || !secretASCIIName(name) {
		return result, ErrSecretProviderDeclarationsInvalid
	}
	for field := range mapping {
		switch field {
		case "enabled", "kind", "endpoint", "mount", "token", "timeout_ms", "max_response_bytes":
		default:
			return result, ErrSecretProviderDeclarationsInvalid
		}
	}
	if value, exists := mapping["enabled"]; exists {
		result.enabled, ok = value.(bool)
		if !ok {
			return result, ErrSecretProviderDeclarationsInvalid
		}
	}
	var err error
	result.name = strings.Clone(name)
	if result.kind, err = providerDeclarationText(mapping["kind"], 64); err != nil {
		return result, err
	}
	if result.endpoint, err = providerDeclarationText(mapping["endpoint"], 4096); err != nil {
		return result, err
	}
	if result.mount, err = providerDeclarationText(mapping["mount"], 128); err != nil {
		return result, err
	}
	if result.token, err = providerBootstrapReference(mapping["token"]); err != nil {
		return result, err
	}
	if result.timeout, err = providerDeclarationNumber(mapping["timeout_ms"], 3000); err != nil {
		return result, err
	}
	if result.maximum, err = providerDeclarationNumber(mapping["max_response_bytes"], 256<<10); err != nil {
		return result, err
	}
	if result.enabled {
		// 启用但暂无消费者的项目也必须完整，不能把错误的协议或信任根留到第一次使用才暴露。
		if result.kind != "vault_kv2" && result.kind != "openbao_kv2" || strings.TrimSpace(result.endpoint) == "" || result.mount == "" || result.mount == "." || result.mount == ".." || !secretASCIIName(result.mount) || result.token.kind == "" || result.timeout == 0 || result.timeout > 10_000 || result.maximum == 0 || result.maximum > 1<<20 {
			return result, ErrSecretProviderDeclarationsInvalid
		}
		if result.token.kind == "env" && !validSecretEnvironmentName(result.token.reference) || result.token.kind == "file" && !validSecretFilePath(result.token.reference) {
			return result, ErrSecretProviderDeclarationsInvalid
		}
	}
	for _, text := range []string{result.name, result.kind, result.endpoint, result.mount, result.token.reference} {
		if len(text) > MaxSecretProviderMetadataBytes-p.state.MetadataBytes {
			return result, ErrSecretProviderDeclarationsLimit
		}
		p.state.MetadataBytes += len(text)
	}
	return result, nil
}

// providerDeclarationText 业务作用：保留可选声明的原文并约束停用项的文本规模，不执行trim或表达式求值。
// 参数说明：
// - value：缺失或null表示未提供，其余必须为字符串。
// - maximum：该字段的独立UTF-8字节上限。
// 返回：独立原文；非文本、控制字符或超额拒绝，空串留给启用项必填门禁裁决。
func providerDeclarationText(value any, maximum int) (string, error) {
	if value == nil {
		return "", nil
	}
	text, ok := value.(string)
	if !ok || text != "" && !secretReferenceText(text, maximum) {
		return "", ErrSecretProviderDeclarationsInvalid
	}
	return strings.Clone(text), nil
}

// providerDeclarationNumber 业务作用：只接受整数预算，保留停用项尚未启用的数值而不把它转换成执行期限。
// 参数说明：
// - value：缺失或null采用缺省，其余只接受Resolution中的非负int64或uint64。
// - fallback：明确的字段缺省值。
// 返回：无损整数；负数、浮点、字符串和其它类型拒绝，启用项另行限制业务上限。
func providerDeclarationNumber(value any, fallback uint64) (uint64, error) {
	if value == nil {
		return fallback, nil
	}
	switch number := value.(type) {
	case uint64:
		return number, nil
	case int64:
		if number >= 0 {
			return uint64(number), nil
		}
	}
	return 0, ErrSecretProviderDeclarationsInvalid
}

// providerBootstrapReference 业务作用：把启动凭据限定为独立env或file引用，在结构上排除配置明文和provider依赖环。
// 参数说明：
// - value：缺失或null表示尚未声明；提供时必须是唯一env或file标签的字符串对象。
// 返回：有限原文引用，不访问外部来源；未知标签、多个标签或非字符串拒绝，包括停用项。
func providerBootstrapReference(value any) (secretFragment, error) {
	var result secretFragment
	if value == nil {
		return result, nil
	}
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) != 1 {
		return result, ErrSecretProviderDeclarationsInvalid
	}
	for kind, value := range mapping {
		maximum := 255
		if kind == "file" {
			maximum = nasecret.MaxFilePathBytes
		} else if kind != "env" {
			return result, ErrSecretProviderDeclarationsInvalid
		}
		if _, ok := value.(string); !ok {
			return result, ErrSecretProviderDeclarationsInvalid
		}
		text, err := providerDeclarationText(value, maximum)
		if err != nil {
			return result, err
		}
		result.kind, result.reference = kind, text
	}
	return result, nil
}

// Snapshot 业务作用：提供不含目标和凭据定位符的完整目录规模，供宿主观察声明阶段。
// 参数说明: 无。
// 返回：固定计数副本，nil或零值返回全零；不表示凭据已读取或adapter可用。
func (p *SecretProviderDeclarations) Snapshot() SecretProviderDeclarationState {
	if p == nil {
		return SecretProviderDeclarationState{}
	}
	return p.state
}

// String 业务作用：阻止默认格式化展开网络目标和bootstrap引用。
// 参数说明: 无。
// 返回：固定类型名称。
func (p SecretProviderDeclarations) String() string {
	return "napp.SecretProviderDeclarations"
}

// GoString 业务作用：在详细格式化中保持声明信任信息的保护边界。
// 参数说明: 无。
// 返回：与String相同的固定类型名称。
func (p SecretProviderDeclarations) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志递归遍历provider声明。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (p SecretProviderDeclarations) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
