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

const (
	// MaxSecretDeclarations 限制一份应用候选中的材料声明数，尚未启用的声明也计费。
	MaxSecretDeclarations = 256
	// MaxSecretMetadataBytes 限制全部ID、编码名称和分片引用文本的累计字节，重复引用仍计费。
	MaxSecretMetadataBytes = 1 << 20
)

var (
	// ErrSecretDeclarationsInvalid 表示声明结构、身份、编码、字节限额或引用语法不合法。
	ErrSecretDeclarationsInvalid = errors.New("napp: invalid secret declarations")
	// ErrSecretDeclarationsLimit 表示声明、分片数量或累计引用文本超过应用额度。
	ErrSecretDeclarationsLimit = errors.New("napp: secret declaration capacity exceeded")
)

// SecretDeclarationState 只描述声明规模，不证明来源可读、材料有效或业务已应用。
type SecretDeclarationState struct {
	Declarations  int
	Fragments     int
	MetadataBytes int
}

// SecretDeclarations 是绑定一份未脱敏候选的不可变声明计划，不授予环境、文件或provider读取权限。
// 计划持续保留原候选；宿主不能把它当作已经擦除原始配置的材料容器。
type SecretDeclarations struct {
	source *naml.Resolution
	specs  []secretDeclaration
	paths  []string
	state  SecretDeclarationState
}

type secretDeclaration struct {
	options   nasecret.DecodeOptions
	fragments []secretFragment
}

type secretFragment struct {
	kind      string
	reference string
	key       string
}

// ParseSecretDeclarations 业务作用：完整校验应用材料声明并绑定原候选，使后续投影不能误用另一份配置。
// 参数说明：
// - ctx：声明读取、逐项校验及交付前的取消与期限。
// - source：已完整求值且尚未脱敏的候选，调用期间保持句柄稳定；本函数不重新求值或读取外部来源。
// 返回：全部声明有效时交付不可变计划，缺失secrets段得到空计划；非法或超额整批拒绝，不交付部分声明。
func ParseSecretDeclarations(ctx context.Context, source *naml.Resolution) (result *SecretDeclarations, err error) {
	defer func() {
		observeSecretDeclarations(0, result != nil && err == nil, err)
	}()
	if ctx == nil || source == nil {
		return nil, ErrSecretDeclarationsInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 复制不可变结果的句柄，避免宿主后来替换原变量时让声明与投影正文分离。
	frozen := *source
	value, found, err := frozen.Lookup(ctx, "secrets")
	if err != nil {
		return nil, err
	}
	plan := &SecretDeclarations{source: &frozen}
	if found {
		mapping, ok := value.(map[string]any)
		if !ok {
			return nil, ErrSecretDeclarationsInvalid
		}
		if len(mapping) > MaxSecretDeclarations {
			return nil, ErrSecretDeclarationsLimit
		}
		ids := make([]string, 0, len(mapping))
		for id := range mapping {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			spec, err := plan.parseDeclaration(ctx, id, mapping[id])
			if err != nil {
				return nil, err
			}
			plan.specs = append(plan.specs, spec)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan.state.Declarations = len(plan.specs)
	return plan, nil
}

// parseDeclaration 业务作用：把单份严格声明转换为私有规格，所有分片通过后才加入可交付计划。
// 参数说明：
// - ctx：每个分片校验前的取消与期限。
// - id：secrets映射中的身份，不用于文件定位或日志字段。
// - value：已求值声明节点，只允许encoding、max_bytes、fragments三个必填字段。
// 返回：有序规格；非法结构、空分片、超额或自引用均拒绝整个外层计划。
func (p *SecretDeclarations) parseDeclaration(ctx context.Context, id string, value any) (secretDeclaration, error) {
	var spec secretDeclaration
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) != 3 || !validApplicationSecretID(id) {
		return spec, ErrSecretDeclarationsInvalid
	}
	encoding, ok := mapping["encoding"].(string)
	if !ok {
		return spec, ErrSecretDeclarationsInvalid
	}
	switch encoding {
	case "raw":
		spec.options.Encoding = nasecret.Raw
	case "base64_after_concat":
		spec.options.Encoding = nasecret.Base64AfterConcat
	case "hex_after_concat":
		spec.options.Encoding = nasecret.HexAfterConcat
	default:
		return spec, ErrSecretDeclarationsInvalid
	}
	spec.options.MaxBytes = secretDeclaredBytes(mapping["max_bytes"])
	fragments, ok := mapping["fragments"].([]any)
	if !ok || len(fragments) == 0 || spec.options.MaxBytes == 0 {
		return spec, ErrSecretDeclarationsInvalid
	}
	if len(fragments) > nasecret.MaxFragments {
		return spec, ErrSecretDeclarationsLimit
	}
	if err := p.chargeSecretMetadata(id, encoding); err != nil {
		return spec, err
	}
	spec.options.ID = strings.Clone(id)
	spec.fragments = make([]secretFragment, 0, len(fragments))
	for _, value := range fragments {
		if err := ctx.Err(); err != nil {
			return spec, err
		}
		fragment, err := parseSecretFragment(value)
		if err != nil {
			return spec, err
		}
		if err := p.chargeSecretMetadata(fragment.reference, fragment.key); err != nil {
			return spec, err
		}
		fragment.reference = strings.Clone(fragment.reference)
		fragment.key = strings.Clone(fragment.key)
		spec.fragments = append(spec.fragments, fragment)
		p.state.Fragments++
		if fragment.kind == "config_path" {
			p.paths = append(p.paths, fragment.reference)
		}
	}
	return spec, nil
}

// chargeSecretMetadata 业务作用：在保留引用文本之前累计声明成本，防止重复引用绕过元数据总额。
// 参数说明：
// - values：本次要保留的ID、编码名称或分片引用值。
// 返回：全部文本仍在固定预算内时计费成功；超额不交付外层计划。
func (p *SecretDeclarations) chargeSecretMetadata(values ...string) error {
	for _, value := range values {
		if len(value) > MaxSecretMetadataBytes-p.state.MetadataBytes {
			return ErrSecretDeclarationsLimit
		}
		p.state.MetadataBytes += len(value)
	}
	return nil
}

// Redact 业务作用：只从绑定的同一候选构造普通配置投影，遮蔽全部声明中的config_path位置。
// 参数说明：
// - ctx：逐节点复制和逐路径替换的取消与期限。
// 返回：独立Resolution，缺失位置不创建，非字符串节点也会遮蔽；不证明材料有效、不读取外部来源或发布应用状态。
func (p *SecretDeclarations) Redact(ctx context.Context) (result *naml.Resolution, err error) {
	defer func() {
		observeSecretDeclarations(1, result != nil && err == nil, err)
	}()
	if ctx == nil || p == nil || p.source == nil {
		return nil, ErrSecretDeclarationsInvalid
	}
	// 不按consumer是否启用缩减遮蔽范围，普通读者不能因某个使用方停用而重新看见材料位置。
	return p.source.Redact(ctx, p.paths)
}

// Snapshot 业务作用：提供不包含定位符和正文的声明规模，供宿主区分空计划与已解析计划。
// 参数说明: 无。
// 返回：固定规模副本，nil或零值为全零；不表示材料读取、代际安装或资源生效。
func (p *SecretDeclarations) Snapshot() SecretDeclarationState {
	if p == nil {
		return SecretDeclarationState{}
	}
	return p.state
}

// String 业务作用：阻止默认格式化递归展开绑定的未脱敏候选与引用元数据。
// 参数说明: 无。
// 返回：固定类型名称，不包含ID、路径、配置正文或摘要。
func (p SecretDeclarations) String() string {
	return "napp.SecretDeclarations"
}

// GoString 业务作用：在详细格式化中维持原候选和引用信息的保护边界。
// 参数说明: 无。
// 返回：与String相同的固定类型名称。
func (p SecretDeclarations) GoString() string {
	return p.String()
}

// LogValue 业务作用：使结构化日志不会遍历声明计划中的未脱敏配置。
// 参数说明: 无。
// 返回：固定类型名称字符串。
func (p SecretDeclarations) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
