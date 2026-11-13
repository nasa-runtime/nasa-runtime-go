package namapper_core

import (
	"log/slog"
	"strconv"
	"strings"
)

// CacheSQLSuffix 固定原参数声明与位置引用模板，不接纳第二组可以偏离SQL绑定的缓存参数。
type CacheSQLSuffix struct {
	state *cacheSQLSuffixState
}

type cacheSQLSuffixState struct {
	binding *cacheSQLBindingState
	parts   []cacheSuffixPart
}

// NewCacheSQLSuffix 业务作用：在运行前把显式后缀编译为原SQL参数声明的固定位置引用，避免运行期改绑同名新声明。
// 参数说明：
// - bindings：实际Bind使用的原不可变声明，nil或零值拒绝。
// - suffixTemplate：按prepared位置使用{p0}、{p1}等引用的有界模板，空模板合法；不会自动加入未引用参数。
// 返回：固定原声明的独立计划；未知位置或字节数组引用拒绝，JSON引用仍须在实际绑定时具有标量值；不执行SQL或缓存。
func NewCacheSQLSuffix(bindings *CacheSQLBindings, suffixTemplate string) (*CacheSQLSuffix, error) {
	if bindings == nil || bindings.state == nil {
		return nil, ErrCacheSQLBindingInvalid
	}
	binding := bindings.state
	parts, err := parseCacheSuffixTemplate(suffixTemplate)
	if err != nil {
		return nil, err
	}
	positions := make(map[string]CacheSQLParameterKind, len(binding.parameters))
	for index, parameter := range binding.parameters {
		positions["p"+strconv.Itoa(index)] = parameter.Kind
	}
	for _, part := range parts {
		if part.name == "" {
			continue
		}
		kind, exists := positions[part.name]
		if !exists || kind == CacheSQLBytes {
			return nil, ErrCacheSQLBindingInvalid
		}
	}
	// 完整声明及模板均成立后再冻结文本，计划不保留调用方模板的多余底层存储。
	for index := range parts {
		parts[index].text = strings.Clone(parts[index].text)
		parts[index].name = strings.Clone(parts[index].name)
	}
	return &CacheSQLSuffix{state: &cacheSQLSuffixState{
		binding: binding,
		parts:   parts,
	}}, nil
}

// HashKey 业务作用：仅从原声明生成的同一份规范SQL参数快照展开后缀，不允许等名新声明替换参数来源。
// 参数说明：
// - normalizedSQL：与该参数组实际执行一致的最终prepared SQL，沿原UTF8、NUL及字节预算。
// - arguments：由构造计划时的原bindings.Bind交付的完整参数组，不接收独立CacheArg列表。
// 返回：完整sql:原SQL:后缀字段；零值、声明来源不同、非标量实际值或展开超限时拒绝，不授予来源执行权限。
func (p *CacheSQLSuffix) HashKey(normalizedSQL string, arguments *CacheSQLArguments) (string, error) {
	if p == nil || p.state == nil || arguments == nil || arguments.state == nil {
		return "", ErrCacheSQLBindingInvalid
	}
	state, bound := p.state, arguments.state
	// 类型相同或内容相同都不能代替原绑定身份，防止缓存参数与实际SQL快照被分别替换。
	if bound.binding != state.binding {
		return "", ErrCacheSQLBindingInvalid
	}
	if err := validateCacheSuffixSQL(normalizedSQL); err != nil {
		return "", err
	}
	values := make(map[string]*cacheArgState, len(bound.identities))
	for _, argument := range bound.identities {
		values[argument.state.name] = argument.state
	}
	return renderCacheSuffixKey(normalizedSQL, state.parts, values)
}

// String 业务作用：默认格式化不展开模板、参数声明或缓存身份材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p CacheSQLSuffix) String() string {
	return "namapper_core.CacheSQLSuffix"
}

// GoString 业务作用：详细格式化同样保持原声明和后缀计划私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p CacheSQLSuffix) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构化日志不遍历模板或绑定材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p CacheSQLSuffix) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
