package namapper_core

import (
	"bytes"
	"strings"
	"unicode/utf8"
)

type cacheSuffixPart struct {
	text string
	name string
}

// CacheHashKeyWithSuffix 业务作用：用显式标量模板替代默认逐参数摘要，同时保留实际最终SQL作为缓存字段身份。
// 参数说明：
// - normalizedSQL：实际执行的完整prepared SQL，遵循CacheHashKey的字节、UTF8及无NUL合同。
// - suffixTemplate：含普通ASCII参数名引用的UTF8模板，引用写作{name}，空模板合法，引用次数最多MaxCacheArgs。
// - args：实际绑定的完整不可变参数列表，沿原数量及累计JSON预算；同名重复项必须具有完全相同的JSON身份。
// 返回：sql:原SQL:完整后缀；未知或非标量引用、括号不配对或超限时返回空字段和稳定错误，不调用宿主或执行缓存。
func CacheHashKeyWithSuffix(normalizedSQL, suffixTemplate string, args []*CacheArg) (string, error) {
	if len(args) > MaxCacheArgs {
		return "", ErrCacheIdentityCapacity
	}
	if err := validateCacheSuffixSQL(normalizedSQL); err != nil {
		return "", err
	}
	states := make(map[string]*cacheArgState, len(args))
	remaining := MaxCacheIdentityJSONBytes
	for _, arg := range args {
		if arg == nil || arg.state == nil {
			return "", ErrCacheArgInvalid
		}
		state := arg.state
		if state.jsonBytes > remaining {
			return "", ErrCacheIdentityCapacity
		}
		remaining -= state.jsonBytes
		// 重复绑定同一业务参数合法；不同值不能由列表顺序决定后缀身份。
		if previous := states[state.name]; previous != nil && !bytes.Equal(previous.encoded, state.encoded) {
			return "", ErrCacheArgInvalid
		}
		states[state.name] = state
	}
	parts, err := parseCacheSuffixTemplate(suffixTemplate)
	if err != nil {
		return "", err
	}
	return renderCacheSuffixKey(normalizedSQL, parts, states)
}

// validateCacheSuffixSQL 业务作用：统一独立后缀入口与原参数声明计划的最终SQL身份门禁。
// 参数说明：
// - normalizedSQL：实际执行的完整prepared SQL，不在此处重新规范化。
// 返回：非空、合法UTF8、无NUL且未超原SQL字节预算时nil；拒绝不输出SQL正文。
func validateCacheSuffixSQL(normalizedSQL string) error {
	if len(normalizedSQL) > MaxSQLBytes {
		return ErrCacheIdentityCapacity
	}
	if normalizedSQL == "" || !utf8.ValidString(normalizedSQL) || strings.IndexByte(normalizedSQL, 0) >= 0 {
		return ErrCacheIdentityInvalid
	}
	return nil
}

// parseCacheSuffixTemplate 业务作用：先完整编译有界模板结构，使交付字段前的括号、引用名称和工作量均已确定。
// 参数说明：
// - template：完整UTF8模板，可保留NUL和控制字符，不支持转义括号或嵌套路径。
// 返回：按原顺序排列的字面量与标量引用；语法或容量不成立时不交付部分计划。
func parseCacheSuffixTemplate(template string) ([]cacheSuffixPart, error) {
	if len(template) > MaxCacheHashKeyBytes {
		return nil, ErrCacheIdentityCapacity
	}
	if !utf8.ValidString(template) {
		return nil, ErrCacheIdentityInvalid
	}
	var parts []cacheSuffixPart
	references := 0
	for template != "" {
		start := strings.IndexAny(template, "{}")
		if start < 0 {
			parts = append(parts, cacheSuffixPart{text: template})
			break
		}
		if template[start] == '}' {
			return nil, ErrCacheIdentityInvalid
		}
		if start > 0 {
			parts = append(parts, cacheSuffixPart{text: template[:start]})
		}
		after := template[start+1:]
		end := strings.IndexByte(after, '}')
		if end < 0 || !orderIdentifier(after[:end], MaxCacheArgNameBytes) {
			return nil, ErrCacheIdentityInvalid
		}
		references++
		if references > MaxCacheArgs {
			return nil, ErrCacheIdentityCapacity
		}
		parts = append(parts, cacheSuffixPart{name: after[:end]})
		template = after[end+1:]
	}
	return parts, nil
}

// renderCacheSuffixKey 业务作用：在分配字段正文前完整核对全部标量引用与最终展开预算，不输出半字段。
// 参数说明：
// - normalizedSQL：入口已经受检的最终SQL。
// - parts：入口编译的完整有界模板。
// - states：按名称固定的原参数状态，不保留可重赋的公开句柄。
// 返回：完整字段或稳定拒绝；替换值原样保留，不递归解释其中括号或自动追加未引用参数摘要。
func renderCacheSuffixKey(normalizedSQL string, parts []cacheSuffixPart, states map[string]*cacheArgState) (string, error) {
	size := 5 + len(normalizedSQL)
	for _, part := range parts {
		text := part.text
		if part.name != "" {
			state := states[part.name]
			if state == nil || !state.scalarAvailable {
				return "", ErrCacheIdentityInvalid
			}
			text = state.scalar
		}
		if len(text) > MaxCacheHashKeyBytes-size {
			return "", ErrCacheIdentityCapacity
		}
		size += len(text)
	}
	// 结构、全部参数和完整展开量均成立后才发布正文；显式字段可能包含业务标量，不能作为普通诊断。
	var key strings.Builder
	key.Grow(size)
	key.WriteString("sql:")
	key.WriteString(normalizedSQL)
	key.WriteByte(':')
	for _, part := range parts {
		if part.name == "" {
			key.WriteString(part.text)
		} else {
			key.WriteString(states[part.name].scalar)
		}
	}
	return key.String(), nil
}
