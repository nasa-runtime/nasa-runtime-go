package nabase

import (
	"maps"
	"strings"
)

const (
	// DefaultTranslateSource 是默认源语言。
	DefaultTranslateSource = "zh-CN"
	// DefaultTranslateFallback 是未知或空白标识使用的语言。
	DefaultTranslateFallback = "en"
)

var translateAliases = makeDefaultTranslateAliases()

// makeDefaultTranslateAliases 业务作用：将内置标准语言及外部别名展开为确定的翻译语言目录。
// 参数说明: 无。
// 返回：供默认归一使用的映射，每个目录键使用同一套外部语言键规则。
func makeDefaultTranslateAliases() map[string]string {
	groups := map[string][]string{
		"zh-CN": {
			"zh",
			"zh-hans",
			"zh-hans-cn",
			"zh-sg",
			"chs",
			"cn",
		},
		"zh-TW": {
			"zh-hant",
			"zh-hant-tw",
			"zh-hant-hk",
			"zh-hk",
			"zh-mo",
			"cht",
			"tw",
			"hk",
		},
		"en": {
			"en-us",
			"en-gb",
			"en-au",
			"en-ca",
			"en-nz",
		},
		"ja": {
			"ja-jp",
			"jp",
		},
		"ko": {
			"ko-kr",
			"kr",
		},
		"vi": {
			"vi-vn",
			"vn",
		},
		"th": {
			"th-th",
		},
		"id": {
			"id-id",
			"in",
			"in-id",
		},
		"ms": {
			"ms-my",
		},
		"tl": {
			"fil",
			"tl-ph",
		},
		"ru": {
			"ru-ru",
		},
		"es": {
			"es-es",
			"es-mx",
			"es-ar",
			"es-419",
		},
		"pt": {
			"pt-br",
			"pt-pt",
		},
		"fr": {
			"fr-fr",
			"fr-ca",
		},
		"de": {
			"de-de",
			"de-at",
		},
		"it": {
			"it-it",
		},
		"nl": {
			"nl-nl",
		},
		"pl": {
			"pl-pl",
		},
		"tr": {
			"tr-tr",
		},
		"ar": {
			"ar-sa",
			"ar-eg",
			"ar-ae",
		},
		"he": {
			"iw",
			"he-il",
		},
		"fa": {
			"fa-ir",
		},
		"hi": {
			"hi-in",
		},
		"bn": {
			"bn-bd",
			"bn-in",
		},
	}
	aliases := make(map[string]string)
	for canonical, group := range groups {
		aliases[translateLanguageKey(canonical)] = canonical
		for _, alias := range group {
			aliases[alias] = canonical
		}
	}
	return aliases
}

// DefaultTranslateAliases 业务作用：为独立翻译实例和受控配置提供内置别名。
// 参数说明: 无。
// 返回：独立映射副本，可由宿主修改。
func DefaultTranslateAliases() map[string]string {
	return maps.Clone(translateAliases)
}

// NormalizeTranslateLanguage 业务作用：把外部标签归一为内置目录中的标准语言。
// 参数说明：
// - raw：候选语言标签，可包含下划线、首尾空白以及列表或权重分隔符。
// 返回：选择首个语言标识并查目录，未知和空白返回 DefaultTranslateFallback。
func NormalizeTranslateLanguage(raw string) string {
	return resolveTranslateLanguage(translateAliases, raw)
}

// resolveTranslateLanguage 业务作用：按调用所属的语言目录裁决外部标签。
// 参数说明：
// - aliases：已冻结或由宿主持锁的别名目录。
// - raw：未经归一的语言标识。
// 返回：有效目录命中，空白及未知标签沿默认语言。
func resolveTranslateLanguage(aliases map[string]string, raw string) string {
	key := translateLanguageKey(raw)
	if normalized, found := aliases[key]; key != "" && found {
		return normalized
	}
	return DefaultTranslateFallback
}

// translateLanguageKey 业务作用：生成外部语言标签查找和声明共用的固定键。
// 参数说明：
// - raw：宿主声明或业务传入的原始标签。
// 返回：裁剪首个标识，统一 ASCII 大小写与下划线。
func translateLanguageKey(raw string) string {
	if separator := strings.IndexAny(raw, ",;"); separator >= 0 {
		raw = raw[:separator]
	}
	return strings.Map(func(ch rune) rune {
		switch {
		case ch == '_':
			return '-'
		case ch >= 'A' && ch <= 'Z':
			return 'a' + ch - 'A'
		default:
			return ch
		}
	}, strings.TrimSpace(raw))
}

// TranslationCacheKey 业务作用：生成可跨语言复用的确定翻译缓存键。
// 参数说明：
// - from：已归一的源语言。
// - to：已归一的目标语言。
// - word：完整原文，保留空白及标点。
// 返回：采用 from->to:word 格式的缓存键。
func TranslationCacheKey(from, to, word string) string {
	return from + "->" + to + ":" + word
}
