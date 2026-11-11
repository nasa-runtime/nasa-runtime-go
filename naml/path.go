package naml

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"unicode"
)

type configPathStep struct {
	key   string
	index int
	array bool
}

// nextConfigPathStep 业务作用：区分静态对象键与数组位置，使双引号中的点、方括号和冒号不取得结构或动态求值权限。
// 参数说明：
// - text：完整确切路径，公开入口已限制总量。
// - position：下一结构段起点，成功后推进到本段结束。
// 返回：单个对象键或非负数组位置；空段、动态索引、无分隔拼接和非法转义拒绝，不读取配置或环境。
func nextConfigPathStep(text string, position *int) (configPathStep, error) {
	start := *position
	bare := start == 0
	if start > 0 && text[start] == '.' {
		start++
		bare = true
	}
	if start >= len(text) {
		return configPathStep{}, &ConfigError{kind: Expression}
	}
	if !bare && text[start] != '[' {
		return configPathStep{}, &ConfigError{kind: Expression}
	}
	if text[start] == '[' {
		if bare && start != 0 {
			return configPathStep{}, &ConfigError{kind: Expression}
		}
		if start+1 < len(text) && text[start+1] == '"' {
			key, end, err := quotedConfigPathKey(text, start)
			if err != nil {
				return configPathStep{}, err
			}
			*position = end
			return configPathStep{key: key}, nil
		}
		if start == 0 {
			// 配置根保持对象身份，不能用数组索引冒充根字段路径。
			return configPathStep{}, &ConfigError{kind: Expression}
		}
		end := start + 1
		for end < len(text) && text[end] >= '0' && text[end] <= '9' {
			end++
		}
		if end == start+1 || end >= len(text) || text[end] != ']' {
			return configPathStep{}, &ConfigError{kind: Expression}
		}
		index, err := strconv.ParseUint(text[start+1:end], 10, 64)
		if err != nil || index > uint64(^uint(0)>>1) {
			return configPathStep{}, &ConfigError{kind: Expression}
		}
		*position = end + 1
		return configPathStep{
			index: int(index),
			array: true,
		}, nil
	}
	end := start
	for end < len(text) && !strings.ContainsRune(".[]", rune(text[end])) {
		if text[end] <= 32 || text[end] == 127 {
			return configPathStep{}, &ConfigError{kind: Expression}
		}
		end++
	}
	if end == start || strings.ContainsFunc(text[start:end], unicode.IsControl) {
		return configPathStep{}, &ConfigError{kind: Expression}
	}
	*position = end
	return configPathStep{key: text[start:end]}, nil
}

// quotedConfigPathKey 业务作用：以有界严格JSON字符串解释静态键，拒绝替代字符、空键和控制字符改变原名称。
// 参数说明：
// - text：包含双引号对象选择段的完整路径或表达式。
// - start：已经确认以双引号对象选择器开头的位置。
// 返回：原键及右方括号之后位置；单段超过4096字节、孤立surrogate或非法JSON转义拒绝，不执行键内表达式。
func quotedConfigPathKey(text string, start int) (string, int, error) {
	end, found := configQuotedPathEnd(text, start, 4096)
	if !found {
		return "", start, &ConfigError{kind: Expression}
	}
	quoted := []byte(text[start+1 : end-1])
	// 标准库会替换孤立surrogate，必须先保留名称完整性再允许解码进入目录查找。
	if validateJSONSurrogates(context.Background(), quoted) != nil {
		return "", start, &ConfigError{kind: Expression}
	}
	var key string
	if json.Unmarshal(quoted, &key) != nil || key == "" || strings.ContainsFunc(key, unicode.IsControl) {
		return "", start, &ConfigError{kind: Expression}
	}
	return key, end, nil
}

// configQuotedPathEnd 业务作用：定位双引号选择段的词法终点，使键内右大括号不能终结外层引用或解除转义。
// 参数说明：
// - text：路径或表达式原文。
// - start：已经确认的双引号对象选择器起点。
// - maximum：受信的本段字节预算，路径为4096，转义字面片段沿原字符串预算。
// 返回：右方括号后位置与是否完整；不解码内容，转义字面片段无须具备可执行键语法。
func configQuotedPathEnd(text string, start, maximum int) (int, bool) {
	end := start + 2
	for end < len(text) && end-start+2 <= maximum {
		if text[end] == '\\' {
			end += 2
			continue
		}
		if text[end] == '"' {
			if end+1 < len(text) && text[end+1] == ']' {
				return end + 2, true
			}
			return start, false
		}
		end++
	}
	return start, false
}

// canonicalConfigKey 业务作用：为不能用裸字段表达的静态键保留无歧义身份，普通字段继续使用原有短形式。
// 参数说明：
// - key：已经验证UTF-8、非空且无控制字符的原字段名。
// 返回：裸字段或双引号对象选择段，不改变键的实际字节；编码仅影响路径表示。
func canonicalConfigKey(key string) string {
	if strings.ContainsAny(key, ".[]") || strings.ContainsAny(key, " \t\r\n") {
		quoted, _ := json.Marshal(key)
		return "[" + string(quoted) + "]"
	}
	return key
}

// parentConfigPath 业务作用：只在静态选择器之外识别祖先边界，防止字面键中的标点绕过Literal或保护范围。
// 参数说明：
// - path：已经规范化的确切路径，根为空。
// 返回：最近父节点路径，顶层字段返回空串，不解析或访问配置值。
func parentConfigPath(path string) string {
	last := -1
	quoted := false
	for index := 0; index < len(path); index++ {
		if quoted {
			if path[index] == '\\' {
				index++
			} else if path[index] == '"' {
				quoted = false
			}
			continue
		}
		if path[index] == '.' || path[index] == '[' {
			last = index
			if path[index] == '[' && index+1 < len(path) && path[index+1] == '"' {
				quoted = true
				index++
			}
		}
	}
	if last < 0 {
		return ""
	}
	return path[:last]
}
