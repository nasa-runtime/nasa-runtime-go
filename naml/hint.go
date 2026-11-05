package naml

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// ValueHint 是宿主固定的类型或表达式策略，业务文档不能自行声明。
type ValueHint string

const (
	// StringHint 要求求值结果为字符串，不隐式格式化其它类型。
	StringHint ValueHint = "string"
	// ScalarHint 将合法且在原生范围内的 JSON 布尔或数字文本转为标量，其余文本保持原样。
	ScalarHint ValueHint = "scalar"
	// JSONHint 将求值后的字符串解析为一个严格 JSON 值，失败不回退为字符串。
	JSONHint ValueHint = "json"
	// LiteralHint 跳过所在子树的表达式解析，保持原值类型。
	LiteralHint ValueHint = "literal"
	// ResolveHint 覆盖父路径提示，恢复通常求值；不能覆盖全局禁用或环境字面量保护。
	ResolveHint ValueHint = "resolve"
	// MaxHintPaths 限制一个求值器持有的字段提示声明数量。
	MaxHintPaths = 4096
	// MaxHintPathBytes 限制字段提示原始路径的累计字节。
	MaxHintPathBytes = 2 << 20
)

// freezeHints 业务作用：在创建求值器时冻结有限的受信策略，拒绝规范化后的路径歧义。
// 参数说明：
// - hints：宿主声明，空路径表示根；调用期间不得并发修改。
// 返回：独立的规范化映射；非法类型、路径、编码、重复身份或超额声明拒绝。
func freezeHints(hints map[string]ValueHint) (map[string]ValueHint, error) {
	if len(hints) > MaxHintPaths {
		return nil, &ConfigError{kind: Limit}
	}
	output := make(map[string]ValueHint, len(hints))
	bytes := 0
	for raw, hint := range hints {
		if len(raw) > MaxHintPathBytes-bytes {
			return nil, &ConfigError{kind: Limit}
		}
		bytes += len(raw)
		if !utf8.ValidString(raw) {
			return nil, &ConfigError{kind: Encoding}
		}
		switch hint {
		case StringHint, ScalarHint, JSONHint, LiteralHint, ResolveHint:
		default:
			return nil, &ConfigError{kind: Invalid}
		}
		path := raw
		if raw != "" {
			var err error
			path, err = parsePath(raw)
			if err != nil {
				return nil, err
			}
		}
		if _, exists := output[path]; exists {
			return nil, &ConfigError{kind: Duplicate}
		}
		output[path] = hint
	}
	return output, nil
}

// hint 业务作用：按结构化祖先查找最近声明，防止相似名称的兄弟字段继承错误策略。
// 参数说明：
// - path：冻结树中的规范化字段或数组位置。
// 返回：最长父路径提示；无声明时为空，不遍历其它字段的策略。
func (r *Resolver) hint(path string) ValueHint {
	for {
		if hint, exists := r.hints[path]; exists {
			return hint
		}
		if path == "" {
			return ""
		}
		index := strings.LastIndexAny(path, ".[")
		if index < 0 {
			path = ""
		} else {
			path = path[:index]
		}
	}
}

// applyHint 业务作用：在原节点求值结束后执行受信转换，生成内容不再次解释为表达式或字段提示。
// 参数说明：
// - value：已经求值的原节点。
// - path：用于继承提示、计算真实目标深度和显式错误定位的规范化字段路径。
// 返回：转换后的值；JSON 解析失败或累计预算不足时拒绝整个候选。
func (e *evaluator) applyHint(value any, path string) (any, error) {
	text, isString := value.(string)
	switch e.resolver.hint(path) {
	case StringHint:
		if !isString {
			return nil, &ConfigError{
				kind: Binding,
				path: path,
			}
		}
	case ScalarHint:
		if isString {
			trimmed := strings.Trim(text, " \t\r\n")
			if trimmed == "true" {
				return true, nil
			}
			if trimmed == "false" {
				return false, nil
			}
			if len(trimmed) > 0 && (trimmed[0] == '-' || trimmed[0] >= '0' && trimmed[0] <= '9') {
				if scalar, err := normalizeScalar(json.Number(trimmed)); err == nil {
					return scalar, nil
				}
			}
		}
	case JSONHint:
		if isString {
			limits := e.resolver.options.Limits
			// 所有字段共享剩余额度；原字符串和替换后的节点都计费，不因转换退还输入成本。
			limits.Nodes -= e.report.Nodes + e.report.HintNodes
			limits.TextBytes -= e.report.TextBytes + e.report.HintTextBytes
			limits.PathBytes -= e.report.PathBytes + e.report.HintPathBytes
			depth := 0
			if path != "" {
				depth = 1 + strings.Count(path, ".") + strings.Count(path, "[")
			}
			// 字段文本只接受 JSON 值语法，来源文档开头的 BOM 特例不适用于嵌入值。
			if strings.HasPrefix(text, "\ufeff") {
				return nil, &ConfigError{
					kind: Format,
					path: path,
				}
			}
			parsed, report, err := decodeJSONValue(e.ctx, []byte(text), DecodeOptions{
				SourceBytes: limits.StringBytes,
				Limits:      limits,
			}, path, depth)
			if err != nil {
				if configured, ok := err.(*ConfigError); ok {
					return nil, &ConfigError{
						kind: configured.kind,
						path: path,
					}
				}
				return nil, err
			}
			e.report.HintNodes += report.Nodes
			e.report.HintTextBytes += report.TextBytes
			e.report.HintPathBytes += report.PathBytes
			return parsed, nil
		}
	}
	return value, nil
}
