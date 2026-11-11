package naml

import (
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

type expressionToken struct {
	literal   string
	reference *referenceToken
}

type referenceToken struct {
	key         string
	path        string
	fallback    []expressionToken
	hasFallback bool
	raw         string
}

// parsePath 业务作用：规范化字段和数组位置，阻止动态键、空段与索引歧义进入依赖查找。
// 参数说明：
// - text：采用a.b[0].c或双引号对象选择段的静态引用，不接受动态键。
// 返回：不混淆字面键与结构的规范路径；原文或规范值超过4096字节、空键、控制字符、负数、越界索引或超过128段拒绝。
func parsePath(text string) (string, error) {
	if text == "" || len(text) > 4096 || !utf8.ValidString(text) {
		return "", &ConfigError{kind: Expression}
	}
	var output strings.Builder
	position, segments := 0, 0
	for position < len(text) {
		step, err := nextConfigPathStep(text, &position)
		if err != nil {
			return "", err
		}
		if step.array {
			output.WriteByte('[')
			output.WriteString(strconv.Itoa(step.index))
			output.WriteByte(']')
		} else {
			key := canonicalConfigKey(step.key)
			if output.Len() > 0 && key[0] != '[' {
				output.WriteByte('.')
			}
			output.WriteString(key)
		}
		segments++
		if segments > 128 {
			return "", &ConfigError{kind: Limit}
		}
		if output.Len() > 4096 {
			return "", &ConfigError{kind: Expression}
		}
	}
	return output.String(), nil
}

// sequence 业务作用：完整解析嵌套默认分支，未采用分支也不能隐藏非法语法。
// 参数说明：
// - source：当前原始字符串，不对解析结果重复调用。
// - position：当前字节游标。
// - nested：右括号是否结束当前默认分支。
// - depth：嵌套默认分支深度。
// - path：当前字段身份，用于受保护错误定位。
// 返回：有限语法节点；转义内容保持字面值，未闭合与动态 key 返回 Expression。
func (e *evaluator) sequence(source string, position *int, nested bool, depth int, path string) ([]expressionToken, error) {
	if depth > e.resolver.options.Limits.Depth {
		return nil, &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	var tokens []expressionToken
	var literal strings.Builder
	appendToken := func(token expressionToken) error {
		if e.report.Tokens >= e.resolver.options.Limits.Tokens {
			return &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		e.report.Tokens++
		tokens = append(tokens, token)
		return nil
	}
	for *position < len(source) {
		if err := e.ctx.Err(); err != nil {
			return nil, err
		}
		rest := source[*position:]
		if nested && rest[0] == '}' {
			break
		}
		if strings.HasPrefix(rest, "$${") {
			start := *position + 1
			*position += 3
			balance := 1
			for *position < len(source) && balance > 0 {
				// 转义片段不会执行键正文；选择器内的大括号不能提前结束转义并暴露后续占位符。
				if source[*position] == '[' && *position+1 < len(source) && source[*position+1] == '"' {
					if end, found := configQuotedPathEnd(source, *position, e.resolver.options.Limits.StringBytes); found {
						*position = end
						continue
					}
				}
				if strings.HasPrefix(source[*position:], "${") {
					balance++
					*position += 2
				} else {
					if source[*position] == '}' {
						balance--
					}
					*position++
				}
				if balance > e.resolver.options.Limits.Depth {
					return nil, &ConfigError{
						kind: Limit,
						path: path,
					}
				}
			}
			if balance != 0 {
				return nil, &ConfigError{
					kind: Expression,
					path: path,
				}
			}
			literal.WriteString(source[start:*position])
		} else if strings.HasPrefix(rest, "${") {
			if literal.Len() > 0 {
				if err := appendToken(expressionToken{literal: literal.String()}); err != nil {
					return nil, err
				}
				literal.Reset()
			}
			start := *position
			*position += 2
			keyStart := *position
			for *position < len(source) && source[*position] != ':' && source[*position] != '}' {
				if *position-keyStart > 4096 {
					return nil, &ConfigError{
						kind: Expression,
						path: path,
					}
				}
				// 静态选择器中的冒号和右大括号是名称正文，完整校验后才恢复外层默认分支语法。
				if source[*position] == '[' && *position+1 < len(source) && source[*position+1] == '"' {
					_, end, err := quotedConfigPathKey(source, *position)
					if err != nil {
						return nil, &ConfigError{
							kind: Expression,
							path: path,
						}
					}
					*position = end
					continue
				}
				if source[*position] == '$' || source[*position] == '{' {
					return nil, &ConfigError{
						kind: Expression,
						path: path,
					}
				}
				*position++
			}
			key := strings.TrimSpace(source[keyStart:*position])
			referencePath, err := parsePath(key)
			if err != nil {
				return nil, &ConfigError{
					kind: err.(*ConfigError).kind,
					path: path,
				}
			}
			reference := &referenceToken{
				key:  key,
				path: referencePath,
			}
			if *position < len(source) && source[*position] == ':' {
				*position++
				reference.hasFallback = true
				reference.fallback, err = e.sequence(source, position, true, depth+1, path)
				if err != nil {
					return nil, err
				}
			}
			if *position >= len(source) || source[*position] != '}' {
				return nil, &ConfigError{
					kind: Expression,
					path: path,
				}
			}
			*position++
			if e.resolver.options.PreserveUnresolved {
				reference.raw = source[start:*position]
			}
			if err := appendToken(expressionToken{reference: reference}); err != nil {
				return nil, err
			}
		} else {
			literal.WriteByte(source[*position])
			*position++
		}
	}
	if literal.Len() > 0 {
		if err := appendToken(expressionToken{literal: literal.String()}); err != nil {
			return nil, err
		}
	}
	return tokens, nil
}

// node 业务作用：按字段身份求值和缓存标量，复用结果但不重新解释已保护文本。
// 参数说明：
// - path：冻结树中的确切节点身份。
// 返回：完整节点；依赖环、访问或栈预算超限时拒绝整个候选。
func (e *evaluator) node(path string) (any, error) {
	if err := e.ctx.Err(); err != nil {
		return nil, err
	}
	l := e.resolver.options.Limits
	if e.report.Visits >= l.Visits || len(e.active) > l.Depth {
		return nil, &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	e.report.Visits++
	if cached, exists := e.cache[path]; exists {
		if text, ok := cached.(string); ok {
			if err := e.charge(len(text), path); err != nil {
				return nil, err
			}
		}
		return cached, nil
	}
	if e.active[path] {
		return nil, &ConfigError{
			kind: Cycle,
			path: path,
		}
	}
	e.active[path] = true
	defer delete(e.active, path)
	protected := e.resolver.protects(path)
	var result any
	switch current := e.nodes[path].(type) {
	case map[string]any:
		keys := make([]string, 0, len(current))
		for key := range current {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		output := make(map[string]any, len(current))
		for _, key := range keys {
			value, err := e.node(fieldPath(path, key))
			if err != nil {
				return nil, err
			}
			output[key] = value
		}
		result = output
	case []any:
		output := make([]any, len(current))
		for index := range current {
			value, err := e.node(path + "[" + strconv.Itoa(index) + "]")
			if err != nil {
				return nil, err
			}
			output[index] = value
		}
		result = output
	case string:
		// 子路径提示不能撤销全局禁用、环境字面量身份或宿主追加的整个子树保护。
		if protected || e.resolver.options.DisablePlaceholders || e.literal(path) || e.resolver.hint(path) == LiteralHint {
			if err := e.charge(len(current), path); err != nil {
				return nil, err
			}
			result = current
		} else {
			position := 0
			tokens, err := e.sequence(current, &position, false, 0, path)
			if err != nil {
				return nil, err
			}
			result, err = e.tokens(tokens, path)
			if err != nil {
				return nil, err
			}
		}
	default:
		result = current
	}
	// 受保护子树保留原生类型，JSON和标量提示同样不能重新解释其内容。
	if !protected {
		var err error
		result, err = e.applyHint(result, path)
		if err != nil {
			return nil, err
		}
	}
	// JSON 提示可产生容器；不缓存可变容器，每次请求都重新构造并计入本轮预算。
	switch result.(type) {
	case map[string]any, []any:
	default:
		e.cache[path] = result
	}
	return result, nil
}

// literal 业务作用：按确切路径祖先保护环境输入，不能把覆盖值中的文本提升为表达式权限。
// 参数说明：
// - path：已校验字段或数组节点的规范化路径。
// 返回：当前节点位于环境覆盖根内时为 true，不把名称前缀相似的兄弟字段误判为子树。
func (e *evaluator) literal(path string) bool {
	for {
		if _, exists := e.literals[path]; exists {
			return true
		}
		if path == "" {
			return false
		}
		path = parentConfigPath(path)
	}
}

// tokens 业务作用：保留整值标量引用类型，内嵌引用只能形成有限文本。
// 参数说明：
// - tokens：结构已完整验证的语法节点。
// - path：当前字段身份。
// 返回：标量或字符串；拼接不能突破单文本限额。
func (e *evaluator) tokens(tokens []expressionToken, path string) (any, error) {
	if len(tokens) == 1 && tokens[0].reference != nil {
		return e.reference(tokens[0].reference, path)
	}
	var output strings.Builder
	for _, token := range tokens {
		text := token.literal
		if token.reference != nil {
			value, err := e.reference(token.reference, path)
			if err != nil {
				return nil, err
			}
			text, err = scalarText(value)
			if err != nil {
				return nil, &ConfigError{
					kind: Binding,
					path: path,
				}
			}
			if _, isString := value.(string); !isString {
				if err := e.charge(len(text), path); err != nil {
					return nil, err
				}
			}
		} else if err := e.charge(len(text), path); err != nil {
			return nil, err
		}
		if len(text) > e.resolver.options.Limits.StringBytes-output.Len() {
			return nil, &ConfigError{
				kind: Limit,
				path: path,
			}
		}
		output.WriteString(text)
	}
	return output.String(), nil
}

// reference 业务作用：按确切树路径、原样环境、规范化环境和默认值顺序裁决，未采用分支不访问依赖。
// 参数说明：
// - reference：已验证的固定引用。
// - path：当前字段身份，自引用只跳过树候选。
// 返回：标量值或固定错误；容器与 null 命中不自动回退，环境和保护文本不再次执行。
func (e *evaluator) reference(reference *referenceToken, path string) (any, error) {
	if reference.path != path {
		if value, found := e.nodes[reference.path]; found {
			switch value.(type) {
			case nil, map[string]any, []any:
				// 明确存在的不可绑定值不能被环境或默认值掩盖。
				return nil, &ConfigError{
					kind: Binding,
					path: path,
				}
			}
			if recordAccess(e.dependencies, path, reference.path) {
				e.report.Dependencies++
			}
			resolved, err := e.node(reference.path)
			if err != nil {
				return nil, err
			}
			// 字段提示可能把原始文本转为 null 或容器，仍须守住标量引用边界。
			switch resolved.(type) {
			case nil, map[string]any, []any:
				return nil, &ConfigError{
					kind: Binding,
					path: path,
				}
			}
			return resolved, nil
		}
	}
	if !e.resolver.options.DisableEnvironment {
		for _, key := range []string{
			reference.key,
			relaxedEnvironmentKey(reference.key),
		} {
			value, found, err := e.resolver.environment.lookup(key)
			if err != nil {
				return nil, &ConfigError{
					kind: err.(*ConfigError).kind,
					path: path,
				}
			}
			if found {
				if err := e.charge(len(value), path); err != nil {
					return nil, err
				}
				if recordAccess(e.environment, path, key) {
					e.report.EnvironmentAccesses++
				}
				return value, nil
			}
		}
	}
	if reference.hasFallback {
		return e.tokens(reference.fallback, path)
	}
	if e.resolver.options.PreserveUnresolved {
		if err := e.charge(len(reference.raw), path); err != nil {
			return nil, err
		}
		return reference.raw, nil
	}
	return nil, &ConfigError{
		kind: Unresolved,
		path: path,
	}
}

// charge 业务作用：在复制、拼接或缓存命中文本之前计费实际展开量。
// 参数说明：
// - amount：本次新增的文本字节数。
// - path：当前字段身份。
// 返回：预算内成功；超限不继续分配候选文本。
func (e *evaluator) charge(amount int, path string) error {
	l := e.resolver.options.Limits
	if amount > l.StringBytes || amount > l.ExpandedBytes-e.report.ExpandedBytes {
		return &ConfigError{
			kind: Limit,
			path: path,
		}
	}
	e.report.ExpandedBytes += amount
	return nil
}

// relaxedEnvironmentKey 业务作用：支持配置路径向既定环境名称映射，不改变非 ASCII 字符。
// 参数说明：
// - key：原始引用键。
// 返回：点号/连字符变为下划线、ASCII 小写转大写的候选。
func relaxedEnvironmentKey(key string) string {
	value := []byte(key)
	for index, character := range value {
		switch {
		case character == '.' || character == '-':
			value[index] = '_'
		case character >= 'a' && character <= 'z':
			value[index] = character - 'a' + 'A'
		}
	}
	return string(value)
}

// recordAccess 业务作用：为实际采用的字段或环境命中记录去重解释，不记录未用默认分支。
// 参数说明：
// - target：本次候选独立的访问关系表。
// - path：使用该依赖的字段身份。
// - dependency：实际命中的确切名称或规范化路径。
// 返回：首次出现为 true，重复关系不增加计数；规模受语法和访问预算约束。
func recordAccess(target map[string]map[string]struct{}, path, dependency string) bool {
	if target[path] == nil {
		target[path] = make(map[string]struct{})
	}
	if _, exists := target[path][dependency]; exists {
		return false
	}
	target[path][dependency] = struct{}{}
	return true
}
