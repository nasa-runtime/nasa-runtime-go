package naml

import (
	"context"
)

// checkTOMLSyntax 业务作用：在后端构造表达式语法树前约束词法规模和括号嵌套，避免只在完整 AST 后限流。
// 参数说明：
// - ctx：每个词法单元和长片段扫描期间检查取消。
// - body：已验证 UTF-8 的来源，不修改其字节。
// - limits：Tokens 限制单元数，Depth 限制候选之外最多两层表头括号包装。
// 返回：词法单元数量；这里只做有界预检，完整 TOML 合法性仍由解析器与表语义裁决。
func checkTOMLSyntax(ctx context.Context, body []byte, limits Limits) (int, error) {
	position, tokens, depth := 0, 0, 0
	for position < len(body) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		character := body[position]
		if character == ' ' || character == '\t' || character == '\r' || character == '\n' {
			position++
			continue
		}
		if character == '#' {
			for position < len(body) && body[position] != '\n' {
				if position%4096 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				position++
			}
			continue
		}
		if tokens >= limits.Tokens {
			return 0, &ConfigError{kind: Limit}
		}
		tokens++
		switch character {
		case '\'', '"':
			end, err := skipTOMLString(ctx, body, position)
			if err != nil {
				return 0, err
			}
			position = end
		case '[', '{':
			depth++
			if depth > limits.Depth+2 {
				return 0, &ConfigError{kind: Limit}
			}
			position++
		case ']', '}':
			depth--
			if depth < 0 {
				return 0, &ConfigError{kind: Format}
			}
			position++
		case ',', '=', '.':
			position++
		default:
			for position < len(body) && !tomlBoundary(body[position]) {
				if position%4096 == 0 {
					if err := ctx.Err(); err != nil {
						return 0, err
					}
				}
				position++
			}
		}
	}
	if depth != 0 {
		return 0, &ConfigError{kind: Format}
	}
	return tokens, nil
}

// tomlBoundary 业务作用：划分有界预检单元，不把字符串或注释内部的符号当作结构。
// 参数说明：
// - character：当前来源字节。
// 返回：空白、引用、注释或结构分隔字节为 true。
func tomlBoundary(character byte) bool {
	switch character {
	case ' ', '\t', '\r', '\n', '#', '\'', '"', '[', ']', '{', '}', ',', '=', '.':
		return true
	default:
		return false
	}
}

// skipTOMLString 业务作用：跳过完整引用片段，防止字面括号和注释符改变预检预算语义。
// 参数说明：
// - ctx：长片段的取消与期限。
// - body：完整来源，不对转义执行值转换。
// - start：单引号或双引号的起始位置。
// 返回：结束引用之后的位置；未闭合或普通字符串跨行返回 Format。
func skipTOMLString(ctx context.Context, body []byte, start int) (int, error) {
	quote := body[start]
	multiline := start+2 < len(body) && body[start+1] == quote && body[start+2] == quote
	position := start + 1
	if multiline {
		position += 2
	}
	checked := position
	for position < len(body) {
		if position-checked >= 4096 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			checked = position
		}
		if quote == '"' && body[position] == '\\' {
			position += 2
			continue
		}
		if body[position] == quote {
			if !multiline {
				return position + 1, nil
			}
			if position+2 < len(body) && body[position+1] == quote && body[position+2] == quote {
				position += 3
				// 结束三引号前允许一个或两个同类引号作为内容，整体仍是一个词法单元。
				for extra := 0; extra < 2 && position < len(body) && body[position] == quote; extra++ {
					position++
				}
				return position, nil
			}
		}
		if !multiline && (body[position] == '\n' || body[position] == '\r') {
			return 0, &ConfigError{kind: Format}
		}
		position++
	}
	return 0, &ConfigError{kind: Format}
}
