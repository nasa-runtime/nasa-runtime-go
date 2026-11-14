package namapper_core

// RenderMySQL 业务作用：将结构化绑定按最终顺序渲染为MySQL问号参数，使文本与实际prepared参数数量保持同一来源。
// 参数说明：
// - nodes：调用期间不得修改的受信文本、标量、列表或冻结动态片段，最多MaxSQLNodes项。
// 返回：规范化SQL及绑定总数；非法引用、原始占位符、模式歧义或容量超限拒绝，不执行SQL或交付部分文本。
func RenderMySQL(nodes []SQLNode) (string, int, error) {
	raw, maximum, binds, err := expandSQLNodesWithDialect(nodes, false, sqlMySQL)
	if err != nil {
		return "", 0, err
	}
	sql, actual, err := normalizeMySQL(raw, maximum, false)
	if err != nil {
		return "", 0, err
	}
	if sql == "" || actual != binds {
		return "", 0, ErrSQLInvalid
	}
	return sql, actual, nil
}

// normalizeMySQL 业务作用：在不猜测SQL模式的前提下保持字面量与反引号标识符内容，防止占位符被文本结构吞并。
// 参数说明：
// - raw：已通过容量门禁的受信文本与内部NUL绑定标记。
// - maximum：按单字节问号核定的完整展开上限。
// - preserveBinds：动态片段保留内部标记，最终渲染才发布问号。
// 返回：外部ASCII空白与逗号间隔规范化的SQL及真实绑定数；引用、注释、转义或绑定位置不成立时拒绝。
func normalizeMySQL(raw string, maximum int, preserveBinds bool) (string, int, error) {
	out := make([]byte, 0, maximum)
	state := byte(0)
	pending, afterLiteral := false, false
	binds := 0
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if state != 0 {
			// 引用中的问号只是文本，结构化绑定必须保持独立执行位置，不能被引用静默吞掉。
			if c == 0 {
				return "", 0, ErrSQLScope
			}
			if c == '\\' {
				return "", 0, ErrSQLUnsupported
			}
			out = append(out, c)
			if c == state {
				if i+1 < len(raw) && raw[i+1] == state {
					i++
					out = append(out, state)
				} else {
					afterLiteral = state == '\''
					state = 0
				}
			}
			continue
		}
		// 双引号、反斜杠及注释依赖SQL模式或可能执行隐藏正文，不能以普通文本压缩规则继续渲染。
		if c == '"' || c == '\\' || c == '#' || c == '-' && i+1 < len(raw) && raw[i+1] == '-' || c == '/' && i+1 < len(raw) && raw[i+1] == '*' {
			return "", 0, ErrSQLUnsupported
		}
		if c == '?' || c == '$' && i+1 < len(raw) && raw[i+1] >= '0' && raw[i+1] <= '9' {
			return "", 0, ErrSQLTextBinding
		}
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' {
			pending = true
			continue
		}
		if c == ',' {
			afterLiteral = false
			for len(out) > 0 && out[len(out)-1] == ' ' {
				out = out[:len(out)-1]
			}
			out = append(out, ',')
			pending = false
			continue
		}
		if afterLiteral && c == '\'' {
			return "", 0, ErrSQLUnsupported
		}
		afterLiteral = false
		if pending && len(out) > 0 && out[len(out)-1] != '(' && out[len(out)-1] != ',' && c != ')' {
			out = append(out, ' ')
		}
		pending = false
		if c == 0 {
			// 同一绑定序列必须对应真正的独立问号，禁止相邻标识符或绑定造成数量与执行语义分离。
			if i > 0 && (sqlIdentifierByte(raw[i-1]) || raw[i-1] == 0) || i+1 < len(raw) && (sqlIdentifierByte(raw[i+1]) || raw[i+1] == 0) {
				return "", 0, ErrSQLScope
			}
			binds++
			if preserveBinds {
				out = append(out, 0)
			} else {
				out = append(out, '?')
			}
			continue
		}
		if c == '\'' || c == '`' {
			state = c
		}
		out = append(out, c)
	}
	if state != 0 {
		return "", 0, ErrSQLUnsupported
	}
	return string(out), binds, nil
}
