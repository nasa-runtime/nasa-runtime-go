package namapper_core

import "strings"

const MaxSQLiteBinds = 32766

// RenderSQLite 业务作用：按SQLite词法保持受信文本并从结构节点产生匿名参数，不让其它方言片段或手写参数改变绑定身份。
// 参数说明：
// - nodes：有序SQLText、SQLBind和非空SQLBindList，调用期间不得修改；不接受已经按其它方言冻结的动态片段。
// 返回：仅裁去首尾空白的完整SQL与真实绑定数；容量、词法或绑定位置不成立时拒绝，不执行SQL或交付部分文本。
func RenderSQLite(nodes []SQLNode) (string, int, error) {
	if len(nodes) > MaxSQLNodes {
		return "", 0, ErrSQLCapacity
	}
	for _, node := range nodes {
		if node.kind == sqlFragment {
			// 即使同为问号，MySQL片段也已按不同引用语义解释，不能借参数形式相同取得SQLite权限。
			return "", 0, ErrSQLInvalid
		}
	}
	_, binds, err := sqlExpansionSizeWithStyle(nodes, false, true)
	if err != nil {
		return "", 0, err
	}
	// SQLite实际变量上限先于正文展开，不能以共享方言更大的计数生成引擎无法接受的参数计划。
	if binds > MaxSQLiteBinds {
		return "", 0, ErrSQLCapacity
	}
	raw, maximum, _, err := expandSQLNodesWithStyle(nodes, false, true)
	if err != nil {
		return "", 0, err
	}
	sql, count, err := normalizeSQLite(raw, maximum)
	if err != nil {
		return "", 0, err
	}
	if sql == "" || count != binds {
		return "", 0, ErrSQLInvalid
	}
	return sql, count, nil
}

// normalizeSQLite 业务作用：保持SQLite引号、反斜线和块注释的原字节，禁止绑定被非执行文本吞掉或组成不同参数。
// 参数说明：
// - raw：已经通过总预算的受信文本与内部NUL绑定标记，不接受宿主直接提供内部标记。
// - maximum：完整展开字节上限，已在分配前核定。
// 返回：有界完整SQL及实际匿名绑定数；行注释、手写参数、未闭合引用和非执行位置的绑定固定拒绝。
func normalizeSQLite(raw string, maximum int) (string, int, error) {
	out := make([]byte, 0, maximum)
	state := byte(0)
	binds := 0
	for index := 0; index < len(raw); index++ {
		value := raw[index]
		if state != 0 {
			// 注释与引用不执行参数；结构节点落入其中必须拒绝，不能按声明数量继续绑定。
			if value == 0 {
				return "", 0, ErrSQLScope
			}
			out = append(out, value)
			if state == 'c' {
				if value == '*' && index+1 < len(raw) && raw[index+1] == '/' {
					out = append(out, '/')
					index++
					state = 0
				}
				continue
			}
			if value == state {
				if state != ']' && index+1 < len(raw) && raw[index+1] == state {
					out = append(out, state)
					index++
				} else {
					state = 0
				}
			}
			continue
		}
		if value == '-' && index+1 < len(raw) && raw[index+1] == '-' {
			return "", 0, ErrSQLUnsupported
		}
		if value == '?' || value == ':' || value == '@' || value == '$' {
			return "", 0, ErrSQLTextBinding
		}
		if value == '#' {
			return "", 0, ErrSQLUnsupported
		}
		if value == 0 {
			// 词法边界保证每个节点确实是独立匿名参数，不能与标识符、数字或相邻节点合成其它槽位。
			if index > 0 && (sqlIdentifierByte(raw[index-1]) || raw[index-1] == 0) || index+1 < len(raw) && (sqlIdentifierByte(raw[index+1]) || raw[index+1] == 0) {
				return "", 0, ErrSQLScope
			}
			out = append(out, '?')
			binds++
			continue
		}
		out = append(out, value)
		switch value {
		case '\'', '"', '`':
			state = value
		case '[':
			state = ']'
		case '/':
			if index+1 < len(raw) && raw[index+1] == '*' {
				out = append(out, '*')
				index++
				state = 'c'
			}
		}
	}
	if state != 0 {
		return "", 0, ErrSQLUnsupported
	}
	return strings.TrimSpace(string(out)), binds, nil
}
