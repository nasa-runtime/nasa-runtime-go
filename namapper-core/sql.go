package namapper_core

import (
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"
)

const MaxSQLNodes = 16384
const MaxSQLBytes = 1 << 20
const MaxSQLBinds = 65535

var ErrSQLInvalid = errors.New("namapper: invalid SQL node declaration")
var ErrSQLCapacity = errors.New("namapper: SQL rendering capacity exceeded")
var ErrSQLScope = errors.New("namapper: SQL bind outside executable text")
var ErrSQLUnsupported = errors.New("namapper: unsupported SQL text structure")
var ErrSQLTextBinding = errors.New("namapper: SQL text contains positional bind")

type sqlNodeKind uint8

type sqlDialect uint8

const (
	sqlPostgres sqlDialect = iota
	sqlMySQL
	sqlSQLite
)

const (
	sqlText sqlNodeKind = iota + 1
	sqlBind
	sqlBindList
	sqlFragment
)

type SQLNode struct {
	kind    sqlNodeKind
	text    string
	count   int
	dialect sqlDialect
}

// SQLText 业务作用：冻结受信的静态SQL片段，避免将值或未批准标识符隐式当作参数渲染。
// 参数说明：
// - text：不含业务占位符的UTF8片段，最多MaxSQLBytes且无NUL；片段本身不授予SQL执行权限。
// 返回：不可变文本节点或稳定拒绝；不插值、不执行SQL，空片段允许供动态分支组合。
func SQLText(text string) (SQLNode, error) {
	if len(text) > MaxSQLBytes {
		return SQLNode{}, ErrSQLCapacity
	}
	if !utf8.ValidString(text) || strings.IndexByte(text, 0) >= 0 {
		return SQLNode{}, ErrSQLInvalid
	}
	return SQLNode{
		kind: sqlText,
		text: strings.Clone(text),
	}, nil
}

// SQLBind 业务作用：声明一个由最终节点顺序分配序号的prepared参数，不接收或展开业务值。
// 参数说明: 无。
// 返回：一个标量绑定节点，实际值须由adapter按同一顺序独立绑定。
func SQLBind() SQLNode {
	return SQLNode{
		kind:  sqlBind,
		count: 1,
	}
}

// SQLBindList 业务作用：声明一个非空参数列表，防止空列表隐式变成无条件或非法查询。
// 参数说明：
// - count：1至MaxSQLBinds的列表元素数，不包含括号。
// 返回：以逗号连接的独立绑定声明；非法或超限拒绝，不读取元素值。
func SQLBindList(count int) (SQLNode, error) {
	if count <= 0 {
		return SQLNode{}, ErrSQLInvalid
	}
	if count > MaxSQLBinds {
		return SQLNode{}, ErrSQLCapacity
	}
	return SQLNode{
		kind:  sqlBindList,
		count: count,
	}, nil
}

// RenderPostgres 业务作用：按已选择的结构化节点分配PostgreSQL参数序号，统一SQL与参数的顺序来源。
// 参数说明：
// - nodes：调用期间不得修改的文本、标量和非空列表节点，最多MaxSQLNodes项。
// 返回：规范化文本与实际绑定数；容量、歧义文本或非执行位置绑定拒绝，不交付半成品，不执行SQL。
func RenderPostgres(nodes []SQLNode) (string, int, error) {
	raw, maximum, binds, err := expandSQLNodes(nodes, false)
	if err != nil {
		return "", 0, err
	}
	sql, count, err := normalizePostgres(raw, maximum, false)
	if err != nil {
		return "", 0, err
	}
	if sql == "" || count != binds {
		return "", 0, ErrSQLInvalid
	}
	return sql, count, nil
}

// sqlExpansionSizeWithDialect 业务作用：按目标方言核实真实展开预算及片段身份，问号形式相同也不能跨引用语义复用。
// 参数说明：
// - nodes：本次固定节点顺序，不得并发修改。
// - allowEmpty：动态片段可为空，最终查询仍须非空。
// - dialect：固定PostgreSQL、MySQL或SQLite，决定占位符大小、总参数上限及片段身份。
// 返回：展开字节数和绑定数；节点、计数或容量不成立时拒绝，不分配正文。
func sqlExpansionSizeWithDialect(nodes []SQLNode, allowEmpty bool, dialect sqlDialect) (int, int, error) {
	if len(nodes) == 0 && !allowEmpty {
		return 0, 0, ErrSQLInvalid
	}
	if len(nodes) > MaxSQLNodes {
		return 0, 0, ErrSQLCapacity
	}
	question := dialect != sqlPostgres
	limit := MaxSQLBinds
	if dialect == sqlSQLite {
		limit = MaxSQLiteBinds
	}
	bytes, binds := 0, 0
	for _, node := range nodes {
		switch node.kind {
		case sqlText:
			bytes += len(node.text)
		case sqlFragment:
			// 片段已经按原方言解释过引用，禁止切换方言后再把改写的对象名当成原始受信文本。
			if node.dialect != dialect {
				return 0, 0, ErrSQLInvalid
			}
			if len(node.text) > MaxSQLBytes || node.count < 0 || node.count > limit-binds {
				return 0, 0, ErrSQLCapacity
			}
			if strings.Count(node.text, "\x00") != node.count {
				return 0, 0, ErrSQLInvalid
			}
			bytes += len(node.text) - node.count
			for i := 0; i < node.count; i++ {
				binds++
				bytes++
				if !question {
					bytes += len(strconv.Itoa(binds))
				}
			}
		case sqlBind, sqlBindList:
			if node.count <= 0 || node.count > limit-binds {
				return 0, 0, ErrSQLCapacity
			}
			for i := 0; i < node.count; i++ {
				binds++
				bytes++
				if !question {
					bytes += len(strconv.Itoa(binds))
				}
				if i > 0 {
					bytes++
				}
			}
		default:
			return 0, 0, ErrSQLInvalid
		}
		if bytes > MaxSQLBytes {
			return 0, 0, ErrSQLCapacity
		}
	}
	return bytes, binds, nil
}

// expandSQLNodes 业务作用：全部预算通过后把结构化绑定转为内部标记，保留动态片段在最终查询中的统一编号来源。
// 参数说明：
// - nodes：原始标量、列表、受信文本或已经冻结的内部片段。
// - allowEmpty：动态片段可为空；最终查询不开放该例外。
// 返回：有界内部文本、完整展开上限与绑定数；拒绝时没有部分输出，不向宿主交付内部标记。
func expandSQLNodes(nodes []SQLNode, allowEmpty bool) (string, int, int, error) {
	return expandSQLNodesWithDialect(nodes, allowEmpty, sqlPostgres)
}

// expandSQLNodesWithDialect 业务作用：将通过目标方言总预算的节点转为内部绑定材料，保持同一展开路径中的绑定顺序。
// 参数说明：
// - nodes：受信文本、标量、列表或已冻结片段，调用期间不得修改。
// - allowEmpty：动态片段可为空，最终查询不开放该例外。
// - dialect：固定引用方言，同时决定参数样式、总预算及冻结片段的兼容范围。
// 返回：有界内部文本、实际展开上限与绑定数；拒绝时没有部分输出。
func expandSQLNodesWithDialect(nodes []SQLNode, allowEmpty bool, dialect sqlDialect) (string, int, int, error) {
	bytes, binds, err := sqlExpansionSizeWithDialect(nodes, allowEmpty, dialect)
	if err != nil {
		return "", 0, 0, err
	}
	// 全部节点和展开总量先通过，才分配输出；内部NUL仅表示结构化bind，文本构造已经禁止该字节。
	var raw strings.Builder
	raw.Grow(bytes)
	for _, node := range nodes {
		if node.kind == sqlText || node.kind == sqlFragment {
			raw.WriteString(node.text)
			continue
		}
		for i := 0; i < node.count; i++ {
			if i > 0 {
				raw.WriteByte(',')
			}
			raw.WriteByte(0)
		}
	}
	return raw.String(), bytes, binds, nil
}

// normalizePostgres 业务作用：保持字面量、引用标识符与完整块注释内容，收紧不能安全规范化的SQL结构。
// 参数说明：
// - raw：已通过总量门禁的受信片段与内部NUL绑定标记。
// - maximum：规范化前展开文本的已核定最大字节数。
// - preserveBinds：动态片段保留内部标记，最终渲染才分配美元序号。
// 返回：外部ASCII空白及逗号间隔规范化后的文本；绑定进入引号或注释、未知引用或未闭合结构拒绝。
func normalizePostgres(raw string, maximum int, preserveBinds bool) (string, int, error) {
	out := make([]byte, 0, maximum)
	state := byte(0)
	escapedString := false
	afterLiteral := false
	pending := false
	binds := 0
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if state != 0 {
			// 标量值只能成为真正的prepared参数，不能被引号或注释吞掉后仍计入参数数量。
			if c == 0 {
				return "", 0, ErrSQLScope
			}
			out = append(out, c)
			if state == 'b' {
				if c == '/' && i+1 < len(raw) && raw[i+1] == '*' {
					return "", 0, ErrSQLUnsupported
				}
				if c == '*' && i+1 < len(raw) && raw[i+1] == '/' {
					i++
					out = append(out, '/')
					state = 0
				}
				continue
			}
			if c == '\\' && i+1 < len(raw) {
				if state != '\'' || !escapedString {
					return "", 0, ErrSQLUnsupported
				}
				i++
				if raw[i] == 0 {
					return "", 0, ErrSQLScope
				}
				out = append(out, raw[i])
			} else if c == state {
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
		if c == '-' && i+1 < len(raw) && raw[i+1] == '-' {
			return "", 0, ErrSQLUnsupported
		}
		if c == '$' {
			if i+1 < len(raw) && raw[i+1] >= '0' && raw[i+1] <= '9' {
				return "", 0, ErrSQLTextBinding
			}
			end := i + 1
			for end < len(raw) && ((raw[end] >= 'a' && raw[end] <= 'z') || (raw[end] >= 'A' && raw[end] <= 'Z') || (raw[end] >= '0' && raw[end] <= '9') || raw[end] == '_') {
				end++
			}
			if end < len(raw) && raw[end] == '$' {
				return "", 0, ErrSQLUnsupported
			}
		}
		if c == '/' && i+1 < len(raw) && raw[i+1] == '*' {
			if pending && len(out) > 0 {
				out = append(out, ' ')
			}
			pending = false
			out = append(out, '/', '*')
			state = 'b'
			i++
			continue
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
			// PostgreSQL相邻字符串是否连接依赖原换行，不能把该边界压成普通空格后继续执行。
			return "", 0, ErrSQLUnsupported
		}
		afterLiteral = false
		if pending && len(out) > 0 && out[len(out)-1] != '(' && out[len(out)-1] != ',' && c != ')' {
			out = append(out, ' ')
		}
		pending = false
		if c == 0 {
			// 标识符中的美元序号不是prepared参数；两侧必须保留真实词法边界，不能只核对节点计数。
			if (i > 0 && (sqlIdentifierByte(raw[i-1]) || raw[i-1] == 0)) || (i+1 < len(raw) && (sqlIdentifierByte(raw[i+1]) || raw[i+1] == 0)) {
				return "", 0, ErrSQLScope
			}
			binds++
			if preserveBinds {
				out = append(out, 0)
			} else {
				out = append(out, '$')
				out = strconv.AppendInt(out, int64(binds), 10)
			}
			continue
		}
		if c == '\'' || c == '"' {
			state = c
			escapedString = c == '\'' && i > 0 && (raw[i-1] == 'e' || raw[i-1] == 'E') && (i == 1 || !sqlIdentifierByte(raw[i-2]))
		}
		out = append(out, c)
	}
	if state != 0 {
		return "", 0, ErrSQLUnsupported
	}
	return string(out), binds, nil
}

// sqlIdentifierByte 业务作用：识别可能把相邻占位符吞入标识符的字节，保持绑定节点的独立词法边界。
// 参数说明：
// - value：已验证UTF8文本中的单个字节，非ASCII字节按可能的标识符材料保守处理。
// 返回：字母、数字、下划线、美元符号或非ASCII字节为true，不解析或批准标识符内容。
func sqlIdentifierByte(value byte) bool {
	return value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '_' || value == '$' || value >= 128
}

// String 业务作用：默认节点诊断不展开原SQL、文本字面量或参数结构。
// 参数说明: 无。
// 返回：固定类型摘要。
func (n SQLNode) String() string {
	return "namapper_core.SQLNode"
}

// GoString 业务作用：详细格式化同样保护受信SQL正文。
// 参数说明: 无。
// 返回：固定类型摘要。
func (n SQLNode) GoString() string {
	return n.String()
}
