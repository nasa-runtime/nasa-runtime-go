package namapper_core

import (
	"errors"
	"strings"
	"unicode/utf8"
)

const MaxSQLTrimAffixBytes = 1024
const MaxSQLTrimOverrides = 16
const MaxSQLTrimTokenBytes = 64

var ErrSQLTrimInvalid = errors.New("namapper: invalid SQL trim declaration")
var ErrSQLTrimCapacity = errors.New("namapper: SQL trim declaration capacity exceeded")
var ErrSQLTrimUnsupported = errors.New("namapper: ambiguous SQL trim boundary")

type SQLTrimConfig struct {
	Prefix          string
	Suffix          string
	PrefixOverrides []string
	SuffixOverrides []string
}

type SQLTrim struct {
	state *sqlTrimState
}

type sqlTrimState struct {
	prefix          string
	suffix          string
	prefixOverrides []string
	suffixOverrides []string
}

// NewSQLTrim 业务作用：冻结动态SQL的受信前后缀和有界裁剪词，避免请求或候选改动改变SQL组合权限。
// 参数说明：
// - config：前后缀各最多MaxSQLTrimAffixBytes，裁剪词每侧最多MaxSQLTrimOverrides且为普通ASCII词或逗号。
// 返回：不可变组合策略；非法文本、空裁剪词、歧义空白或超限拒绝，不访问数据库或解析动态模板。
func NewSQLTrim(config SQLTrimConfig) (*SQLTrim, error) {
	if len(config.Prefix) > MaxSQLTrimAffixBytes || len(config.Suffix) > MaxSQLTrimAffixBytes {
		return nil, ErrSQLTrimCapacity
	}
	if !utf8.ValidString(config.Prefix) || !utf8.ValidString(config.Suffix) || strings.IndexByte(config.Prefix, 0) >= 0 || strings.IndexByte(config.Suffix, 0) >= 0 {
		return nil, ErrSQLTrimInvalid
	}
	prefix, suffix := trimSQLSpace(config.Prefix), trimSQLSpace(config.Suffix)
	if strings.TrimSpace(prefix) != prefix || strings.TrimSpace(suffix) != suffix {
		return nil, ErrSQLTrimUnsupported
	}
	leading, err := freezeTrimTokens(config.PrefixOverrides)
	if err != nil {
		return nil, err
	}
	trailing, err := freezeTrimTokens(config.SuffixOverrides)
	if err != nil {
		return nil, err
	}
	return &SQLTrim{state: &sqlTrimState{
		prefix:          strings.Clone(prefix),
		suffix:          strings.Clone(suffix),
		prefixOverrides: leading,
		suffixOverrides: trailing,
	}}, nil
}

// freezeTrimTokens 业务作用：保留裁剪词的明确优先顺序，只允许受限词或逗号参与边界删除。
// 参数说明：
// - tokens：调用期间不变的候选词，每侧最多16项，每项原文本最多64字节。
// 返回：独立词副本；空、非普通词或超限拒绝，不扩大为任意字面量替换。
func freezeTrimTokens(tokens []string) ([]string, error) {
	if len(tokens) > MaxSQLTrimOverrides {
		return nil, ErrSQLTrimCapacity
	}
	result := make([]string, len(tokens))
	for i, token := range tokens {
		if len(token) > MaxSQLTrimTokenBytes {
			return nil, ErrSQLTrimCapacity
		}
		token = trimSQLSpace(token)
		if token != "," && !orderIdentifier(token, MaxSQLTrimTokenBytes) {
			return nil, ErrSQLTrimInvalid
		}
		result[i] = strings.Clone(token)
	}
	return result, nil
}

// Apply 业务作用：按PostgreSQL引用规则裁剪有界结构化片段，保留绑定身份供最终查询统一分配参数序号。
// 参数说明：
// - nodes：已选择的动态节点；调用期间不得修改，遵守普通SQL节点和展开总预算。
// 返回：非空片段为冻结节点和true；空或裁空为有效空文本和false；任一拒绝没有部分SQL或绑定序号。
func (t *SQLTrim) Apply(nodes []SQLNode) (SQLNode, bool, error) {
	return t.apply(nodes, sqlPostgres)
}

// ApplyMySQL 业务作用：按MySQL的明确引用子集裁剪动态片段，保持反引号标识符与结构化绑定的原始语义。
// 参数说明：
// - nodes：已选择的MySQL动态节点，不得混入PostgreSQL冻结片段；调用期间不得修改。
// 返回：非空为冻结MySQL片段及true；空或裁空为有效空文本及false；引用、容量或方言不成立时拒绝。
func (t *SQLTrim) ApplyMySQL(nodes []SQLNode) (SQLNode, bool, error) {
	return t.apply(nodes, sqlMySQL)
}

// ApplySQLite 业务作用：按SQLite引用语义裁剪动态条件或赋值片段，保留反斜线、块注释及私有绑定身份。
// 参数说明：
// - nodes：已选择的SQLite基础节点或同方言冻结片段，调用期间不得修改。
// 返回：非空为冻结SQLite片段及true；空或裁空为有效空文本及false；引用、边界或全局32766参数预算不成立时拒绝。
func (t *SQLTrim) ApplySQLite(nodes []SQLNode) (SQLNode, bool, error) {
	return t.apply(nodes, sqlSQLite)
}

// apply 业务作用：在同一方言下完成正文、裁剪与前后缀的逐阶段复验，防止组合后改变绑定位置或引用对象。
// 参数说明：
// - nodes：固定动态节点，片段必须与目标方言一致。
// - dialect：固定引用方言，决定词法、占位符总预算及冻结片段的身份。
// 返回：带方言身份的冻结节点及是否非空；失败没有部分输出，不执行SQL。
func (t *SQLTrim) apply(nodes []SQLNode, dialect sqlDialect) (SQLNode, bool, error) {
	if t == nil || t.state == nil {
		return SQLNode{}, false, ErrSQLTrimInvalid
	}
	raw, maximum, binds, err := expandSQLNodesWithDialect(nodes, true, dialect)
	if err != nil {
		return SQLNode{}, false, err
	}
	normalize := normalizePostgres
	if dialect == sqlMySQL {
		normalize = normalizeMySQL
	} else if dialect == sqlSQLite {
		normalize = normalizeSQLite
	}
	body, count, err := normalize(raw, maximum, true)
	if err != nil {
		return SQLNode{}, false, err
	}
	if count != binds {
		return SQLNode{}, false, ErrSQLInvalid
	}
	body = trimSQLSpace(body)
	// Unicode空白在SQL中可能仍是标识符材料，不能按普通字符串空白静默删掉并改变引用对象。
	if strings.TrimSpace(body) != body {
		return SQLNode{}, false, ErrSQLTrimUnsupported
	}
	for _, token := range t.state.prefixOverrides {
		matched, err := trimTokenMatch(body, token, true)
		if err != nil {
			return SQLNode{}, false, err
		}
		if matched {
			body = trimSQLSpace(body[len(token):])
			break
		}
	}
	for _, token := range t.state.suffixOverrides {
		matched, err := trimTokenMatch(body, token, false)
		if err != nil {
			return SQLNode{}, false, err
		}
		if matched {
			body = trimSQLSpace(body[:len(body)-len(token)])
			break
		}
	}
	// 删词后新暴露的边缘仍遵守同一规则，不能因裁剪过程切换到会改写对象名称的空白语义。
	if strings.TrimSpace(body) != body {
		return SQLNode{}, false, ErrSQLTrimUnsupported
	}
	if body == "" {
		node, _ := SQLText("")
		return node, false, nil
	}
	// 局部片段不固化占位符文本；内部绑定标记必须继续受最终查询的全局顺序、方言和词法门禁监督。
	size, _, err := sqlExpansionSizeWithDialect([]SQLNode{{
		kind:    sqlFragment,
		text:    body,
		count:   binds,
		dialect: dialect,
	}}, false, dialect)
	if err != nil {
		return SQLNode{}, false, err
	}
	if t.state.prefix != "" {
		size += len(t.state.prefix) + 1
	}
	if t.state.suffix != "" {
		size += len(t.state.suffix) + 1
	}
	if size > MaxSQLBytes {
		return SQLNode{}, false, ErrSQLCapacity
	}
	var combined strings.Builder
	combined.Grow(size)
	if t.state.prefix != "" {
		combined.WriteString(t.state.prefix)
		combined.WriteByte(' ')
	}
	combined.WriteString(body)
	if t.state.suffix != "" {
		combined.WriteByte(' ')
		combined.WriteString(t.state.suffix)
	}
	// 前后缀也不能把参数吞进引号、注释或标识符，发布内部节点前再次核对完整组合的绑定位置。
	frozen, actual, err := normalize(combined.String(), size, true)
	if err != nil {
		return SQLNode{}, false, err
	}
	if actual != binds || frozen == "" {
		return SQLNode{}, false, ErrSQLInvalid
	}
	return SQLNode{
		kind:    sqlFragment,
		text:    frozen,
		count:   actual,
		dialect: dialect,
	}, true, nil
}

// trimTokenMatch 业务作用：只在明确词边界匹配一个裁剪词，拒绝把美元或Unicode标识符的一部分删除。
// 参数说明：
// - body：已规范化且有界的内部SQL片段。
// - token：已冻结的ASCII词或逗号。
// - leading：true裁剪头部，false裁剪尾部。
// 返回：ASCII大小写无关且具有完整边界时true；歧义标识符边界返回稳定拒绝。
func trimTokenMatch(body, token string, leading bool) (bool, error) {
	if len(body) < len(token) {
		return false, nil
	}
	start := 0
	if !leading {
		start = len(body) - len(token)
	}
	for i := 0; i < len(token); i++ {
		a, b := body[start+i], token[i]
		if a >= 'A' && a <= 'Z' {
			a += 'a' - 'A'
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if a != b {
			return false, nil
		}
	}
	if len(body) == len(token) {
		return true, nil
	}
	if token == "," {
		// 逗号是完整分隔符，不依赖相邻值是否为数字或标识符；它不能套用关键字的词边界规则。
		return true, nil
	}
	boundary := body[len(token)]
	if !leading {
		boundary = body[start-1]
	}
	// 美元和Unicode字节可以延续同一标识符，不能把它们当作可删除关键字的分隔证据。
	if boundary == '$' || boundary >= 128 {
		return false, ErrSQLTrimUnsupported
	}
	return !sqlIdentifierByte(boundary), nil
}

// trimSQLSpace 业务作用：只移除SQL规范化使用的ASCII外部空白，避免Unicode标识符被改写为其它字段。
// 参数说明：
// - value：已受文本或节点预算限制的片段。
// 返回：仅裁剪ASCII空白后的借用视图，不修改内部字面量或分配业务材料副本。
func trimSQLSpace(value string) string {
	return strings.Trim(value, " \t\n\r\f")
}

// String 业务作用：默认组合策略诊断不展开SQL前后缀和裁剪材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (t SQLTrim) String() string {
	return "namapper_core.SQLTrim"
}

// GoString 业务作用：详细格式化同样保护动态SQL的静态组合材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (t SQLTrim) GoString() string {
	return t.String()
}
