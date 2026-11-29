package search

import (
	"math"
	"strings"
	"unicode"
)

// query.go —— 类型化查询 AST + renderer（对照 Rust search/query.rs）。
//
// 红线（对照 Rust）：
//   · 查询构造成【类型化 AST】，由 renderer 生成 FT.SEARCH 查询串——字段名/类型在
//     Render(meta) 时校验（不存在的别名、Tag 字段配 Between 等在发命令前报错）；
//   · Tag 值转义 RediSearch 特殊字符（防注入/语法破坏）；
//   · 仅 AND 组合（OR 走 FT.AGGREGATE 表达式级）；
//   · 只有显式 Raw 允许可信调用方传原始表达式（注入防护边界明示）。
//
// 仅构造搜索查询，不执行 Redis I/O。

// ─────────────────────────── 条件枚举 ───────────────────────────

// numOp 是数值开区间/比较算子（对照 Rust NumOp）。
type numOp int

const (
	opGt  numOp = iota // > v：FT `[(v +inf]`、JSONPath `@.f>v`
	opGte              // >= v：FT `[v +inf]`、JSONPath `@.f>=v`
	opLt               // < v：FT `[-inf (v]`、JSONPath `@.f<v`
	opLte              // <= v：FT `[-inf v]`、JSONPath `@.f<=v`
	opEq               // == v：FT `[v v]`、JSONPath `@.f==v`
)

// condKind 区分单条查询条件的种类（对照 Rust Cond 各变体）。
type condKind int

const (
	condTagEq condKind = iota
	condTagIn
	condNumBetween
	condNumCmp
	condTextMatch
	condTextPrefix
	condTextSuffix
	condTextContains
	condTextFuzzy
	condTextPhrase
	condGeoWithin
	condRaw
)

// GeoUnit 是地理半径单位（对照 Rust GeoUnit）。
type GeoUnit int

const (
	GeoM GeoUnit = iota
	GeoKm
	GeoMi
	GeoFt
)

func (u GeoUnit) str() string {
	switch u {
	case GeoM:
		return "m"
	case GeoKm:
		return "km"
	case GeoMi:
		return "mi"
	case GeoFt:
		return "ft"
	default:
		return "m"
	}
}

// cond 是单条查询条件（类型化；与字段类型的匹配在 Render 时强校验）。
// Go 无带数据的枚举，用单 struct + kind 承载所有变体的字段（按 kind 取用对应子集）。
type cond struct {
	kind   condKind
	field  string
	value  string   // TagEq / Raw(=expr) / TextMatch / TextPrefix / TextSuffix / TextContains / TextFuzzy(term) / TextPhrase
	values []string // TagIn
	min    float64  // NumBetween / GeoWithin(lon)
	max    float64  // NumBetween / GeoWithin(lat)
	op     numOp    // NumCmp
	num    float64  // NumCmp(value) / GeoWithin(radius)
	dist   uint8    // TextFuzzy
	unit   GeoUnit  // GeoWithin
}

// Query 是查询（AND 组合 + 单字段排序 + 分页；对照 Rust Query）。
// 链式方法返回独立的查询值，同一个查询可以派生多个分支。
type Query struct {
	conds         []cond
	sortField     string
	sortDesc      bool
	hasSort       bool
	offset        int
	limit         int
	limitExplicit bool // 区分“默认 10”与“业务真要分页”（对照 Rust limit_explicit）
}

// NewQuery 构造一个空查询（默认 LIMIT 0 10，未显式分页）。
func NewQuery() Query {
	return Query{limit: 10}
}

// TagEq 追加 TAG 精确匹配。
//
// 业务作用：限定文档的标签值。
// 参数说明:
//   - field：查询字段别名。
//   - value：需要匹配的标签原值。
//
// 返回：返回含精确匹配的查询分支，渲染时校验字段和字面量。
func (q Query) TagEq(field, value string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTagEq,
		field: field,
		value: value,
	})
	return q
}

// TagIn 追加 TAG 候选匹配。
//
// 业务作用：将选择范围限定为一组冻结的标签值。
// 参数说明:
//   - field：查询字段别名。
//   - values：允许匹配的标签原值。
//
// 返回：返回含候选条件的查询分支，空候选在渲染时表示无匹配。
func (q Query) TagIn(field string, values []string) Query {
	cp := append([]string(nil), values...)
	q.conds = appendSearchOptions(q.conds, cond{
		kind:   condTagIn,
		field:  field,
		values: cp,
	})
	return q
}

// Between 追加数值闭区间。
//
// 业务作用：将数值字段限制在两个含端点的边界之间。
// 参数说明:
//   - field：数值字段别名。
//   - min：匹配下限。
//   - max：匹配上限。
//
// 返回：返回含区间条件的查询分支，非法边界在渲染时返回错误。
func (q Query) Between(field string, min, max float64) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condNumBetween,
		field: field,
		min:   min,
		max:   max,
	})
	return q
}

// numCmp 把单点数值条件加入独立的查询分支。
//
// 业务作用：统一各比较入口的条件存储规则。
// 参数说明:
//   - field：数值字段别名。
//   - op：选定的比较运算。
//   - value：比较阈值。
//
// 返回：返回含所选比较条件的查询分支。
func (q Query) numCmp(field string, op numOp, value float64) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condNumCmp,
		field: field,
		op:    op,
		num:   value,
	})
	return q
}

// Gt / Gte / Lt / Lte / NumEq 数值比较（开区间 ±inf sentinel，对照 Rust gt/gte/lt/lte/num_eq）。
func (q Query) Gt(field string, value float64) Query  { return q.numCmp(field, opGt, value) }
func (q Query) Gte(field string, value float64) Query { return q.numCmp(field, opGte, value) }
func (q Query) Lt(field string, value float64) Query  { return q.numCmp(field, opLt, value) }
func (q Query) Lte(field string, value float64) Query { return q.numCmp(field, opLte, value) }
func (q Query) NumEq(field string, value float64) Query {
	return q.numCmp(field, opEq, value)
}

// TextMatch 追加全文匹配。
//
// 业务作用：按 Search 字段的文本语义限定文档范围。
// 参数说明:
//   - field：全文字段别名。
//   - text：需匹配的文本。
//
// 返回：返回含全文条件的查询分支。
func (q Query) TextMatch(field, text string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTextMatch,
		field: field,
		value: text,
	})
	return q
}

// TextPrefix 追加全文前缀匹配。
//
// 业务作用：选择包含指定词项前缀的文档。
// 参数说明:
//   - field：全文字段别名。
//   - prefix：词项前缀。
//
// 返回：返回含前缀条件的查询分支。
func (q Query) TextPrefix(field, prefix string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTextPrefix,
		field: field,
		value: prefix,
	})
	return q
}

// TextSuffix 追加全文后缀匹配。
//
// 业务作用：选择包含指定词项后缀的文档，要求字段具有 WITHSUFFIXTRIE。
// 参数说明:
//   - field：全文字段别名。
//   - suffix：词项后缀。
//
// 返回：返回含后缀条件的查询分支，渲染时核对索引能力。
func (q Query) TextSuffix(field, suffix string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTextSuffix,
		field: field,
		value: suffix,
	})
	return q
}

// TextContains 追加全文中缀匹配。
//
// 业务作用：选择词项包含指定片段的文档，要求字段具有 WITHSUFFIXTRIE。
// 参数说明:
//   - field：全文字段别名。
//   - infix：需要匹配的词项片段。
//
// 返回：返回含中缀条件的查询分支，渲染时核对索引能力。
func (q Query) TextContains(field, infix string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTextContains,
		field: field,
		value: infix,
	})
	return q
}

// TextFuzzy 追加全文模糊匹配。
//
// 业务作用：按允许的编辑距离匹配一个词项。
// 参数说明:
//   - field：全文字段别名。
//   - term：用于比较的词项。
//   - distance：请求的 Levenshtein 距离。
//
// 返回：返回含模糊条件的查询分支，渲染时将距离限制在 1 至 3。
func (q Query) TextFuzzy(field, term string, distance uint8) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTextFuzzy,
		field: field,
		value: term,
		dist:  distance,
	})
	return q
}

// TextPhrase 追加有序短语匹配。
//
// 业务作用：根据词序约束全文查询。
// 参数说明:
//   - field：全文字段别名。
//   - phrase：需要匹配的短语。
//
// 返回：返回含短语条件的查询分支。
func (q Query) TextPhrase(field, phrase string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condTextPhrase,
		field: field,
		value: phrase,
	})
	return q
}

// GeoWithin 追加圆形地理范围。
//
// 业务作用：将文档限制在给定坐标和半径内。
// 参数说明:
//   - field：地理字段别名。
//   - lon：圆心经度。
//   - lat：圆心纬度。
//   - radius：搜索半径。
//   - unit：半径单位。
//
// 返回：返回含地理条件的查询分支，渲染时校验坐标和范围。
func (q Query) GeoWithin(field string, lon, lat, radius float64, unit GeoUnit) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condGeoWithin,
		field: field,
		min:   lon,
		max:   lat,
		num:   radius,
		unit:  unit,
	})
	return q
}

// Raw 追加由调用者构造的 Search 表达式。
//
// 业务作用：在类型化条件无法描述时允许可信调用者使用原始语法。
// 参数说明:
//   - expr：由可信调用者验证的完整表达式。
//
// 返回：返回含原始表达式的查询分支，Search 渲染保留原表达式内容。
func (q Query) Raw(expr string) Query {
	q.conds = appendSearchOptions(q.conds, cond{
		kind:  condRaw,
		value: expr,
	})
	return q
}

// appendSearchOptions 为查询或聚合的派生分支追加条件。
//
// 业务作用：保护共享模板中已有条件的次序与范围。
// 参数说明:
//   - existing：原模板中的条件。
//   - additions：仅当前分支新增的条件。
//
// 返回：返回追加后的条件序列。追加内容时分配独立存储，原模板和已派生分支保持原条件。
func appendSearchOptions[T any](existing []T, additions ...T) []T {
	// 限制容量，防止分支借用共享切片的余量并覆盖其它分支的选择条件。
	return append(existing[:len(existing):len(existing)], additions...)
}

// SortDesc / SortAsc 单字段排序（FT.SEARCH 原生只支持单字段；多字段 = FT.AGGREGATE）。
func (q Query) SortDesc(field string) Query {
	q.sortField, q.sortDesc, q.hasSort = field, true, true
	return q
}

func (q Query) SortAsc(field string) Query {
	q.sortField, q.sortDesc, q.hasSort = field, false, true
	return q
}

// Limit 设置分页（标记 limitExplicit）。
func (q Query) Limit(offset, limit int) Query {
	q.offset, q.limit, q.limitExplicit = offset, limit, true
	return q
}

// IsLimitExplicit 报告调用方是否显式设置过 limit（FindKeys 据此决定默认 LIMIT 0 1000000）。
func (q Query) IsLimitExplicit() bool { return q.limitExplicit }

// EffectiveOffset / EffectiveLimit 有效分页值。
func (q Query) EffectiveOffset() int { return q.offset }
func (q Query) EffectiveLimit() int  { return q.limit }

// ─────────────────────────── FT 查询串渲染 ───────────────────────────

// Render 渲染 FT 查询串（字段/类型强校验；meta 是唯一事实源）。
// **返回空串 "" = MATCH_NONE 哨兵**（对照 Rust）：某 TEXT 条件值转义后为纯空白（纯标点/空串，
// 如 `+++`/`...`）——无任何可匹配 token，整条 AND query 匹配空集。此时绝不发 `@field:(   )`
// （FT 语法错误）；调用方（Find/Count/Aggregate）见 "" 直接返回空结果/0，不打 FT.SEARCH。
// 真·无条件用 `*`（见下），与 "" 区分。
func (q Query) Render(meta *DocMeta) (string, error) {
	if len(q.conds) == 0 {
		return "*", nil // 全量（配 limit 用）
	}
	parts := make([]string, 0, len(q.conds))
	for i := range q.conds {
		c := &q.conds[i]
		switch c.kind {
		case condTagEq:
			f, err := requireField(meta, c.field, "TagEq")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindTag, "Tag"); err != nil {
				return "", err
			}
			parts = append(parts, "@"+f.AliasOrName()+":{"+escapeTag(c.value)+"}")
		case condTagIn:
			f, err := requireField(meta, c.field, "TagIn")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindTag, "Tag"); err != nil {
				return "", err
			}
			alts := make([]string, len(c.values))
			for j, v := range c.values {
				alts[j] = escapeTag(v)
			}
			parts = append(parts, "@"+f.AliasOrName()+":{"+strings.Join(alts, "|")+"}")
		case condNumBetween:
			f, err := requireField(meta, c.field, "NumBetween")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindNumeric, "Numeric"); err != nil {
				return "", err
			}
			// 对照 Rust：拒绝 NaN/Infinity 与 min>max（NaN 渲染成 "NaN" 破坏区间语法；min>max 空区间静默错配）。
			if !isFinite(c.min) || !isFinite(c.max) {
				return "", configErr("NumBetween 字段 %q 的 min/max 必须有限（min=%v, max=%v）", c.field, c.min, c.max)
			}
			if c.min > c.max {
				return "", configErr("NumBetween 字段 %q min(%v) > max(%v)，空区间", c.field, c.min, c.max)
			}
			parts = append(parts, "@"+f.AliasOrName()+":["+formatFloat(c.min)+" "+formatFloat(c.max)+"]")
		case condNumCmp:
			f, err := requireField(meta, c.field, "NumCmp")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindNumeric, "Numeric"); err != nil {
				return "", err
			}
			if !isFinite(c.num) {
				return "", configErr("NumCmp 字段 %q 的值必须有限（value=%v）", c.field, c.num)
			}
			// FT NUMERIC：`(` 前缀 = 开区间；`±inf` sentinel（对照 Rust `[(X +inf]` 等）。
			v := formatFloat(c.num)
			var rng string
			switch c.op {
			case opGt:
				rng = "[(" + v + " +inf]"
			case opGte:
				rng = "[" + v + " +inf]"
			case opLt:
				rng = "[-inf (" + v + "]"
			case opLte:
				rng = "[-inf " + v + "]"
			case opEq:
				rng = "[" + v + " " + v + "]"
			}
			parts = append(parts, "@"+f.AliasOrName()+":"+rng)
		case condTextMatch:
			f, err := requireField(meta, c.field, "TextMatch")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindText, "Text"); err != nil {
				return "", err
			}
			esc := escapeText(c.value)
			if strings.TrimSpace(esc) == "" {
				return "", nil // MATCH_NONE 哨兵
			}
			parts = append(parts, "@"+f.AliasOrName()+":("+esc+")")
		case condTextPrefix:
			f, err := requireField(meta, c.field, "TextPrefix")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindText, "Text"); err != nil {
				return "", err
			}
			esc := escapeText(c.value)
			if strings.TrimSpace(esc) == "" {
				return "", nil
			}
			parts = append(parts, "@"+f.AliasOrName()+":("+esc+"*)")
		case condTextSuffix:
			f, err := requireField(meta, c.field, "TextSuffix")
			if err != nil {
				return "", err
			}
			if err := requireSuffixTrie(f, "TextSuffix"); err != nil {
				return "", err
			}
			esc := escapeText(c.value)
			if strings.TrimSpace(esc) == "" {
				return "", nil
			}
			parts = append(parts, "@"+f.AliasOrName()+":(*"+esc+")")
		case condTextContains:
			f, err := requireField(meta, c.field, "TextContains")
			if err != nil {
				return "", err
			}
			if err := requireSuffixTrie(f, "TextContains"); err != nil {
				return "", err
			}
			esc := escapeText(c.value)
			if strings.TrimSpace(esc) == "" {
				return "", nil
			}
			parts = append(parts, "@"+f.AliasOrName()+":(*"+esc+"*)")
		case condTextFuzzy:
			f, err := requireField(meta, c.field, "TextFuzzy")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindText, "Text"); err != nil {
				return "", err
			}
			esc := escapeText(c.value)
			if strings.TrimSpace(esc) == "" {
				return "", nil
			}
			// RediSearch fuzzy：每侧 `%` 个数 = LD 距离（1..=3，clamp）。
			d := c.dist
			if d < 1 {
				d = 1
			} else if d > 3 {
				d = 3
			}
			pct := strings.Repeat("%", int(d))
			parts = append(parts, "@"+f.AliasOrName()+":("+pct+esc+pct+")")
		case condTextPhrase:
			f, err := requireField(meta, c.field, "TextPhrase")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindText, "Text"); err != nil {
				return "", err
			}
			// 短语：引号包裹，内部仅转义 `"`/`\`（空格作词分隔保留，使引擎按词序匹配）。
			var b strings.Builder
			for _, ch := range c.value {
				switch ch {
				case '"':
					b.WriteString(`\"`)
				case '\\':
					b.WriteString(`\\`)
				default:
					b.WriteRune(ch)
				}
			}
			parts = append(parts, "@"+f.AliasOrName()+":(\""+b.String()+"\")")
		case condGeoWithin:
			f, err := requireField(meta, c.field, "GeoWithin")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindGeo, "Geo"); err != nil {
				return "", err
			}
			lon, lat, radius := c.min, c.max, c.num
			if !isFinite(lon) || !isFinite(lat) || !isFinite(radius) || radius < 0 {
				return "", configErr("GeoWithin 字段 %q：lon/lat/radius 必须有限且 radius≥0", c.field)
			}
			parts = append(parts, "@"+f.AliasOrName()+":["+formatFloat(lon)+" "+formatFloat(lat)+" "+formatFloat(radius)+" "+c.unit.str()+"]")
		case condRaw:
			parts = append(parts, "("+c.value+")")
		}
	}
	return strings.Join(parts, " "), nil // FT.SEARCH 空格 = AND
}

// RenderArgs 渲染排序/分页参数（actuator 组命令用；sortable 校验在此；对照 Rust render_args）。
func (q Query) RenderArgs(meta *DocMeta) ([]string, error) {
	var args []string
	if q.hasSort {
		f, err := requireField(meta, q.sortField, "sort")
		if err != nil {
			return nil, err
		}
		if !f.Ftype.Sortable {
			return nil, configErr("字段 %q 未声明 SORTABLE，不能排序（metadata 构建期约束）", q.sortField)
		}
		dir := "ASC"
		if q.sortDesc {
			dir = "DESC"
		}
		args = append(args, "SORTBY", f.AliasOrName(), dir)
	}
	args = append(args, "LIMIT", itoa(q.offset), itoa(q.limit))
	return args, nil
}

// RenderJSONPathFilter 为 RedisJSON 数组生成类型化选择条件。
//
// 业务作用：按实际存储字段限定查询、计数和删除范围。查询别名用于查找字段声明。
// 参数说明:
//   - meta：保存字段名、类型、别名与可选存储路径的文档元数据。
//
// 返回：成功返回 JSONPath；无条件时选择全部子文档，空 TAG 候选不选择文档。不支持的条件、排序、分页、字段或路径返回配置错误。
// 数值条件沿用 RedisJSON 的浮点比较，精确大整数身份应使用按 ID 入口。
func (q Query) RenderJSONPathFilter(meta *DocMeta) (string, error) {
	if q.hasSort {
		return "", configErr("ARRAY 模式不支持 sort（子文档级排序 RedisJSON 不支持；需排序用 TypeJSON）")
	}
	if q.limitExplicit {
		return "", configErr("ARRAY 模式不支持分页（子文档级 limit 不支持；需分页用 TypeJSON 或业务层补救）")
	}
	if len(q.conds) == 0 {
		return "$[*]", nil
	}
	parts := make([]string, 0, len(q.conds))
	for i := range q.conds {
		c := &q.conds[i]
		switch c.kind {
		case condTagEq:
			f, err := requireField(meta, c.field, "TagEq")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindTag, "Tag"); err != nil {
				return "", err
			}
			reference, err := arrayFieldPath(f)
			if err != nil {
				return "", err
			}
			lit, err := jsonPathLiteral(c.value)
			if err != nil {
				return "", err
			}
			parts = append(parts, reference+"=="+lit)
		case condTagIn:
			f, err := requireField(meta, c.field, "TagIn")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindTag, "Tag"); err != nil {
				return "", err
			}
			// 空候选必须生成有效的空路径，避免条件删除落到全组选择。
			if len(c.values) == 0 {
				return "$[0:0]", nil
			}
			reference, err := arrayFieldPath(f)
			if err != nil {
				return "", err
			}
			alts := make([]string, len(c.values))
			for j, v := range c.values {
				lit, err := jsonPathLiteral(v)
				if err != nil {
					return "", err
				}
				alts[j] = reference + "==" + lit
			}
			parts = append(parts, "("+strings.Join(alts, " || ")+")")
		case condNumBetween:
			f, err := requireField(meta, c.field, "NumBetween")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindNumeric, "Numeric"); err != nil {
				return "", err
			}
			if !isFinite(c.min) || !isFinite(c.max) {
				return "", configErr("JSONPath 数值必须有限（NaN/Infinity 非法）")
			}
			if c.min > c.max {
				return "", configErr("NumBetween 字段 %q min(%v) > max(%v)，空区间", c.field, c.min, c.max)
			}
			reference, err := arrayFieldPath(f)
			if err != nil {
				return "", err
			}
			parts = append(parts, "("+reference+">="+formatFloat(c.min)+" && "+reference+"<="+formatFloat(c.max)+")")
		case condNumCmp:
			f, err := requireField(meta, c.field, "NumCmp")
			if err != nil {
				return "", err
			}
			if err := requireType(f, f.Ftype.Kind == KindNumeric, "Numeric"); err != nil {
				return "", err
			}
			if !isFinite(c.num) {
				return "", configErr("JSONPath 数值必须有限（NaN/Infinity 非法）")
			}
			reference, err := arrayFieldPath(f)
			if err != nil {
				return "", err
			}
			v := formatFloat(c.num)
			var p string
			switch c.op {
			case opGt:
				p = "(" + reference + ">" + v + ")"
			case opGte:
				p = "(" + reference + ">=" + v + ")"
			case opLt:
				p = "(" + reference + "<" + v + ")"
			case opLte:
				p = "(" + reference + "<=" + v + ")"
			case opEq:
				p = "(" + reference + "==" + v + ")"
			}
			parts = append(parts, p)
		case condTextMatch, condTextPrefix, condTextSuffix, condTextContains, condTextFuzzy, condTextPhrase, condGeoWithin:
			return "", configErr("ARRAY 模式不支持 TEXT/GEO 查询（TextMatch/Prefix/Suffix/Contains/Fuzzy/Phrase/GeoWithin 是 FT 引擎语义，JSONPath 无对应）")
		case condRaw:
			return "", configErr("ARRAY 模式不支持 Raw（FT 语法不能注入 JSONPath）")
		}
	}
	return "$[?(" + strings.Join(parts, " && ") + ")]", nil
}

// arrayFieldPath 把字段声明转换成单个子文档内的成员引用。
//
// 业务作用：以存储字段名或显式单值路径确定过滤范围，防止查询条件选中未授权的成员。
// 参数说明:
//   - field：由查询别名定位的字段定义。
//
// 返回：成功返回以 @ 开头的相对路径，无法表达为单个属性或下标链时返回配置错误。
func arrayFieldPath(field *FieldMeta) (string, error) {
	if field.JSONPath == "" {
		property, err := arrayPathProperty(field.Name)
		if err != nil {
			return "", err
		}
		return "@" + property, nil
	}
	invalid := configErr("ARRAY 字段 json_path 仅支持从 $ 开始的单值属性或数组下标路径")
	path := field.JSONPath
	// 显式路径只能从本子文档的根选择单个值，递归、多值或过滤表达式可能扩大删除范围。
	if len(path) < 2 || path[0] != '$' || strings.IndexFunc(path, func(ch rune) bool {
		return ch < ' '
	}) >= 0 {
		return "", invalid
	}
	var result strings.Builder
	result.WriteByte('@')
	rest := path[1:]
	for rest != "" {
		switch rest[0] {
		case '.':
			rest = rest[1:]
			if strings.HasPrefix(rest, "[") {
				continue
			}
			end := strings.IndexFunc(rest, func(ch rune) bool {
				return !unicode.IsLetter(ch) && !unicode.IsNumber(ch) && !strings.ContainsRune("-_`~+#%$^/:", ch)
			})
			if end < 0 {
				end = len(rest)
			}
			if end == 0 {
				return "", invalid
			}
			property, err := arrayPathProperty(rest[:end])
			if err != nil {
				return "", err
			}
			result.WriteString(property)
			rest = rest[end:]
		case '[':
			segment, tail, ok := arrayBracketPath(rest[1:])
			if !ok {
				return "", invalid
			}
			result.WriteString(segment)
			rest = tail
		default:
			return "", invalid
		}
	}
	return result.String(), nil
}

// arrayBracketPath 解析一个括号属性或数组下标。
//
// 业务作用：只接受单值选择器，拒绝可能改变过滤范围的多值和不明确的转义。
// 参数说明:
//   - rest：开括号之后仍未解析的路径。
//
// 返回：成功返回规范选择器、剩余文本和 true，语法或数值无效时返回 false。
func arrayBracketPath(rest string) (string, string, bool) {
	if rest == "" {
		return "", "", false
	}
	quote := rest[0]
	if quote == '\'' || quote == '"' {
		var name strings.Builder
		for i := 1; i < len(rest); i++ {
			ch := rest[i]
			if ch == quote {
				if i+1 >= len(rest) || rest[i+1] != ']' {
					return "", "", false
				}
				property, err := arrayPathProperty(name.String())
				return property, rest[i+2:], err == nil
			}
			if ch == '\\' {
				i++
				if i >= len(rest) || (rest[i] != quote && rest[i] != '\\') {
					return "", "", false
				}
				ch = rest[i]
			}
			name.WriteByte(ch)
		}
		return "", "", false
	}
	raw, tail, ok := strings.Cut(rest, "]")
	digits := strings.TrimPrefix(raw, "-")
	if !ok || digits == "" || (len(digits) > 1 && digits[0] == '0') ||
		strings.IndexFunc(digits, func(ch rune) bool {
			return ch < '0' || ch > '9'
		}) >= 0 {
		return "", "", false
	}
	index, err := parseInt64(raw)
	if err != nil {
		return "", "", false
	}
	return "[" + intToString(index) + "]", tail, true
}

// arrayPathProperty 把完整的 JSON 属性名表达为单个路径选择器。
//
// 业务作用：保留属性名中的点号和引号，防止把它们解释为额外的路径段。
// 参数说明:
//   - name：对象内实际存储的属性名。
//
// 返回：成功返回转义后的括号选择器，控制字符无法安全表达时返回配置错误。
func arrayPathProperty(name string) (string, error) {
	for _, ch := range name {
		if ch < ' ' {
			return "", configErr("ARRAY JSONPath 属性名不能含控制字符")
		}
	}
	escaped := strings.ReplaceAll(name, "\\", "\\\\")
	escaped = strings.ReplaceAll(escaped, "\"", "\\\"")
	return "[\"" + escaped + "\"]", nil
}

// ─────────────────────────── 校验 helper ───────────────────────────

func requireField(meta *DocMeta, alias, ctx string) (*FieldMeta, error) {
	f := meta.fieldByAlias(alias)
	if f == nil {
		avail := make([]string, len(meta.Fields))
		for i := range meta.Fields {
			avail[i] = meta.Fields[i].AliasOrName()
		}
		return nil, configErr("%s: 字段 %q 不在 DocMeta（可用: %v）", ctx, alias, avail)
	}
	return f, nil
}

func requireType(f *FieldMeta, ok bool, want string) error {
	if !ok {
		return configErr("字段 %q 类型与条件不符（需要 %s）", f.AliasOrName(), want)
	}
	return nil
}

// requireSuffixTrie 后缀/中缀查询要求字段是 Text/Tag 且建索引时开了 WITHSUFFIXTRIE
// （否则引擎扫不出结果，静默空），提前 fail-fast（对照 Rust require_suffix_trie）。
func requireSuffixTrie(f *FieldMeta, ctx string) error {
	ok := (f.Ftype.Kind == KindText || f.Ftype.Kind == KindTag) && f.Ftype.WithSuffixTrie
	if !ok {
		return configErr("%s: 字段 %q 需 Text/Tag 且建索引时 WITHSUFFIXTRIE", ctx, f.AliasOrName())
	}
	return nil
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func itoa(n int) string {
	// 小整数频繁，避免引 strconv 到调用点；直接走标准格式。
	return strings.TrimSpace(formatInt(n))
}

func formatInt(n int) string {
	return intToString(int64(n))
}

// ─────────────────────────── 转义 ───────────────────────────

// escapeTag Tag 值转义（对照 Rust escape_tag）：
// 白名单 `[A-Za-z0-9_]` + CJK 表意 U+4E00..U+9FA5 原样保留，其余一切（标点、空格、反斜杠、
// 控制字符、假名/韩文/emoji 等非 ASCII）一律 `\` 前缀。与 Java escapeQueryChars 白名单对齐——
// 多保留会让跨语言同库 tag 查询因转义形态不同而分叉。
func escapeTag(v string) string {
	var b strings.Builder
	b.Grow(len(v) + 4)
	for _, ch := range v {
		keep := isASCIIAlphanumeric(ch) || ch == '_' || (ch >= 0x4E00 && ch <= 0x9FA5)
		if !keep {
			b.WriteByte('\\')
		}
		b.WriteRune(ch)
	}
	return b.String()
}

// escapeText TEXT 字面量“转义”（对照 Rust escape_text）：
// **标点/结构符一律转成空格，而非反斜杠转义**——RediSearch 默认分词把标点当分隔符剥离
// （`(beta)`→token `beta`），若反斜杠转义查字面 token 在倒排里不存在 → 静默漏匹配。转空格既对齐
// “标点=词边界”默认分词语义，又防注入（空格不构成查询算子）。保留 `[A-Za-z0-9_]` + CJK + 空格。
func escapeText(v string) string {
	var b strings.Builder
	b.Grow(len(v))
	for _, ch := range v {
		keep := ch == ' ' || isASCIIAlphanumeric(ch) || ch == '_' || (ch >= 0x4E00 && ch <= 0x9FA5)
		if keep {
			b.WriteRune(ch)
		} else {
			b.WriteByte(' ')
		}
	}
	return b.String()
}

func isASCIIAlphanumeric(ch rune) bool {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
}

// jsonPathLiteral JSONPath 字符串字面量：**按内容选包裹引号**（对照 Rust json_path_literal）。
// RedisJSON JSONPath 不处理包裹引号内的 `\` 转义，只能选一个值里不出现的引号包裹：
//   - 值不含 `'` → 单引号（默认）；
//   - 含 `'` 不含 `"` → 双引号；
//   - 两者都含 → 无法表达 → fail-fast（引导改 FT 索引模式或避免该值）；
//
// 控制字符（<0x20）会让 parser 报错且无法转义嵌入 → 一并 fail-fast。
func jsonPathLiteral(s string) (string, error) {
	for _, ch := range s {
		if ch < 0x20 {
			return "", configErr("ARRAY JSONPath 值含控制字符 U+%04X，无法在 JSONPath 引号字面量中表达（改用 FT 索引模式）", ch)
		}
	}
	hasSingle := strings.ContainsRune(s, '\'')
	hasDouble := strings.ContainsRune(s, '"')
	switch {
	case hasSingle && hasDouble:
		return "", configErr("ARRAY JSONPath 值同时含 ' 和 \"：RedisJSON 不认引号内 `\\` 转义，无法用引号字面量表达——改 FT 索引模式或避免该值")
	case hasSingle:
		return "\"" + s + "\"", nil // 含单引号 → 双引号包裹
	default:
		return "'" + s + "'", nil // 否则单引号
	}
}
