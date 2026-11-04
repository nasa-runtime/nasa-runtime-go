package search

import "strings"

// aggregate.go —— FT.AGGREGATE 构建器（对照 Rust query.rs 的 Aggregate / Reducer）。
//
// GROUPBY / REDUCE / SORTBY / LIMIT + LOAD / APPLY / FILTER 最小能力面。与 Query 组合：
// Query 出过滤表达式，Aggregate 出聚合管道——actuator.Aggregate(ctx, &q, &agg)。
// 仅构造聚合查询，不执行 Redis I/O。

// reducerKind 区分 reducer 种类（对照 Rust Reducer 各变体）。
type reducerKind int

const (
	reduceCount reducerKind = iota
	reduceSum
	reduceAvg
	reduceMin
	reduceMax
	reduceCountDistinct
	reduceStdDev
	reduceToList
	reduceQuantile
	reduceFirstValue
)

// Reducer 是聚合 reducer（对照 Rust Reducer）。用构造函数生成，避免裸 struct 误用。
type Reducer struct {
	kind     reducerKind
	field    string  // 单字段 reducer 的 @field（Count 不用）
	quantile float64 // 仅 Quantile
}

// ReduceCount REDUCE COUNT 0。
func ReduceCount() Reducer { return Reducer{kind: reduceCount} }

// ReduceSum / Avg / Min / Max / CountDistinct / StdDev / ToList / FirstValue —— 单字段 reducer。
func ReduceSum(field string) Reducer { return Reducer{kind: reduceSum, field: field} }
func ReduceAvg(field string) Reducer { return Reducer{kind: reduceAvg, field: field} }
func ReduceMin(field string) Reducer { return Reducer{kind: reduceMin, field: field} }
func ReduceMax(field string) Reducer { return Reducer{kind: reduceMax, field: field} }
func ReduceCountDistinct(field string) Reducer {
	return Reducer{kind: reduceCountDistinct, field: field}
}
func ReduceStdDev(field string) Reducer     { return Reducer{kind: reduceStdDev, field: field} }
func ReduceToList(field string) Reducer     { return Reducer{kind: reduceToList, field: field} }
func ReduceFirstValue(field string) Reducer { return Reducer{kind: reduceFirstValue, field: field} }

// ReduceQuantile REDUCE QUANTILE 2 @field q（q∈[0,1]）。
func ReduceQuantile(field string, q float64) Reducer {
	return Reducer{kind: reduceQuantile, field: field, quantile: q}
}

type reducerSpec struct {
	r     Reducer
	alias string
}

// Aggregate 是 FT.AGGREGATE 构建器（对照 Rust Aggregate）。链式 API 返回值（非指针）。
type Aggregate struct {
	load     []string
	groupBy  []string
	reducers []reducerSpec
	applies  [][2]string // (表达式, 输出别名)
	filters  []string
	sortBy   []sortSpec
	hasLimit bool
	offset   int
	limit    int
}

type sortSpec struct {
	alias string
	desc  bool
}

// NewAggregate 构造空聚合管道。
func NewAggregate() Aggregate { return Aggregate{} }

// Load LOAD 字段：从文档加载字段进聚合管道（REDUCE 不引用、但 APPLY/FILTER/SORTBY 要用的原始字段）。
func (a Aggregate) Load(fields ...string) Aggregate {
	a.load = append(a.load, fields...)
	return a
}

// Apply APPLY：计算表达式并命名为输出列（如 Apply("@sum / @n", "avg")）。
// **表达式由可信调用方提供**（RediSearch 表达式语法，绕过转义；同 Raw 的信任边界）。
func (a Aggregate) Apply(expr, asAlias string) Aggregate {
	a.applies = append(a.applies, [2]string{expr, asAlias})
	return a
}

// Filter FILTER：按表达式过滤聚合行（如 Filter("@count > 10")）。**表达式由可信调用方提供**。
func (a Aggregate) Filter(expr string) Aggregate {
	a.filters = append(a.filters, expr)
	return a
}

// GroupBy GROUPBY 字段（meta 别名；render 时校验存在）。可多次调用。
func (a Aggregate) GroupBy(field string) Aggregate {
	a.groupBy = append(a.groupBy, field)
	return a
}

// Reduce REDUCE + 输出别名（结果行里的列名）。
func (a Aggregate) Reduce(r Reducer, asAlias string) Aggregate {
	a.reducers = append(a.reducers, reducerSpec{r: r, alias: asAlias})
	return a
}

// SortDesc / SortAsc 聚合结果排序（别名 = GROUPBY 字段 / reducer 输出 / APPLY 输出）。
// 可多次调用 = 多字段 SORTBY（按调用顺序 `@f1 DIR1 @f2 DIR2 ...`）。
func (a Aggregate) SortDesc(alias string) Aggregate {
	a.sortBy = append(a.sortBy, sortSpec{alias: alias, desc: true})
	return a
}

func (a Aggregate) SortAsc(alias string) Aggregate {
	a.sortBy = append(a.sortBy, sortSpec{alias: alias, desc: false})
	return a
}

// Limit 结果分页。
func (a Aggregate) Limit(offset, limit int) Aggregate {
	a.hasLimit, a.offset, a.limit = true, offset, limit
	return a
}

// RenderArgs 渲染 FT.AGGREGATE 的管道参数（index 与查询表达式由 actuator 拼前缀；对照 Rust render_args）。
// GROUPBY/REDUCE 引用的字段经 meta 校验（输出别名除外）。
func (a Aggregate) RenderArgs(meta *DocMeta) ([]string, error) {
	var args []string
	// LOAD 最先（把文档字段加载进管道）：`LOAD n @f1 @f2 ...`（字段经 meta 校验）。
	if len(a.load) > 0 {
		args = append(args, "LOAD", itoa(len(a.load)))
		for _, f := range a.load {
			fm, err := requireField(meta, f, "LOAD")
			if err != nil {
				return nil, err
			}
			args = append(args, "@"+fm.AliasOrName())
		}
	}
	// 有 reducers 但无 GROUPBY 字段时**必须发 `GROUPBY 0`（全局聚合）**——否则整块被跳过、
	// reducers 被静默丢弃（对照 Rust R-P1h）。`GROUPBY 0` = 对全集做一次聚合。
	if len(a.groupBy) > 0 || len(a.reducers) > 0 {
		args = append(args, "GROUPBY", itoa(len(a.groupBy)))
		for _, g := range a.groupBy {
			f, err := requireField(meta, g, "GROUPBY")
			if err != nil {
				return nil, err
			}
			args = append(args, "@"+f.AliasOrName())
		}
		for _, rs := range a.reducers {
			args = append(args, "REDUCE")
			switch rs.r.kind {
			case reduceCount:
				args = append(args, "COUNT", "0")
			case reduceQuantile:
				if rs.r.quantile < 0 || rs.r.quantile > 1 {
					return nil, configErr("QUANTILE q 必须 ∈ [0,1]，得到 %v", rs.r.quantile)
				}
				f, err := requireField(meta, rs.r.field, "REDUCE")
				if err != nil {
					return nil, err
				}
				args = append(args, "QUANTILE", "2", "@"+f.AliasOrName(), formatFloat(rs.r.quantile))
			default:
				kw, field := reducerKeyword(rs.r.kind), rs.r.field
				f, err := requireField(meta, field, "REDUCE")
				if err != nil {
					return nil, err
				}
				args = append(args, kw, "1", "@"+f.AliasOrName())
			}
			args = append(args, "AS", rs.alias)
		}
	}
	// APPLY（GROUPBY/REDUCE 后：可对 reducer 输出再计算）→ FILTER（对结果行过滤）。
	// 表达式由可信调用方提供（RediSearch 表达式语法），原样下发。
	for _, ap := range a.applies {
		expr, alias := ap[0], ap[1]
		if strings.TrimSpace(expr) == "" || strings.TrimSpace(alias) == "" {
			return nil, configErr("Aggregate APPLY 表达式/别名不能为空（expr=%q, alias=%q）", expr, alias)
		}
		args = append(args, "APPLY", expr, "AS", alias)
	}
	for _, expr := range a.filters {
		if strings.TrimSpace(expr) == "" {
			return nil, configErr("Aggregate FILTER 表达式不能为空")
		}
		args = append(args, "FILTER", expr)
	}
	if len(a.sortBy) > 0 {
		// 校验每个 sort alias ∈ {GROUPBY 输出列} ∪ {reducer 输出} ∪ {APPLY 输出} ∪ {LOAD 字段}——
		// 拼错的 alias 在部分 RediSearch 版本静默丢序，提前 Err 暴露（对照 Rust 第16轮 P2）。
		valid := make(map[string]struct{})
		for _, rs := range a.reducers {
			valid[rs.alias] = struct{}{}
		}
		for _, ap := range a.applies {
			valid[ap[1]] = struct{}{}
		}
		for _, g := range a.groupBy {
			f, err := requireField(meta, g, "SORTBY")
			if err != nil {
				return nil, err
			}
			valid[f.AliasOrName()] = struct{}{}
		}
		for _, l := range a.load {
			valid[l] = struct{}{}
		}
		args = append(args, "SORTBY", itoa(len(a.sortBy)*2))
		for _, s := range a.sortBy {
			if _, ok := valid[s.alias]; !ok {
				return nil, configErr("Aggregate SORTBY 别名 %q 不在 GROUPBY 输出列/reducer/APPLY/LOAD 中", s.alias)
			}
			dir := "ASC"
			if s.desc {
				dir = "DESC"
			}
			args = append(args, "@"+s.alias, dir)
		}
	}
	if a.hasLimit {
		args = append(args, "LIMIT", itoa(a.offset), itoa(a.limit))
	}
	return args, nil
}

func reducerKeyword(k reducerKind) string {
	switch k {
	case reduceSum:
		return "SUM"
	case reduceAvg:
		return "AVG"
	case reduceMin:
		return "MIN"
	case reduceMax:
		return "MAX"
	case reduceCountDistinct:
		return "COUNT_DISTINCT"
	case reduceStdDev:
		return "STDDEV"
	case reduceToList:
		return "TOLIST"
	case reduceFirstValue:
		return "FIRST_VALUE"
	default:
		return ""
	}
}
