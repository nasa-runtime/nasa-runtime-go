// Package search 提供 RediSearch 索引、RedisJSON 文档与数组操作。
//
// 文档元数据从结构体标签推导并按类型冻结。SearchActuator 使用 HASH 或 RedisJSON
// 文档及独立索引，JsonArrayOps 使用支持 JSONPath 过滤的 RedisJSON 数组。
// Query 和 Aggregate 在发送命令前根据文档字段声明构造条件。
package search

import (
	"fmt"
	"slices"
	"strings"
)

// ─────────────────────────── DataType（对照 Rust DataType 四态）───────────────────────────

// DataType 是存储形态（对照 Rust search::DataType）。
type DataType int

const (
	// TypeHash 扁平 HASH：field=列名；FT.CREATE ON HASH。
	TypeHash DataType = iota
	// TypeJSON RedisJSON 单文档：FT.CREATE ON JSON，字段经 `$.path AS alias` 映射。
	TypeJSON
	// TypeJSONArray JSON 数组：1 个 ARRAY key 装多个子文档（key = prefix + ArrayKey 值拼接）。
	// 不建 FT 索引，查询走 JSONPath filter（JsonArrayOps，见 array.go）。
	TypeJSONArray
	// TypeJSONArrayBucket JSON 数组分桶：同一组 array key 散到 N 个桶 key，
	// 桶 key 共享 `{body}` hash tag 锁同 slot，跨桶操作用 Lua 一次 RTT 扫全桶。
	TypeJSONArrayBucket
)

// IsArray 报告是否 ARRAY 系（JsonArrayOps 专属；SearchActuator 拒绝）。
func (d DataType) IsArray() bool {
	return d == TypeJSONArray || d == TypeJSONArrayBucket
}

func (d DataType) String() string {
	switch d {
	case TypeHash:
		return "Hash"
	case TypeJSON:
		return "Json"
	case TypeJSONArray:
		return "JsonArray"
	case TypeJSONArrayBucket:
		return "JsonArrayBucket"
	default:
		return "Unknown"
	}
}

// parseDataType 把 struct tag 里的 data_type 串解析为 DataType（默认 hash）。
func parseDataType(s string) (DataType, error) {
	switch s {
	case "", "hash":
		return TypeHash, nil
	case "json":
		return TypeJSON, nil
	case "json_array":
		return TypeJSONArray, nil
	case "json_array_bucket":
		return TypeJSONArrayBucket, nil
	default:
		return 0, configErr("data_type %q 非法（hash/json/json_array/json_array_bucket）", s)
	}
}

// ─────────────────────────── FieldType（对照 Rust FieldType）───────────────────────────

// FieldKind 是字段索引类型枚举（对照 Rust FieldType 的判别）。
type FieldKind int

const (
	// KindTag 精确匹配（离散值：ID/状态/枚举）；FT 语法 `@f:{v}`。
	KindTag FieldKind = iota
	// KindText 全文搜索；FT 语法 `@f:(词)`。
	KindText
	// KindNumeric 数值范围；FT 语法 `@f:[min max]`。
	KindNumeric
	// KindGeo 地理坐标；存储 `"lon,lat"`，FT 语法 `@f:[lon lat radius unit]`。
	KindGeo
)

// FieldType 是一个字段的索引类型 + 修饰（对照 Rust FieldType 各变体的字段集合）。
// 用单一 struct 承载四种 kind 的全部属性（Go 无带数据的枚举），按 Kind 取用对应子集。
type FieldType struct {
	Kind FieldKind
	// 通用：Tag/Text/Numeric 可 SORTABLE（Geo 无此概念）。
	Sortable bool
	// Tag 专属：
	//   Separator 多值分隔符（默认 RediSearch `,`；HasSeparator=false 表示不输出 SEPARATOR token）。
	//   CaseSensitive CASESENSITIVE（默认大小写不敏感）。
	Separator     rune
	HasSeparator  bool
	CaseSensitive bool
	// Text 专属：
	//   Weight WEIGHT（默认 1.0，仅 ≠1.0 时输出）。
	//   NoStem NOSTEM（关词干还原）。Phonetic PHONETIC 匹配器（如 "dm:en"）。
	Weight   float64
	NoStem   bool
	Phonetic string
	// Tag/Text/Numeric：NOINDEX（只存不建倒排，仅 SORTABLE/投影用）。
	NoIndex bool
	// Tag/Text：WITHSUFFIXTRIE（建后缀树，启用 *foo / *foo* 查询）。
	WithSuffixTrie bool
}

// ─────────────────────────── FieldMeta / DocMeta（对照 Rust）───────────────────────────

// FieldMeta 是一个被索引字段的元数据（对照 Rust FieldMeta）。
type FieldMeta struct {
	// Name 业务字段名（HASH 的 field 名；JSON 模式下若未给 JSONPath 则默认 `$.{Name}`）。
	Name string
	// Alias RediSearch 别名（查询里 `@alias:`；空 = 用 Name）。
	Alias string
	// JSONPath JSON 模式的显式 JSONPath（空 = `$.{Name}`；HASH 模式忽略）。
	JSONPath string
	Ftype    FieldType
}

// AliasOrName 返回 Alias（非空）否则 Name（查询 renderer 用）。
func (f *FieldMeta) AliasOrName() string {
	if f.Alias == "" {
		return f.Name
	}
	return f.Alias
}

// keySegKind 是 prefix 占位符编译段类型。
type keySegKind int

const (
	segLit   keySegKind = iota // 字面段：原样拼接。
	segField                   // 占位符段：`{name}`，运行时按出现顺序填值。
)

// keySeg 是 prefix 编译段（对照 Rust KeySeg）：字面文本或占位符字段引用。
type keySeg struct {
	kind keySegKind
	val  string // segLit=字面文本；segField=占位符名
}

// DocMeta 是文档元数据（对照 Rust DocMeta；反射推导 + sync.Once 缓存）。
type DocMeta struct {
	// Index RediSearch 索引名（如 "idx:order"）。ARRAY 系不建索引，仍要求非空（诊断用）。
	Index string
	// Prefix Redis key 前缀。三种形态：
	//   · 纯字面量：完整 key = Prefix + id；
	//   · 含 `{field}` 占位符：如 "order:SMO:{sym}:{d}:"，动态段运行时填充；
	//   · ARRAY 系：完整 key = Prefix + ArrayKey 值拼接（占位符在 ARRAY 系禁用）。
	Prefix   string
	DataType DataType
	Fields   []FieldMeta
	// IDName id 字段的存储名（JSONPath idFilter `@.{IDName}==…` 与 HASH 回填用）。
	IDName string
	// IDNumeric id 在 JSON 文档中是否渲染为数字。决定 idFilter 字面量形态：
	// 数字不加引号、字符串加引号——形态错了 JSONPath `==` 永远不命中。
	IDNumeric bool
	// ArrayKeys ARRAY 系：ArrayKey 字段名列表，**按 order 升序**（决定 key 拼接顺序，
	// 是持久化协议——改顺序等于改 key）。非 ARRAY 系为空。
	ArrayKeys []string
	// BucketCount 仅 JsonArrayBucket：桶数（>1；**不可热修改**——改桶数=改散列）。其他模式 0。
	BucketCount uint32
}

// detached 返回不会影响缓存布局的元数据快照。
//
// 业务作用：隔离调用方对元数据字段和数组切片的修改，保护已发布的索引与键派生规则。
// 参数说明: 无。
// 返回：返回独立的元数据，与原实例不共享可修改的字段表或分组列表。
func (m *DocMeta) detached() *DocMeta {
	snapshot := *m
	snapshot.Fields = slices.Clone(m.Fields)
	snapshot.ArrayKeys = slices.Clone(m.ArrayKeys)
	return &snapshot
}

// fieldByAlias 按别名查字段（查询 renderer 用，对照 Rust DocMeta::field）。
func (m *DocMeta) fieldByAlias(alias string) *FieldMeta {
	for i := range m.Fields {
		if m.Fields[i].AliasOrName() == alias {
			return &m.Fields[i]
		}
	}
	return nil
}

// Validate 做构建期校验（对照 Rust DocMeta::validate；字段在 metadata 期校验，不等到发命令）。
func (m *DocMeta) Validate() error {
	if m.Index == "" || m.Prefix == "" {
		return configErr("DocMeta: Index/Prefix 不能为空")
	}
	if m.IDName == "" {
		return configErr("DocMeta: IDName 不能为空")
	}
	seen := make(map[string]struct{}, len(m.Fields))
	for i := range m.Fields {
		f := &m.Fields[i]
		if f.Name == "" {
			return configErr("DocMeta: 字段 Name 为空")
		}
		key := f.AliasOrName()
		if _, dup := seen[key]; dup {
			return configErr("DocMeta: 别名重复 %q", key)
		}
		seen[key] = struct{}{}
	}
	// 占位符语法校验（括号配对/非空/不嵌套）——解析即校验。
	segs, err := m.segments()
	if err != nil {
		return err
	}
	// ARRAY 系约束（对照 Rust validate 的 match 分支）。
	switch m.DataType {
	case TypeJSONArray, TypeJSONArrayBucket:
		if len(m.ArrayKeys) == 0 {
			return configErr("DocMeta: ARRAY 模式必须声明至少一个 ArrayKey")
		}
		if segs != nil {
			// ARRAY key = prefix + parts，动态性由 ArrayKey 承担；占位符叠加会让 key 形态二义。
			return configErr("DocMeta: ARRAY 模式 Prefix 不支持 {field} 占位符")
		}
		if m.DataType == TypeJSONArrayBucket && m.BucketCount <= 1 {
			return configErr("DocMeta: JsonArrayBucket 要求 BucketCount > 1，得到 %d", m.BucketCount)
		}
		if m.DataType == TypeJSONArray && m.BucketCount != 0 {
			return configErr("DocMeta: JsonArray（非 BUCKET）BucketCount 必须为 0")
		}
	default:
		if len(m.ArrayKeys) != 0 || m.BucketCount != 0 {
			return configErr("DocMeta: ArrayKeys/BucketCount 仅 ARRAY 模式可用")
		}
	}
	return nil
}

// ───────────────── prefix {field} 占位符（对照 Rust DocMeta 占位符族）─────────────────

// segments 解析 Prefix 为编译段。返回 nil（且 err==nil）= 无占位符（fast path：prefix + id）。
// 语法：`{name}`，不嵌套；`{`/`}` 必须配对；name 非空（对照 Rust DocMeta::segments）。
func (m *DocMeta) segments() ([]keySeg, error) {
	if !strings.Contains(m.Prefix, "{") {
		// 孤立的 '}'（无 '{'）也算语法错——它会破坏 Cluster hash tag 解析。
		if strings.Contains(m.Prefix, "}") {
			return nil, configErr("DocMeta: Prefix %q 含未配对的 '}'", m.Prefix)
		}
		return nil, nil
	}
	var segs []keySeg
	var lit strings.Builder
	rest := m.Prefix
	for {
		open := strings.IndexByte(rest, '{')
		if open < 0 {
			break
		}
		// `{` 之前的 literal 片段含孤立 '}' = 未配对（会破坏 Cluster hash tag 解析）。
		if strings.Contains(rest[:open], "}") {
			return nil, configErr("DocMeta: Prefix %q 含未配对的 '}'", m.Prefix)
		}
		lit.WriteString(rest[:open])
		after := rest[open+1:]
		closeIdx := strings.IndexByte(after, '}')
		if closeIdx < 0 {
			return nil, configErr("DocMeta: Prefix %q 占位符未闭合", m.Prefix)
		}
		name := after[:closeIdx]
		if name == "" || strings.Contains(name, "{") {
			return nil, configErr("DocMeta: Prefix %q 占位符名非法（空或嵌套）", m.Prefix)
		}
		if lit.Len() > 0 {
			segs = append(segs, keySeg{kind: segLit, val: lit.String()})
			lit.Reset()
		}
		segs = append(segs, keySeg{kind: segField, val: name})
		rest = after[closeIdx+1:]
	}
	if strings.Contains(rest, "}") {
		return nil, configErr("DocMeta: Prefix %q 含未配对的 '}'", m.Prefix)
	}
	if rest != "" {
		segs = append(segs, keySeg{kind: segLit, val: rest})
	}
	return segs, nil
}

// HasPlaceholder 报告 Prefix 是否含占位符（业务侧据此决定走单 id API 还是 parts API）。
func (m *DocMeta) HasPlaceholder() bool {
	return strings.Contains(m.Prefix, "{")
}

// PlaceholderCount 占位符段数（KeyOfParts 入参校验用）。
func (m *DocMeta) PlaceholderCount() int {
	return strings.Count(m.Prefix, "{")
}

// LiteralPrefix 返回 FT.CREATE PREFIX 参数用的 literal head：无占位符 = 整个 Prefix；
// 占位符模式 = 第一个 `{` 之前的字面头（FT PREFIX 按 startsWith 匹配，literal head 覆盖
// 该 entity 全部 key 变体——对照 Rust literal_prefix）。
func (m *DocMeta) LiteralPrefix() string {
	if i := strings.IndexByte(m.Prefix, '{'); i >= 0 {
		return m.Prefix[:i]
	}
	return m.Prefix
}

// KeyOf 计算完整 Redis key（仅无占位符模式；占位符模式报错引导走 KeyOfParts）。
func (m *DocMeta) KeyOf(id string) (string, error) {
	if m.HasPlaceholder() {
		return "", configErr("Prefix %q 含占位符，必须用 KeyOfParts(parts, id)", m.Prefix)
	}
	return m.Prefix + id, nil
}

// KeyOfParts 占位符模式拼 key：parts 按占位符出现顺序，id 拼末尾。
// 动态段（占位符值 + id）一律 checkPart 禁 `:`/`{`/`}`——不同输入拼出相同 key = 数据互相
// 覆盖，必须写入前拒绝（对照 Rust key_of_parts）。无占位符模式 parts 必须为空。
func (m *DocMeta) KeyOfParts(parts []string, id string) (string, error) {
	segs, err := m.segments()
	if err != nil {
		return "", err
	}
	if segs == nil {
		if len(parts) != 0 {
			return "", configErr("Prefix %q 无占位符，parts 必须为空（得到 %d 个）", m.Prefix, len(parts))
		}
		return m.Prefix + id, nil
	}
	expected := m.PlaceholderCount()
	if len(parts) != expected {
		return "", configErr("Prefix %q 有 %d 个占位符，得到 %d 个 parts", m.Prefix, expected, len(parts))
	}
	var out strings.Builder
	idx := 0
	for _, seg := range segs {
		switch seg.kind {
		case segLit:
			out.WriteString(seg.val)
		case segField:
			v := parts[idx]
			idx++
			if err := checkPart(v, fmt.Sprintf("占位符 {%s}", seg.val)); err != nil {
				return "", err
			}
			out.WriteString(v)
		}
	}
	// 占位模式 id 同样校验分隔符防撞 key（对照 Rust keyOf 末尾 checkPart）。
	if err := checkPart(id, "id"); err != nil {
		return "", err
	}
	out.WriteString(id)
	return out.String(), nil
}

// ───────────────── ARRAY key 派生（对照 Rust DocMeta.array_* 族）─────────────────

// arrayBody 拼 ARRAY key 主体：parts 按 ArrayKeys 顺序以 `:` 拼接（逐段 checkPart）。
func (m *DocMeta) arrayBody(parts []string) (string, error) {
	if len(parts) != len(m.ArrayKeys) {
		return "", configErr("array key 需要 %d 个 parts（ArrayKey 字段数），得到 %d", len(m.ArrayKeys), len(parts))
	}
	var body strings.Builder
	for i, p := range parts {
		if err := checkPart(p, fmt.Sprintf("ArrayKey %q", m.ArrayKeys[i])); err != nil {
			return "", err
		}
		if i > 0 {
			body.WriteByte(':')
		}
		body.WriteString(p)
	}
	return body.String(), nil
}

// ArrayKeyOf 返回 ARRAY 模式完整 key = Prefix + body；BUCKET 模式 = 不含桶号的“前缀”
// （调用方再经 BucketKey/AllBucketKeys 追加；对照 Rust array_key_of）。
func (m *DocMeta) ArrayKeyOf(parts []string) (string, error) {
	if !m.DataType.IsArray() {
		return "", configErr("ArrayKeyOf 仅 ARRAY 模式可用（当前 %v）", m.DataType)
	}
	body, err := m.arrayBody(parts)
	if err != nil {
		return "", err
	}
	return m.Prefix + body, nil
}

// BucketIndexOf 计算 BUCKET 模式下 subId 所在桶号 = floorMod(JavaStringHash(渲染后 subId), BucketCount)。
// **持久化协议**：Java 在 String.hashCode 上取模——必须逐位一致，否则查不到 Java 写的桶。
// floorMod（而非 abs%）规避 hashCode==MinInt32 时 abs 溢出（对照 Rust bucket_index_of）。
func (m *DocMeta) BucketIndexOf(subID string) (uint32, error) {
	if m.DataType != TypeJSONArrayBucket {
		return 0, configErr("BucketIndexOf 仅 JsonArrayBucket 模式可用")
	}
	h := int64(JavaStringHash(subID))
	n := int64(m.BucketCount)
	return uint32(((h % n) + n) % n), nil
}

// BucketKey 给定 parts + subId 定位单桶 key：
// `Prefix + "{" + body + "}" + ":bucket:" + idx`（`{body}` = Cluster hash tag，
// 同组所有桶必落同 slot，跨桶 Lua 不触发 CROSSSLOT；对照 Rust bucket_key）。
func (m *DocMeta) BucketKey(parts []string, subID string) (string, error) {
	idx, err := m.BucketIndexOf(subID)
	if err != nil {
		return "", err
	}
	body, err := m.arrayBody(parts)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s{%s}:bucket:%d", m.Prefix, body, idx), nil
}

// AllBucketKeys 返回全部 N 个桶 key（桶号 0..N-1 顺序；跨桶 Lua 的 KEYS 入参；对照 Rust all_bucket_keys）。
func (m *DocMeta) AllBucketKeys(parts []string) ([]string, error) {
	if m.DataType != TypeJSONArrayBucket {
		return nil, configErr("AllBucketKeys 仅 JsonArrayBucket 模式可用")
	}
	body, err := m.arrayBody(parts)
	if err != nil {
		return nil, err
	}
	tag := fmt.Sprintf("%s{%s}:bucket:", m.Prefix, body)
	out := make([]string, 0, m.BucketCount)
	for i := uint32(0); i < m.BucketCount; i++ {
		out = append(out, fmt.Sprintf("%s%d", tag, i))
	}
	return out, nil
}

// ParseArrayKey 是 ArrayKeyOf / BucketKey 的**逆向解析**（对照 Rust parse_array_key）：
// 从一个完整 key 还原出 array_key parts（scan 后按业务键归组时用）。
// 因 checkPart 禁止 parts 含 `:`/`{`/`}`，对 body 直接 split(':') 无损还原：
//   - JsonArray：`Prefix + "a:b"` → ["a","b"]；
//   - JsonArrayBucket：`Prefix + "{a:b}:bucket:N"` → 取 `{}` 内主体再 split。
//
// 段数必须等于 ArrayKeys 数，否则视为非本 entity 的 key → error。
func (m *DocMeta) ParseArrayKey(key string) ([]string, error) {
	if !m.DataType.IsArray() {
		return nil, configErr("ParseArrayKey 仅 ARRAY 模式可用（当前 %v）", m.DataType)
	}
	rest, ok := strings.CutPrefix(key, m.Prefix)
	if !ok {
		return nil, configErr("key %q 不以 Prefix %q 开头", key, m.Prefix)
	}
	var body string
	if m.DataType == TypeJSONArrayBucket {
		// 形如 {body}:bucket:N —— 取首个 `{` 与 `}:bucket:` 之间的主体。
		inner, ok := strings.CutPrefix(rest, "{")
		if !ok {
			return nil, configErr("bucket key %q 形态不符 {body}:bucket:N", key)
		}
		b, _, ok := strings.Cut(inner, "}:bucket:")
		if !ok {
			return nil, configErr("bucket key %q 形态不符 {body}:bucket:N", key)
		}
		body = b
	} else {
		body = rest
	}
	parts := strings.Split(body, ":")
	if len(parts) != len(m.ArrayKeys) {
		return nil, configErr("key %q 解析出 %d 段，期望 %d（ArrayKey 字段数）", key, len(parts), len(m.ArrayKeys))
	}
	return parts, nil
}

// ArrayKeyFor 实体路径的 ARRAY key（save 用）：ARRAY = 单 key；BUCKET = 按 subId 定位单桶。
func (m *DocMeta) ArrayKeyFor(parts []string, subID string) (string, error) {
	switch m.DataType {
	case TypeJSONArray:
		return m.ArrayKeyOf(parts)
	case TypeJSONArrayBucket:
		return m.BucketKey(parts, subID)
	default:
		return "", configErr("ArrayKeyFor 仅 ARRAY 模式可用（当前 %v）", m.DataType)
	}
}

// SchemaArgs 生成 FT.CREATE 的字段定义参数。
//
// 业务作用：统一索引字段的来源、别名、类型及修饰，供索引创建和跨端配置核对。
// 参数说明: 无。
// 返回：按文档声明的顺序返回 SCHEMA 参数，不访问 Redis。
func (m *DocMeta) SchemaArgs() []string {
	var out []string
	for i := range m.Fields {
		f := &m.Fields[i]
		out = append(out, m.indexFieldSource(f))
		if m.DataType == TypeJSON || (m.DataType == TypeHash && f.Alias != "" && f.Alias != f.Name) {
			out = append(out, "AS", f.AliasOrName())
		}
		ft := f.Ftype
		switch ft.Kind {
		case KindTag:
			// FT.CREATE TAG 顺序：[SEPARATOR x] [CASESENSITIVE] [WITHSUFFIXTRIE] [SORTABLE]
			out = append(out, "TAG")
			if ft.HasSeparator {
				out = append(out, "SEPARATOR", string(ft.Separator))
			}
			if ft.CaseSensitive {
				out = append(out, "CASESENSITIVE")
			}
			if ft.WithSuffixTrie {
				out = append(out, "WITHSUFFIXTRIE")
			}
			if ft.Sortable {
				out = append(out, "SORTABLE")
			}
		case KindText:
			// FT.CREATE TEXT 顺序：[NOSTEM] [WEIGHT w] [PHONETIC m] [WITHSUFFIXTRIE] [SORTABLE] [NOINDEX]
			out = append(out, "TEXT")
			if ft.NoStem {
				out = append(out, "NOSTEM")
			}
			if ft.Weight != 0 && ft.Weight != 1.0 {
				out = append(out, "WEIGHT", formatFloat(ft.Weight))
			}
			if ft.Phonetic != "" {
				out = append(out, "PHONETIC", ft.Phonetic)
			}
			if ft.WithSuffixTrie {
				out = append(out, "WITHSUFFIXTRIE")
			}
			if ft.Sortable {
				out = append(out, "SORTABLE")
			}
			if ft.NoIndex {
				out = append(out, "NOINDEX")
			}
		case KindNumeric:
			// FT.CREATE NUMERIC 顺序：[SORTABLE] [NOINDEX]
			out = append(out, "NUMERIC")
			if ft.Sortable {
				out = append(out, "SORTABLE")
			}
			if ft.NoIndex {
				out = append(out, "NOINDEX")
			}
		case KindGeo:
			out = append(out, "GEO")
		}
	}
	return out
}

// indexFieldSource 返回索引字段读取的物理来源。
//
// 业务作用：让创建索引与验证索引使用同一个 HASH 字段或 JSON 路径。
// 参数说明:
//   - field：索引字段定义。
//
// 返回：返回 FT.CREATE 和 FT.INFO 使用的来源标识，不包含查询别名。
func (m *DocMeta) indexFieldSource(field *FieldMeta) string {
	if m.DataType != TypeJSON {
		return field.Name
	}
	if field.JSONPath != "" {
		return field.JSONPath
	}
	return "$." + field.Name
}

// checkPart 动态 key 段校验（对照 Rust check_part）：禁 `:`（key 分隔符）与 `{`/`}`
// （Cluster hash tag 字符）——含它们的不同输入会拼出相同 key（数据互相覆盖）或破坏 slot 归属。
func checkPart(s, desc string) error {
	if strings.ContainsAny(s, ":{}") {
		return configErr("%s 值 %q 不得含 ':'/'{'/'}'（':' 是 key 分隔符；'{}' 破坏 hash tag）", desc, s)
	}
	return nil
}
