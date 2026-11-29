package search

import (
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// reflect.go —— derive 宏 → 反射 struct tag 的替代（对照 Rust nedis-derive #[derive(RedisDocument)]）。
//
// 【宏 → 反射 如何替代】
// Rust 编译期由过程宏读字段属性 #[rs(id)] / #[rs(tag, sortable)] 生成 DocMeta（静态 OnceLock）。
// Go 无宏，改在**运行期**由本文件读 struct tag 推导同一份 DocMeta，并按反射类型缓存
// （sync.Once 思想 + sync.Map），等价 Rust 的 OnceLock<DocMeta> 进程内单例。
//
// 【tag 语法】结构体级用一个名为 `_` 的占位字段承载文档级配置；字段级用 `redis:"..."`：
//
//	type Order struct {
//	    _      struct{} `rs:"index=idx:order,prefix=order:,data_type=hash"`
//	    ID     int64    `redis:"id,id"`                 // @RsId（数值类型自动判定 id_numeric）
//	    UserID string   `redis:"user_id,tag,sortable"`  // @TagField + SORTABLE
//	    Title  string   `redis:"title,text,weight=2.0"` // @TextField WEIGHT 2
//	    Price  float64  `redis:"price,numeric,sortable,alias=px"`
//	    Remark string   `redis:"remark"`                // 未标 kind：不进索引，但仍随 HASH 持久化
//	    Skip   string   `redis:"-"`                     // 完全忽略
//	}
//
// 字段级标签第一段是存储 field 名（空=用 Go 字段名小写化前的原名）；其后逗号分隔标志：
//
//	id | tag | text | numeric | geo | sortable | nostem | casesensitive | noindex | suffix
//	weight=F | separator=C | phonetic=S | alias=S | json_path=S | array_key | order=N
//
// 【与 Rust 宏的差异】
//   - 编译期 vs 运行期：Rust 字段不存在/order 重复是编译错；Go 是首次 IndexSchemaOf 的运行期 error。
//   - to_fields/from_fields：Rust 宏对每字段生成 to_string/FromStr。Go 用反射读写字段值
//     （HASH 模式）；JSON 模式直接走 encoding/json（见 actuator 的 marshal）。
//   - 泛型：Rust 宏拒绝泛型类型；Go 用 IndexSchemaOf[T] 泛型函数 + 具体 reflect.Type 缓存。

// docInfo 是反射推导出的完整文档信息：DocMeta + 字段反射映射（HASH 编解码用）。
type docInfo struct {
	meta *DocMeta
	// allFields 全部字段（含未标 kind 的）的 (存储名, Go 字段索引)——HASH to_fields/from_fields 用。
	// 对照 Rust 宏 to_fields()/from_fields() 处理“全部字段含占位符字段”。
	allFields []storedField
	// placeholderIdx prefix 占位符按出现顺序对应的 Go 字段索引（placeholder_parts 用）。
	placeholderIdx []int
	// arrayKeyIdx ArrayKey 字段按 order 升序对应的 Go 字段索引（array_key_parts 用）。
	arrayKeyIdx []int
	// idIdx id 字段的 Go 字段索引。
	idIdx int
}

// storedField 一个持久化字段：存储名 + Go struct 字段下标路径。
type storedField struct {
	storeName string
	fieldIdx  int
}

// 元数据缓存：reflect.Type → *docInfo（对照 Rust 进程内 OnceLock 单例）。
var (
	docCache   sync.Map // map[reflect.Type]*docInfo
	docOnce    sync.Map // map[reflect.Type]*sync.Once
	docErrs    sync.Map // map[reflect.Type]error
	docOnceMux sync.Mutex
)

// IndexSchemaOf 返回类型 T 的文档元数据快照。
//
// 业务作用：共享一次校验后的类型定义，供调用者检查索引与持久化布局。
// 参数说明: 无。
// 返回：结构体标签有效时返回独立元数据，非法定义返回配置错误。修改快照不影响执行器。
func IndexSchemaOf[T any]() (*DocMeta, error) {
	info, err := docInfoOf[T]()
	if err != nil {
		return nil, err
	}
	return info.meta.detached(), nil
}

// RegisterDocument 提前解析并校验 T 的文档元数据。
//
// 业务作用：在应用启动时检查持久化结构声明，提前发现错误的索引与键布局。
// 参数说明: 无。
// 返回：成功返回独立的元数据快照，非法声明返回配置错误，不访问 Redis。
func RegisterDocument[T any]() (*DocMeta, error) {
	return IndexSchemaOf[T]()
}

// docInfoOf 取（或首次构建）类型 T 的 docInfo，按 reflect.Type 缓存（sync.Once 语义）。
func docInfoOf[T any]() (*docInfo, error) {
	var zero T
	t := reflect.TypeOf(zero)
	// T 可能是指针类型；统一退到底层 struct 类型作缓存键与解析对象。
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct {
		return nil, configErr("RedisDocument 仅支持 struct 类型（得到 %v）", reflect.TypeOf(zero))
	}
	if cached, ok := docCache.Load(t); ok {
		if e, hasErr := docErrs.Load(t); hasErr {
			return nil, e.(error)
		}
		return cached.(*docInfo), nil
	}
	// 取该类型专属 once（双检：先 LoadOrStore once，再在 once 内构建）。
	onceI, _ := docOnce.LoadOrStore(t, &sync.Once{})
	once := onceI.(*sync.Once)
	once.Do(func() {
		info, err := buildDocInfo(t)
		if err != nil {
			docErrs.Store(t, err)
			return
		}
		docCache.Store(t, info)
	})
	if e, hasErr := docErrs.Load(t); hasErr {
		return nil, e.(error)
	}
	cached, _ := docCache.Load(t)
	return cached.(*docInfo), nil
}

// buildDocInfo 从 reflect.Type 解析 struct tag → docInfo（核心：derive 宏的运行期等价物）。
func buildDocInfo(t reflect.Type) (*docInfo, error) {
	// ── 结构体级配置：找名为 `_` 且带 `rs:"..."` 的占位字段（或任意带 rs tag 的字段）──
	index, prefix, dataTypeStr := "", "", "hash"
	var bucketCount uint32
	foundStructCfg := false
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		rs, ok := f.Tag.Lookup("rs")
		if !ok {
			continue
		}
		foundStructCfg = true
		for _, kv := range splitTag(rs) {
			k, v := splitKV(kv)
			switch k {
			case "index":
				index = v
			case "prefix":
				prefix = v
			case "data_type":
				dataTypeStr = v
			case "bucket_count":
				n, err := strconv.ParseUint(v, 10, 32)
				if err != nil {
					return nil, configErr("rs bucket_count %q 非法: %v", v, err)
				}
				bucketCount = uint32(n)
			default:
				return nil, configErr("未知的 rs 结构体属性 %q（可用：index/prefix/data_type/bucket_count）", k)
			}
		}
		break
	}
	if !foundStructCfg {
		return nil, configErr("%s 缺少结构体级 rs tag（需一个字段标 `rs:\"index=...,prefix=...\"`）", t.Name())
	}
	if index == "" || prefix == "" {
		return nil, configErr("%s 的 rs tag 必须含 index 与 prefix", t.Name())
	}
	dataType, err := parseDataType(dataTypeStr)
	if err != nil {
		return nil, err
	}

	// ── 字段解析 ──
	type parsedField struct {
		storeName  string
		fieldIdx   int
		goType     reflect.Type
		kind       FieldKind
		hasKind    bool
		isID       bool
		ftype      FieldType
		alias      string
		jsonPath   string
		arrayKey   bool
		arrayOrder int64
		declIdx    int
	}
	var pfields []parsedField
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag, ok := f.Tag.Lookup("redis")
		if !ok {
			continue // 无 redis tag 的字段不参与（含结构体级 `_` 占位字段）
		}
		if tag == "-" {
			continue // 显式忽略
		}
		segs := splitTag(tag)
		storeName := f.Name
		if len(segs) > 0 && segs[0] != "" && !strings.Contains(segs[0], "=") {
			storeName = segs[0]
			segs = segs[1:]
		} else if len(segs) > 0 && segs[0] == "" {
			segs = segs[1:]
		}
		pf := parsedField{
			storeName: storeName,
			fieldIdx:  i,
			goType:    f.Type,
			ftype:     FieldType{Weight: 1.0},
			declIdx:   i,
		}
		for _, kv := range segs {
			k, v := splitKV(kv)
			switch k {
			case "id":
				pf.isID = true
			case "tag":
				pf.kind, pf.hasKind = KindTag, true
			case "text":
				pf.kind, pf.hasKind = KindText, true
			case "numeric":
				pf.kind, pf.hasKind = KindNumeric, true
			case "geo":
				pf.kind, pf.hasKind = KindGeo, true
			case "sortable":
				pf.ftype.Sortable = true
			case "nostem":
				pf.ftype.NoStem = true
			case "casesensitive":
				pf.ftype.CaseSensitive = true
			case "noindex":
				pf.ftype.NoIndex = true
			case "suffix":
				pf.ftype.WithSuffixTrie = true
			case "array_key":
				pf.arrayKey = true
			case "weight":
				w, err := strconv.ParseFloat(v, 64)
				if err != nil {
					return nil, configErr("字段 %s weight %q 非法: %v", f.Name, v, err)
				}
				pf.ftype.Weight = w
			case "separator":
				rs := []rune(v)
				if len(rs) != 1 {
					return nil, configErr("字段 %s separator %q 必须是单字符", f.Name, v)
				}
				pf.ftype.Separator, pf.ftype.HasSeparator = rs[0], true
			case "phonetic":
				pf.ftype.Phonetic = v
			case "alias":
				pf.alias = v
			case "json_path":
				pf.jsonPath = v
			case "order":
				n, err := strconv.ParseInt(v, 10, 64)
				if err != nil {
					return nil, configErr("字段 %s order %q 非法: %v", f.Name, v, err)
				}
				pf.arrayOrder = n
			default:
				return nil, configErr("字段 %s 未知的 redis 属性 %q", f.Name, k)
			}
		}
		pf.ftype.Kind = pf.kind
		pfields = append(pfields, pf)
	}

	// ── 校验：恰好一个 id（对照 Rust 宏）──
	idCount := 0
	idIdx := -1
	for i := range pfields {
		if pfields[i].isID {
			idCount++
			idIdx = i
		}
	}
	if idCount != 1 {
		return nil, configErr("redis:\",id\" 必须恰好标注一个字段（当前 %d 个）", idCount)
	}
	idField := &pfields[idIdx]
	idName := idField.storeName
	idNumeric := isNumericKind(idField.goType.Kind())

	// ── ArrayKey 字段按 (order, declIdx) 升序；同 order 重复报错（对照 Rust 宏）──
	var arrayFields []*parsedField
	for i := range pfields {
		if pfields[i].arrayKey {
			arrayFields = append(arrayFields, &pfields[i])
		}
	}
	sort.SliceStable(arrayFields, func(i, j int) bool {
		if arrayFields[i].arrayOrder != arrayFields[j].arrayOrder {
			return arrayFields[i].arrayOrder < arrayFields[j].arrayOrder
		}
		return arrayFields[i].declIdx < arrayFields[j].declIdx
	})
	for i := 1; i < len(arrayFields); i++ {
		if arrayFields[i-1].arrayOrder == arrayFields[i].arrayOrder {
			return nil, configErr("array_key 字段 %q 与 %q 的 order 重复（%d）——多字段必须显式区分",
				arrayFields[i-1].storeName, arrayFields[i].storeName, arrayFields[i].arrayOrder)
		}
	}

	// ── meta().Fields：仅标了 kind 的进索引（对照 Rust 宏 field_metas filter_map）──
	var fieldMetas []FieldMeta
	for i := range pfields {
		pf := &pfields[i]
		if !pf.hasKind {
			continue
		}
		fieldMetas = append(fieldMetas, FieldMeta{
			Name:     pf.storeName,
			Alias:    pf.alias,
			JSONPath: pf.jsonPath,
			Ftype:    pf.ftype,
		})
	}

	arrayKeyNames := make([]string, len(arrayFields))
	arrayKeyIdx := make([]int, len(arrayFields))
	for i, af := range arrayFields {
		arrayKeyNames[i] = af.storeName
		arrayKeyIdx[i] = af.fieldIdx
	}

	meta := &DocMeta{
		Index:       index,
		Prefix:      prefix,
		DataType:    dataType,
		Fields:      fieldMetas,
		IDName:      idName,
		IDNumeric:   idNumeric,
		ArrayKeys:   arrayKeyNames,
		BucketCount: bucketCount,
	}

	// ── placeholder_parts：解析 prefix 的 {name} 并匹配字段存储名（对照 Rust 宏展开期匹配）──
	segs, err := meta.segments()
	if err != nil {
		return nil, err
	}
	var placeholderIdx []int
	for _, seg := range segs {
		if seg.kind != segField {
			continue
		}
		found := -1
		for i := range pfields {
			if pfields[i].storeName == seg.val {
				found = pfields[i].fieldIdx
				break
			}
		}
		if found < 0 {
			return nil, configErr("prefix 占位符 {%s} 不是文档字段（按存储名匹配）", seg.val)
		}
		placeholderIdx = append(placeholderIdx, found)
	}

	// ── to_fields/from_fields 的字段集合：全部带 redis tag（非 `-`）的字段（含未标 kind/占位符）──
	allFields := make([]storedField, 0, len(pfields))
	for i := range pfields {
		allFields = append(allFields, storedField{storeName: pfields[i].storeName, fieldIdx: pfields[i].fieldIdx})
	}

	info := &docInfo{
		meta:           meta,
		allFields:      allFields,
		placeholderIdx: placeholderIdx,
		arrayKeyIdx:    arrayKeyIdx,
		idIdx:          idField.fieldIdx,
	}
	if err := meta.Validate(); err != nil {
		return nil, err
	}
	return info, nil
}

// ─────────────────────────── 运行期字段读写（HASH 编解码 + key parts）───────────────────────────

// idOf 取文档 id 串（对照 Rust id()）：反射读 id 字段并 to_string。
func (di *docInfo) idOf(v reflect.Value) string {
	return scalarToString(fieldValue(v, di.idIdx))
}

// toFields 生成完整 HASH 文档的字段值。
//
// 业务作用：持久化实际标量值及键占位符，令完整写入能清除当前缺席的字段。
// 参数说明:
//   - v：提供 HASH 内容的文档值。
//
// 返回：返回待保存的字段值对，nil 指针省略，存在的零值和空字符串照常保存。
func (di *docInfo) toFields(v reflect.Value) [][2]string {
	out := make([][2]string, 0, len(di.allFields))
	for _, sf := range di.allFields {
		field := fieldValue(v, sf.fieldIdx)
		for field.Kind() == reflect.Pointer {
			field = field.Elem()
		}
		// nil 表示该字段缺席，完整写入脚本必须移除旧值，避免旧值继续命中索引。
		if !field.IsValid() {
			continue
		}
		out = append(out, [2]string{sf.storeName, scalarToString(field)})
	}
	return out
}

// fromFields 用 Redis HASH 返回的字段回填文档。
//
// 业务作用：按声明类型恢复已存数据，向调用者暴露无法解释的字段。
// 参数说明:
//   - dst：需要写入的文档值。
//   - fields：Redis 返回的字段文本。
//
// 返回：字段均可解码时成功，缺失字段保留零值；失败仅报告字段名与声明类型。
func (di *docInfo) fromFields(dst reflect.Value, fields map[string]string) error {
	for _, sf := range di.allFields {
		raw, ok := fields[sf.storeName]
		if !ok {
			continue // 缺字段：零值
		}
		fv := dst.Field(sf.fieldIdx)
		if !fv.CanSet() {
			continue
		}
		if err := setScalarFromString(fv, raw); err != nil {
			// 底层数值解析错误会附带原字段文本，错误只公开固定文档声明。
			return codecErr("字段 %s 无法解码为 %s", sf.storeName, fv.Type())
		}
	}
	return nil
}

// placeholderParts 按 prefix 占位符出现顺序返回渲染后的字段值（对照 Rust placeholder_parts）。
func (di *docInfo) placeholderParts(v reflect.Value) []string {
	out := make([]string, len(di.placeholderIdx))
	for i, idx := range di.placeholderIdx {
		out[i] = scalarToString(fieldValue(v, idx))
	}
	return out
}

// arrayKeyParts 按 ArrayKeys order 顺序返回渲染后的字段值（对照 Rust array_key_parts）。
func (di *docInfo) arrayKeyParts(v reflect.Value) []string {
	out := make([]string, len(di.arrayKeyIdx))
	for i, idx := range di.arrayKeyIdx {
		out[i] = scalarToString(fieldValue(v, idx))
	}
	return out
}

// fieldValue 取结构体（或其指针）第 idx 个字段的 reflect.Value。
func fieldValue(v reflect.Value, idx int) reflect.Value {
	for v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	return v.Field(idx)
}

// scalarToString 标量字段 → 存储串（对照 Rust 宏 to_string；浮点用最短往返表示）。
func scalarToString(v reflect.Value) string {
	switch v.Kind() {
	case reflect.String:
		return v.String()
	case reflect.Bool:
		return strconv.FormatBool(v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		// 逐位复刻 Java Double.toString（HASH 字段跨语言字节保真）；float32 经 v.Float() widening 到 f64，
		// 与 Rust derive 的 `self.x as f64` 一致。不能用 'g'（会写 "1" 而非 "1.0"）。
		return javaDoubleToString(v.Float())
	default:
		return fmt.Sprintf("%v", v.Interface())
	}
}

// setScalarFromString 把存储字符串恢复成文档标量。
//
// 业务作用：保留实际字段类型及可空标量的在场语义。
// 参数说明:
//   - fv：需要回填的可写字段。
//   - raw：Redis HASH 返回的字段值。
//
// 返回：值能转换时回填对应字段；整数超出声明位宽时返回错误，可空字段只在转换成功后发布。
func setScalarFromString(fv reflect.Value, raw string) error {
	switch fv.Kind() {
	case reflect.Pointer:
		value := reflect.New(fv.Type().Elem())
		if err := setScalarFromString(value.Elem(), raw); err != nil {
			return err
		}
		fv.Set(value)
	case reflect.String:
		fv.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		fv.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		// 解析阶段核对实际位宽，避免反射赋值把有效的 Redis 文本截断成另一个业务值。
		n, err := strconv.ParseInt(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return err
		}
		fv.SetFloat(f)
	default:
		return fmt.Errorf("不支持的字段类型 %v（HASH 模式仅支持标量；复杂类型请用 JSON 模式）", fv.Kind())
	}
	return nil
}

func isNumericKind(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	default:
		return false
	}
}

// ─────────────────────────── tag 解析 helper ───────────────────────────

// splitTag 按逗号切分 tag，去空白与空段。
func splitTag(s string) []string {
	raw := strings.Split(s, ",")
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// splitKV 把 "k=v" 切成 (k, v)；无 `=` 则 v 为空。
func splitKV(s string) (string, string) {
	if k, v, ok := strings.Cut(s, "="); ok {
		return strings.TrimSpace(k), strings.TrimSpace(v)
	}
	return strings.TrimSpace(s), ""
}

// intToString int64 → 十进制串（query.go itoa 用，避免在多处 import strconv）。
func intToString(n int64) string {
	return strconv.FormatInt(n, 10)
}
