package search

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

// actuator.go —— SearchActuator：封装 RediSearch（FT.*）与 RedisJSON（JSON.*）读写查询。
// （对照 Rust search/actuator.rs 的 SearchActuator<T>）
//
// 红线（对照 Rust）：
//   - capability 探测：缺 FT（或 JSON 模式缺 ReJSON）→ 明确错误，不是一串协议错；
//   - 索引校验以 FT.INFO 实测为准（归一化比较），IndexPolicy{ValidateOnly|CreateIfMissing|
//     RecreateExplicitly}，**禁自动 DROP**：发现漂移 ValidateOnly 报错带 diff，Recreate 必须显式选择。
//
// 【命令通道】go-redis 无 FT/JSON 高层 API，全部用 client.Do(ctx, args...).Result() 发原始命令，
// 返回 interface{}，由本文件的 resp 解析 helper 归一化（兼容 RESP2 数组 / RESP3 map）。

// IndexPolicy 索引存在性/漂移处理策略（对照 Rust IndexPolicy；禁自动 DROP）。
type IndexPolicy int

const (
	// ValidateOnly 只校验：索引必须存在且 schema 与 meta 一致，否则报错带 diff。
	ValidateOnly IndexPolicy = iota
	// CreateIfMissing 缺失则创建；存在则校验一致（默认）。
	CreateIfMissing
	// RecreateExplicitly 显式重建：FT.DROPINDEX（不带 DD，保留文档）后重建——唯一允许 DROP 的路径。
	RecreateExplicitly
)

// HASH save Lua（对照 Rust HASH_SAVE_LUA §21.1）：原子 HDEL（现有字段 − 新字段）+ HSET（新字段）。
// KEYS[1]=hash key；ARGV[1]=新字段数 n；ARGV[2..]=f1,v1,f2,v2,...（共 2n 个）。
// 删本次缺失的旧字段（实体字段清空时旧值不残留被索引），再覆盖写新字段。
const hashSaveLua = `
local n = tonumber(ARGV[1])
local keep = {}
for i = 0, n - 1 do keep[ARGV[2 + i * 2]] = true end
local existing = redis.call('HKEYS', KEYS[1])
for _, k in ipairs(existing) do
    if not keep[k] then redis.call('HDEL', KEYS[1], k) end
end
if n > 0 then
    local args = {}
    for i = 2, #ARGV do args[#args + 1] = ARGV[i] end
    redis.call('HSET', KEYS[1], unpack(args))
end
return 1
`

// SearchActuator 是类型化搜索执行器（进程内按 T 构建一次，长存复用；对照 Rust SearchActuator<T>）。
// T 由调用方在方法上以泛型传入（Go 无 struct 级类型参数与方法泛型混用的优雅写法，故 T 落在构造 + 方法）。
type SearchActuator[T any] struct {
	client redis.UniversalClient
	meta   *DocMeta
	info   *docInfo
}

// Bind 绑定执行器：meta 反射推导 + 构建期校验 + capability 探测（fail-fast，对照 Rust bind）。
// ARRAY 系不经 FT 索引（JSONPath filter 通道），走 JsonArrayOps——绑错执行器在 Bind 时就拦下。
func Bind[T any](ctx context.Context, client redis.UniversalClient) (*SearchActuator[T], error) {
	info, err := docInfoOf[T]()
	if err != nil {
		return nil, err
	}
	meta := info.meta
	if meta.DataType.IsArray() {
		return nil, configErr("%s 是 ARRAY 模式（%v），请用 NewJsonArrayOps 而非 SearchActuator", meta.Index, meta.DataType)
	}
	// capability：FT._LIST 是 RediSearch 独有的轻量命令——失败即模块缺失（对照 Rust）。
	if err := client.Do(ctx, "FT._LIST").Err(); err != nil {
		return nil, configErr("RediSearch 模块不可用（需 Redis Stack）：%v", err)
	}
	if meta.DataType == TypeJSON {
		// JSON.TYPE 对缺失 key 返回 nil；缺 ReJSON 模块报 unknown command。
		// 非 unknown command 的错误（网络/权限/超时）不静默忽略——上抛（对照 Rust 第11轮 §六 P2）。
		err := client.Do(ctx, "JSON.TYPE", "__nasa_probe__").Err()
		if err != nil && err != redis.Nil {
			if strings.Contains(strings.ToLower(err.Error()), "unknown command") {
				return nil, configErr("RedisJSON 模块不可用（JSON DataType 需要）：%v", err)
			}
			return nil, redisErr(err, "JSON capability 探测失败")
		}
	}
	return &SearchActuator[T]{client: client, meta: meta, info: info}, nil
}

// Meta 返回执行器使用的文档元数据快照。
//
// 业务作用：供调用者核对当前索引与键布局，保护执行器持有的原定义。
// 参数说明: 无。
// 返回：返回由调用方持有的独立快照，修改字段不会影响执行器或其它绑定。
func (a *SearchActuator[T]) Meta() *DocMeta {
	return a.meta.detached()
}

// ─────────────────────────── 索引管理 ───────────────────────────

// EnsureIndex 按策略确保索引（校验以 FT.INFO 实测为准；漂移 diff 进错误文本；对照 Rust ensure_index）。
func (a *SearchActuator[T]) EnsureIndex(ctx context.Context, policy IndexPolicy) error {
	exists, err := a.IndexExists(ctx)
	if err != nil {
		return err
	}
	switch policy {
	case ValidateOnly:
		if !exists {
			return configErr("索引 %s 不存在（ValidateOnly）", a.meta.Index)
		}
		return a.validateSchema(ctx)
	case CreateIfMissing:
		if exists {
			return a.validateSchema(ctx)
		}
		return a.createIndex(ctx)
	case RecreateExplicitly:
		if exists {
			// 唯一允许 DROP 的路径（显式选择；不带 DD = 保留文档数据）。
			if err := a.client.Do(ctx, "FT.DROPINDEX", a.meta.Index).Err(); err != nil {
				return redisErr(err, "FT.DROPINDEX 失败")
			}
		}
		return a.createIndex(ctx)
	}
	return nil
}

// IndexExists 索引是否存在（FT.INFO；对照 Rust index_exists）。只识别明确的“未知索引”判不存在，其余错误上抛。
func (a *SearchActuator[T]) IndexExists(ctx context.Context) (bool, error) {
	err := a.client.Do(ctx, "FT.INFO", a.meta.Index).Err()
	if err == nil {
		return true, nil
	}
	// 只认 Redis 明确的“未知索引”才判不存在（对齐 Rust：权限/模块/参数错误文本可能含 index，会误判后误建索引）。
	if isUnknownIndexError(err) {
		return false, nil
	}
	return false, redisErr(err, "FT.INFO 失败")
}

func (a *SearchActuator[T]) createIndex(ctx context.Context) error {
	on := "JSON"
	if a.meta.DataType == TypeHash {
		on = "HASH"
	}
	args := []any{"FT.CREATE", a.meta.Index, "ON", on, "PREFIX", 1, a.meta.LiteralPrefix(), "SCHEMA"}
	for _, s := range a.meta.SchemaArgs() {
		args = append(args, s)
	}
	if err := a.client.Do(ctx, args...).Err(); err != nil {
		return redisErr(err, "FT.CREATE 失败")
	}
	return nil
}

// DropIndex 删除索引（对照 Rust drop_index）。deleteDocuments=true → FT.DROPINDEX DD（连同删被索引文档）。
// **幂等**：索引本不存在视为清理成功（对齐 Rust 复审 P2）。其余错误仍上抛。
func (a *SearchActuator[T]) DropIndex(ctx context.Context, deleteDocuments bool) error {
	args := []any{"FT.DROPINDEX", a.meta.Index}
	if deleteDocuments {
		args = append(args, "DD")
	}
	err := a.client.Do(ctx, args...).Err()
	if err == nil || isUnknownIndexError(err) {
		return nil
	}
	return redisErr(err, "FT.DROPINDEX 失败")
}

// validateSchema 将 Redis 返回的索引定义与当前文档声明比较。
//
// 业务作用：检查已存在索引覆盖的文档类型、前缀、字段来源及可见修饰。
// 参数说明:
//   - ctx：读取 Redis 索引定义使用的取消和期限。
//
// 返回：可辨认的索引定义一致时成功；Redis 查询错误或字段漂移时拒绝，不修改索引。
func (a *SearchActuator[T]) validateSchema(ctx context.Context) error {
	raw, err := a.client.Do(ctx, "FT.INFO", a.meta.Index).Result()
	if err != nil {
		return redisErr(err, "FT.INFO 失败")
	}
	prof := normalizeIndex(raw)
	idx := a.meta.Index
	drift := func(m string) error {
		return configErr("索引 %s schema 漂移：%s（禁自动 DROP，需 RecreateExplicitly）", idx, m)
	}

	// ① ON HASH/JSON
	wantKT := "JSON"
	if a.meta.DataType == TypeHash {
		wantKT = "HASH"
	}
	if prof.keyType != "" && !strings.EqualFold(prof.keyType, wantKT) {
		return drift("ON 类型期望 " + wantKT + " 实际 " + prof.keyType)
	}
	// ② PREFIX：实测 prefixes 必须含我们声明的 literal head
	wantPrefix := a.meta.LiteralPrefix()
	if len(prof.prefixes) > 0 {
		found := false
		for _, p := range prof.prefixes {
			if p == wantPrefix {
				found = true
				break
			}
		}
		if !found {
			return drift("PREFIX 期望含 " + strconv.Quote(wantPrefix) + " 实际 " + strings.Join(prof.prefixes, ","))
		}
	}
	// ③ + ④ 逐字段
	for i := range a.meta.Fields {
		f := &a.meta.Fields[i]
		alias := f.AliasOrName()
		wantTy := fieldKindToFT(f.Ftype.Kind)
		ai, ok := prof.attrs[alias]
		if !ok {
			return drift("缺字段 " + strconv.Quote(alias))
		}
		// 同名同型的别名仍可能来自其它字段，误用会让读取和条件删除选中不同文档。
		if wantSource := a.meta.indexFieldSource(f); ai.identifier != "" && ai.identifier != wantSource {
			return drift("字段 " + strconv.Quote(alias) + " 来源期望 " + strconv.Quote(wantSource) + " 实际 " + strconv.Quote(ai.identifier))
		}
		if !strings.EqualFold(ai.ftype, wantTy) {
			return drift("字段 " + strconv.Quote(alias) + " 类型期望 " + wantTy + " 实际 " + ai.ftype)
		}
		if f.Ftype.Kind != KindGeo && f.Ftype.Sortable != ai.sortable {
			return drift("字段 " + strconv.Quote(alias) + " SORTABLE 不一致")
		}
		switch f.Ftype.Kind {
		case KindTag:
			if f.Ftype.HasSeparator && ai.separator != "" && string(f.Ftype.Separator) != ai.separator {
				return drift("字段 " + strconv.Quote(alias) + " SEPARATOR 不一致")
			}
			if f.Ftype.CaseSensitive != ai.caseSensitive {
				return drift("字段 " + strconv.Quote(alias) + " CASESENSITIVE 不一致")
			}
		case KindText:
			if ai.hasWeight && (ai.weight-f.Ftype.Weight > 1e-6 || f.Ftype.Weight-ai.weight > 1e-6) {
				return drift("字段 " + strconv.Quote(alias) + " WEIGHT 不一致")
			}
			if f.Ftype.NoStem != ai.noStem {
				return drift("字段 " + strconv.Quote(alias) + " NOSTEM 不一致")
			}
			if f.Ftype.NoIndex != ai.noIndex {
				return drift("字段 " + strconv.Quote(alias) + " NOINDEX 不一致")
			}
		case KindNumeric:
			if f.Ftype.NoIndex != ai.noIndex {
				return drift("字段 " + strconv.Quote(alias) + " NOINDEX 不一致")
			}
		}
	}
	return nil
}

// ─────────────────────────── 写入 / id 直达（对照 Rust save/findById）───────────────────────────

// keyFor 实体路径算 key：无占位符 fast path = prefix + id；占位符模式从 placeholder_parts 取动态段。
func (a *SearchActuator[T]) keyFor(doc *T) (string, error) {
	v := reflect.ValueOf(doc)
	id := a.info.idOf(v)
	if a.meta.HasPlaceholder() {
		return a.meta.KeyOfParts(a.info.placeholderParts(v), id)
	}
	return a.meta.KeyOf(id)
}

// Save 保存单文档（HASH：HASH_SAVE_LUA 原子覆盖；JSON：JSON.SET $）。
func (a *SearchActuator[T]) Save(ctx context.Context, doc *T) error {
	key, err := a.keyFor(doc)
	if err != nil {
		return err
	}
	return a.saveAt(ctx, key, doc)
}

func (a *SearchActuator[T]) saveAt(ctx context.Context, key string, doc *T) error {
	args, err := a.buildSaveArgs(key, doc)
	if err != nil {
		return err
	}
	if err := a.client.Do(ctx, args...).Err(); err != nil {
		return redisErr(err, "保存文档失败")
	}
	return nil
}

// buildSaveArgs 构造单文档落盘命令参数（Save / SaveAll 共用）。
func (a *SearchActuator[T]) buildSaveArgs(key string, doc *T) ([]any, error) {
	v := reflect.ValueOf(doc)
	if a.meta.DataType == TypeHash {
		fields := a.info.toFields(v)
		// EVAL hashSaveLua 1 key n f1 v1 f2 v2 ...
		args := []any{"EVAL", hashSaveLua, 1, key, len(fields)}
		for _, fv := range fields {
			args = append(args, fv[0], fv[1])
		}
		return args, nil
	}
	// JSON 模式：序列化整文档，JSON.SET key $ body。用 toJSONOmitNull 递归剔除 null 成员
	// （NON_NULL 语义），与 Rust to_json_omit_null / Java @JsonInclude(NON_NULL) 跨语言字节对齐。
	body, err := toJSONOmitNull(*doc)
	if err != nil {
		return nil, err
	}
	return []any{"JSON.SET", key, "$", string(body)}, nil
}

// SaveAll 批量保存（用 go-redis Pipeline 单次 flush；对照 Rust save_all 的 PipelineSession 分片）。
// 逐结果检查 surface 服务端错误。
func (a *SearchActuator[T]) SaveAll(ctx context.Context, docs []T) (int, error) {
	if len(docs) == 0 {
		return 0, nil
	}
	pipe := a.client.Pipeline()
	cmds := make([]*redis.Cmd, 0, len(docs))
	for i := range docs {
		key, err := a.keyFor(&docs[i])
		if err != nil {
			return 0, err
		}
		args, err := a.buildSaveArgs(key, &docs[i])
		if err != nil {
			return 0, err
		}
		cmds = append(cmds, pipe.Do(ctx, args...))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		// Exec 返回首个错误；下方逐条检查给更精确定位。
		for _, c := range cmds {
			if e := c.Err(); e != nil && e != redis.Nil {
				return 0, redisErr(e, "批量保存某条失败")
			}
		}
		return 0, redisErr(err, "批量保存 pipeline 失败")
	}
	return len(docs), nil
}

// FindByID id 直达读取（不经 FT.SEARCH；对照 Rust find_by_id）。占位符模式 KeyOf 内部报错引导 FindByParts。
func (a *SearchActuator[T]) FindByID(ctx context.Context, id string) (*T, error) {
	key, err := a.meta.KeyOf(id)
	if err != nil {
		return nil, err
	}
	return a.findAt(ctx, key)
}

// FindByParts parts 直达读取（占位符模式；对照 Rust find_by_parts）。
func (a *SearchActuator[T]) FindByParts(ctx context.Context, parts []string, id string) (*T, error) {
	key, err := a.meta.KeyOfParts(parts, id)
	if err != nil {
		return nil, err
	}
	return a.findAt(ctx, key)
}

func (a *SearchActuator[T]) findAt(ctx context.Context, key string) (*T, error) {
	if a.meta.DataType == TypeHash {
		m, err := a.client.HGetAll(ctx, key).Result()
		if err != nil {
			return nil, redisErr(err, "HGETALL 失败")
		}
		if len(m) == 0 {
			return nil, nil
		}
		out := new(T)
		if err := a.info.fromFields(reflect.ValueOf(out).Elem(), m); err != nil {
			return nil, err
		}
		return out, nil
	}
	// JSON.GET key $ 返回数组包裹 [{...}]（或 nil）。
	raw, err := a.client.Do(ctx, "JSON.GET", key, "$").Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, redisErr(err, "JSON.GET 失败")
	}
	s, ok := asString(raw)
	if !ok || s == "" || s == "null" {
		return nil, nil
	}
	var arr []T
	if err := json.Unmarshal([]byte(s), &arr); err != nil {
		return nil, codecErr("JSON 解码失败: %v", err)
	}
	if len(arr) == 0 {
		return nil, nil
	}
	out := arr[len(arr)-1]
	return &out, nil
}

// RemoveByID id 直达删除（占位符模式报错引导 RemoveByParts）。
func (a *SearchActuator[T]) RemoveByID(ctx context.Context, id string) (bool, error) {
	key, err := a.meta.KeyOf(id)
	if err != nil {
		return false, err
	}
	n, err := a.client.Del(ctx, key).Result()
	if err != nil {
		return false, redisErr(err, "DEL 失败")
	}
	return n > 0, nil
}

// RemoveByParts parts 直达删除（占位符模式）。
func (a *SearchActuator[T]) RemoveByParts(ctx context.Context, parts []string, id string) (bool, error) {
	key, err := a.meta.KeyOfParts(parts, id)
	if err != nil {
		return false, err
	}
	n, err := a.client.Del(ctx, key).Result()
	if err != nil {
		return false, redisErr(err, "DEL 失败")
	}
	return n > 0, nil
}

// ExistsByID id 是否存在（对照 Rust exists_by_id）——EXISTS key，不反序列化整文档。
func (a *SearchActuator[T]) ExistsByID(ctx context.Context, id string) (bool, error) {
	key, err := a.meta.KeyOf(id)
	if err != nil {
		return false, err
	}
	n, err := a.client.Exists(ctx, key).Result()
	if err != nil {
		return false, redisErr(err, "EXISTS 失败")
	}
	return n > 0, nil
}

// JSONNumIncrBy JSON.NUMINCRBY 整数 delta（id 直达；对照 Rust json_num_incr_by）。仅 JSON 模式。
// 返回 RedisJSON 回的结果串（如 "[6]"）。
func (a *SearchActuator[T]) JSONNumIncrBy(ctx context.Context, id, jsonPath string, delta int64) (string, error) {
	if a.meta.DataType == TypeHash {
		return "", configErr("JSONNumIncrBy 仅 JSON 模式可用（当前 Hash 模式）")
	}
	key, err := a.meta.KeyOf(id)
	if err != nil {
		return "", err
	}
	raw, err := a.client.Do(ctx, "JSON.NUMINCRBY", key, jsonPath, delta).Result()
	if err != nil {
		return "", redisErr(err, "JSON.NUMINCRBY 失败")
	}
	s, _ := asString(raw)
	return s, nil
}

// ─────────────────────────── FT.SEARCH 查询族 ───────────────────────────

// Find 查询（AST 渲染 → FT.SEARCH → 逐文档解码；对照 Rust find）。
func (a *SearchActuator[T]) Find(ctx context.Context, q *Query) ([]T, error) {
	expr, err := q.Render(a.meta)
	if err != nil {
		return nil, err
	}
	if expr == "" {
		return nil, nil // MATCH_NONE 哨兵：匹配空集，不打 FT.SEARCH
	}
	args := []any{"FT.SEARCH", a.meta.Index, expr}
	rargs, err := q.RenderArgs(a.meta)
	if err != nil {
		return nil, err
	}
	for _, s := range rargs {
		args = append(args, s)
	}
	args = append(args, "DIALECT", 2) // 恒发 DIALECT 2（对齐 Rust，高级查询语义一致）
	raw, err := a.client.Do(ctx, args...).Result()
	if err != nil {
		return nil, redisErr(err, "FT.SEARCH 失败")
	}
	return a.parseSearch(raw)
}

// FindOne 查首个匹配（对照 Rust find_one）——内部 LIMIT 0 1。
func (a *SearchActuator[T]) FindOne(ctx context.Context, q *Query) (*T, error) {
	one := q.Limit(0, 1)
	rows, err := a.Find(ctx, &one)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

// Exists 是否有匹配（对照 Rust exists）——Count>0。
func (a *SearchActuator[T]) Exists(ctx context.Context, q *Query) (bool, error) {
	n, err := a.Count(ctx, q)
	return n > 0, err
}

// Count 计数（LIMIT 0 0：只回 total；对照 Rust count）。
func (a *SearchActuator[T]) Count(ctx context.Context, q *Query) (uint64, error) {
	expr, err := q.Render(a.meta)
	if err != nil {
		return 0, err
	}
	if expr == "" {
		return 0, nil // MATCH_NONE 哨兵
	}
	raw, err := a.client.Do(ctx, "FT.SEARCH", a.meta.Index, expr, "LIMIT", 0, 0, "DIALECT", 2).Result()
	if err != nil {
		return 0, redisErr(err, "FT.SEARCH 计数失败")
	}
	// RESP2：[total, ...]；RESP3 Map：total_results 字段。
	if arr, ok := raw.([]interface{}); ok && len(arr) > 0 {
		if n, ok := valueToU64(arr[0]); ok {
			return n, nil
		}
	}
	if m := asMap(raw); m != nil {
		if v, ok := mapGet(m, "total_results"); ok {
			if n, ok := valueToU64(v); ok {
				return n, nil
			}
		}
	}
	return 0, configErr("FT.SEARCH 计数响应形态异常")
}

// FindKeys 查匹配文档的 id（NOCONTENT；对照 Rust find_keys）。占位符 prefix 模式拒绝。
// 未显式 limit 时用 LIMIT 0 1000000（避免默认 10 静默少取）。key 经 LiteralPrefix 反推 id。
func (a *SearchActuator[T]) FindKeys(ctx context.Context, q *Query) ([]string, error) {
	offset, limit := 0, 1_000_000
	if q.IsLimitExplicit() {
		offset, limit = q.EffectiveOffset(), q.EffectiveLimit()
	}
	return a.searchKeys(ctx, q, offset, limit)
}

func (a *SearchActuator[T]) searchKeys(ctx context.Context, q *Query, offset, limit int) ([]string, error) {
	if a.meta.HasPlaceholder() {
		return nil, configErr("FindKeys/Remove(query) 不支持占位符 prefix 模式（key 无法反推 id）")
	}
	expr, err := q.Render(a.meta)
	if err != nil {
		return nil, err
	}
	if expr == "" {
		return nil, nil // MATCH_NONE 哨兵
	}
	// 复用 RenderArgs（保留 SORTBY + 排序字段 SORTABLE 校验），offset/limit 由调用方覆盖。
	qForKeys := q.Limit(offset, limit)
	args := []any{"FT.SEARCH", a.meta.Index, expr, "NOCONTENT"}
	rargs, err := qForKeys.RenderArgs(a.meta)
	if err != nil {
		return nil, err
	}
	for _, s := range rargs {
		args = append(args, s)
	}
	args = append(args, "DIALECT", 2)
	raw, err := a.client.Do(ctx, args...).Result()
	if err != nil {
		return nil, redisErr(err, "FT.SEARCH NOCONTENT 失败")
	}
	prefix := a.meta.LiteralPrefix()
	keys := parseSearchKeys(raw)
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = strings.TrimPrefix(k, prefix)
	}
	return out, nil
}

// Remove 按查询批量删除（对照 Rust remove）：循环 LIMIT 0 1000000 拉 key、每 1000 个 DEL 一批；
// 本轮有命中但实际删 0 → 提前退出（防索引滞后/并发写无限循环）。返回删除总数。
func (a *SearchActuator[T]) Remove(ctx context.Context, q *Query) (uint64, error) {
	prefix := a.meta.LiteralPrefix()
	var total uint64
	for {
		ids, err := a.searchKeys(ctx, q, 0, 1_000_000)
		if err != nil {
			return total, err
		}
		if len(ids) == 0 {
			break
		}
		var deleted uint64
		for start := 0; start < len(ids); start += 1000 {
			end := start + 1000
			if end > len(ids) {
				end = len(ids)
			}
			keys := make([]string, 0, end-start)
			for _, id := range ids[start:end] {
				keys = append(keys, prefix+id)
			}
			n, err := a.client.Del(ctx, keys...).Result()
			if err != nil {
				return total, redisErr(err, "DEL 失败")
			}
			deleted += uint64(n)
		}
		total += deleted
		if deleted == 0 {
			break // 命中但删 0：索引滞后/并发，防死循环（对照 Rust）
		}
	}
	return total, nil
}

// Aggregate FT.AGGREGATE（对照 Rust aggregate）：Query 出过滤表达式 + Aggregate 出聚合管道，
// 返回结果行（列名→值）。
func (a *SearchActuator[T]) Aggregate(ctx context.Context, q *Query, agg *Aggregate) ([]map[string]string, error) {
	expr, err := q.Render(a.meta)
	if err != nil {
		return nil, err
	}
	if expr == "" {
		return nil, nil // MATCH_NONE 哨兵
	}
	args := []any{"FT.AGGREGATE", a.meta.Index, expr}
	aargs, err := agg.RenderArgs(a.meta)
	if err != nil {
		return nil, err
	}
	for _, s := range aargs {
		args = append(args, s)
	}
	args = append(args, "DIALECT", 2)
	raw, err := a.client.Do(ctx, args...).Result()
	if err != nil {
		return nil, redisErr(err, "FT.AGGREGATE 失败")
	}
	// RESP3 Map：{total_results, results:[{extra_attributes:{...}},...]}
	if m := asMap(raw); m != nil {
		var out []map[string]string
		if v, ok := mapGet(m, "results"); ok {
			if rows, ok := v.([]interface{}); ok {
				for _, row := range rows {
					out = append(out, resp3RowFields(row))
				}
			}
		}
		return out, nil
	}
	// RESP2：[total, [k1,v1,...], [..], ...]
	arr, ok := raw.([]interface{})
	if !ok {
		return nil, configErr("FT.AGGREGATE 响应形态异常（非 RESP2 数组/RESP3 Map）")
	}
	var out []map[string]string
	for i := 1; i < len(arr); i++ { // [0] = 组数
		kv, ok := arr[i].([]interface{})
		if !ok {
			continue
		}
		out = append(out, kvPairsToMap(kv))
	}
	return out, nil
}

// parseSearch 解析 FT.SEARCH 响应（对照 Rust parse_search）。
// RESP2：[total, key1, [f1,v1,...], key2, [..], ...]；RESP3 Map：{results:[{extra_attributes:{...}}]}。
func (a *SearchActuator[T]) parseSearch(raw interface{}) ([]T, error) {
	if m := asMap(raw); m != nil {
		var out []T
		if v, ok := mapGet(m, "results"); ok {
			if rows, ok := v.([]interface{}); ok {
				for _, row := range rows {
					item, err := a.mapToItem(resp3RowFields(row))
					if err != nil {
						return nil, err
					}
					out = append(out, item)
				}
			}
		}
		return out, nil
	}
	arr, ok := raw.([]interface{})
	if !ok {
		return nil, configErr("FT.SEARCH 响应形态异常（非 RESP2 数组/RESP3 Map）")
	}
	var out []T
	i := 1 // [0] = total
	for i < len(arr) {
		// arr[i] = key（跳过），arr[i+1] = fields 数组
		if i+1 >= len(arr) {
			break
		}
		fields, ok := arr[i+1].([]interface{})
		if !ok {
			break
		}
		item, err := a.mapToItem(kvPairsToMap(fields))
		if err != nil {
			return nil, err
		}
		out = append(out, item)
		i += 2
	}
	return out, nil
}

// mapToItem 把单文档 field→value 表转为 T（对照 Rust map_to_item）。
func (a *SearchActuator[T]) mapToItem(m map[string]string) (T, error) {
	var item T
	if a.meta.DataType == TypeHash {
		if err := a.info.fromFields(reflect.ValueOf(&item).Elem(), m); err != nil {
			return item, err
		}
		return item, nil
	}
	// JSON 模式：文档在 "$" 字段（整文档 JSON 串）；缺 `$` 回退取首个字段值（对照 Rust parseJsonRow）。
	raw, ok := m["$"]
	if !ok {
		for _, v := range m {
			raw = v
			ok = true
			break
		}
	}
	if !ok {
		return item, configErr("FT.SEARCH(JSON) 无任何字段可解")
	}
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		return item, codecErr("JSON 解码失败: %v", err)
	}
	return item, nil
}

// ─────────────────────────── 响应解析 helper（RESP2 数组 / RESP3 Map 双形态）───────────────────────────

// isUnknownIndexError 是否“未知索引”（对齐 Rust：Unknown Index name / no such index）。
func isUnknownIndexError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unknown index name") || strings.Contains(msg, "no such index")
}

// asString 把 go-redis 返回的标量归一成 string（BulkString/SimpleString 都是 Go string；数字也归一）。
func asString(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
	default:
		return "", false
	}
}

// asMap 把 RESP3 map 形态归一成 map[string]interface{}（go-redis 把 RESP3 map 解成 map[interface{}]interface{}）。
// 非 map 返回 nil。
func asMap(v interface{}) map[string]interface{} {
	switch x := v.(type) {
	case map[interface{}]interface{}:
		out := make(map[string]interface{}, len(x))
		for k, val := range x {
			if ks, ok := asString(k); ok {
				out[ks] = val
			}
		}
		return out
	case map[string]interface{}:
		return x
	default:
		return nil
	}
}

// mapGet 从归一化 map 取值（键已是 string）。
func mapGet(m map[string]interface{}, key string) (interface{}, bool) {
	v, ok := m[key]
	return v, ok
}

// valueToU64 把计数类值归一成 u64（RediSearch 8 RESP3 total_results 可能是 Int/Double/字符串）。
func valueToU64(v interface{}) (uint64, bool) {
	switch x := v.(type) {
	case int64:
		if x >= 0 {
			return uint64(x), true
		}
	case float64:
		if x >= 0 {
			return uint64(x), true
		}
	case string:
		if n, err := strconv.ParseUint(strings.TrimSpace(x), 10, 64); err == nil {
			return n, true
		}
	case []byte:
		if n, err := strconv.ParseUint(strings.TrimSpace(string(x)), 10, 64); err == nil {
			return n, true
		}
	}
	return 0, false
}

// kvPairsToMap 把平铺 [k1,v1,k2,v2,...] 转为 map[string]string（RESP2 fields 数组）。
func kvPairsToMap(kv []interface{}) map[string]string {
	m := make(map[string]string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		k, _ := asString(kv[i])
		val, _ := asString(kv[i+1])
		m[k] = val
	}
	return m
}

// resp3RowFields 从 RESP3 单行结果（Map，含 extra_attributes/attributes 子 Map）提取 field→value 表。
// 行形态：{id, extra_attributes:{f1:v1,...}, values:[...]}（带 attributes 回退键，对照 Rust 第15轮 P1-7）。
func resp3RowFields(row interface{}) map[string]string {
	m := asMap(row)
	if m == nil {
		return map[string]string{}
	}
	fields, ok := mapGet(m, "extra_attributes")
	if !ok {
		fields, ok = mapGet(m, "attributes")
	}
	if !ok {
		return map[string]string{}
	}
	fm := asMap(fields)
	if fm == nil {
		return map[string]string{}
	}
	out := make(map[string]string, len(fm))
	for k, v := range fm {
		s, _ := asString(v)
		out[k] = s
	}
	return out
}

// parseSearchKeys 从 FT.SEARCH ... NOCONTENT 响应取 key 列表（对照 Rust parse_search_keys）。
// RESP2：[total, k1, k2, ...]；RESP3 Map：results 数组每行 {id, ...} 取 id。
func parseSearchKeys(raw interface{}) []string {
	if m := asMap(raw); m != nil {
		var out []string
		if v, ok := mapGet(m, "results"); ok {
			if rows, ok := v.([]interface{}); ok {
				for _, row := range rows {
					if rm := asMap(row); rm != nil {
						if idv, ok := mapGet(rm, "id"); ok {
							if s, ok := asString(idv); ok {
								out = append(out, s)
							}
						}
					}
				}
			}
		}
		return out
	}
	if arr, ok := raw.([]interface{}); ok {
		out := make([]string, 0, len(arr))
		for i := 1; i < len(arr); i++ { // [0] = total
			if s, ok := asString(arr[i]); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func fieldKindToFT(k FieldKind) string {
	switch k {
	case KindTag:
		return "TAG"
	case KindText:
		return "TEXT"
	case KindNumeric:
		return "NUMERIC"
	case KindGeo:
		return "GEO"
	default:
		return ""
	}
}

// ─────────────────────────── FT.INFO 归一化（对照 Rust normalize_index）───────────────────────────

// attrInfo 一个字段的 FT.INFO 实测画像。
type attrInfo struct {
	identifier    string
	ftype         string
	sortable      bool
	noStem        bool
	noIndex       bool
	caseSensitive bool
	hasWeight     bool
	weight        float64
	separator     string
}

// indexProfile FT.INFO 归一化后的整索引画像。
type indexProfile struct {
	keyType  string
	prefixes []string
	attrs    map[string]attrInfo
}

// infoPairs 把 FT.INFO 一层归一成 (key,value) 对序列——RESP2 平铺数组（成对取）/ RESP3 Map 双形态。
func infoPairs(v interface{}) [][2]interface{} {
	if m := asMap(v); m != nil {
		out := make([][2]interface{}, 0, len(m))
		for k, val := range m {
			out = append(out, [2]interface{}{k, val})
		}
		return out
	}
	if arr, ok := v.([]interface{}); ok {
		out := make([][2]interface{}, 0, len(arr)/2)
		for i := 0; i+1 < len(arr); i += 2 {
			out = append(out, [2]interface{}{arr[i], arr[i+1]})
		}
		return out
	}
	return nil
}

// normalizeIndex FT.INFO → indexProfile（RESP2 平铺数组 / RESP3 Map 双形态；对照 Rust normalize_index）。
func normalizeIndex(info interface{}) indexProfile {
	prof := indexProfile{attrs: map[string]attrInfo{}}
	for _, kv := range infoPairs(info) {
		k, _ := asString(kv[0])
		switch k {
		case "index_definition":
			for _, dkv := range infoPairs(kv[1]) {
				dk, _ := asString(dkv[0])
				switch dk {
				case "key_type":
					prof.keyType, _ = asString(dkv[1])
				case "prefixes":
					if ps, ok := dkv[1].([]interface{}); ok {
						for _, p := range ps {
							if s, ok := asString(p); ok {
								prof.prefixes = append(prof.prefixes, s)
							}
						}
					}
				}
			}
		case "attributes", "fields":
			if attrs, ok := kv[1].([]interface{}); ok {
				for _, attr := range attrs {
					if alias, ai, ok := parseAttrValue(attr); ok {
						prof.attrs[alias] = ai
					}
				}
			}
		}
	}
	return prof
}

// applyFlag 应用一个独立 flag token 到 attrInfo（SORTABLE/NOSTEM/NOINDEX/CASESENSITIVE，其余跳过）。
func applyFlag(ai *attrInfo, flag string) {
	switch strings.ToUpper(flag) {
	case "SORTABLE":
		ai.sortable = true
	case "NOSTEM":
		ai.noStem = true
	case "NOINDEX":
		ai.noIndex = true
	case "CASESENSITIVE":
		ai.caseSensitive = true
	}
}

// parseAttrValue 提取 FT.INFO 中的单个字段定义。
//
// 业务作用：在 RESP2 和 RESP3 下独立保留查询别名与索引字段物理来源。
// 参数说明:
//   - attr：Redis 返回的字段信息。
//
// 返回：可识别字段时返回查询名称、可见的物理来源及字段配置，否则返回 false。
func parseAttrValue(attr interface{}) (string, attrInfo, bool) {
	var ai attrInfo
	var alias string
	// RESP3：attribute 是 Map，独立 flag 在 flags 子数组。
	if m := asMap(attr); m != nil {
		for _, kv := range infoPairs(attr) {
			k, _ := asString(kv[0])
			switch strings.ToUpper(k) {
			case "ATTRIBUTE", "ALIAS":
				alias, _ = asString(kv[1])
			case "IDENTIFIER":
				ai.identifier, _ = asString(kv[1])
			case "TYPE":
				ai.ftype, _ = asString(kv[1])
			case "WEIGHT":
				if w, ok := valueToF64(kv[1]); ok {
					ai.weight, ai.hasWeight = w, true
				}
			case "SEPARATOR":
				ai.separator, _ = asString(kv[1])
			case "FLAGS":
				if flags, ok := kv[1].([]interface{}); ok {
					for _, f := range flags {
						if s, ok := asString(f); ok {
							applyFlag(&ai, s)
						}
					}
				}
			}
		}
		key := alias
		if key == "" {
			key = ai.identifier
		}
		if key == "" {
			return "", ai, false
		}
		return key, ai, true
	}
	// RESP2：平铺数组——单 token 推进（成对迭代会把 SORTABLE 当 key 吃掉后一个 token）。
	kv, ok := attr.([]interface{})
	if !ok {
		return "", ai, false
	}
	i := 0
	for i < len(kv) {
		tok, ok := asString(kv[i])
		if !ok {
			i++
			continue
		}
		switch strings.ToUpper(tok) {
		case "ATTRIBUTE", "ALIAS":
			if i+1 < len(kv) {
				alias, _ = asString(kv[i+1])
			}
			i += 2
		case "IDENTIFIER":
			if i+1 < len(kv) {
				ai.identifier, _ = asString(kv[i+1])
			}
			i += 2
		case "TYPE":
			if i+1 < len(kv) {
				ai.ftype, _ = asString(kv[i+1])
			}
			i += 2
		case "WEIGHT":
			if i+1 < len(kv) {
				if w, ok := valueToF64(kv[i+1]); ok {
					ai.weight, ai.hasWeight = w, true
				}
			}
			i += 2
		case "SEPARATOR":
			if i+1 < len(kv) {
				ai.separator, _ = asString(kv[i+1])
			}
			i += 2
		case "PHONETIC":
			i += 2 // 暂不参与漂移比对
		case "SORTABLE", "NOSTEM", "NOINDEX", "CASESENSITIVE":
			applyFlag(&ai, tok)
			i++
		default:
			i++ // UNF/NOFREQS/INDEXMISSING 等跳过
		}
	}
	key := alias
	if key == "" {
		key = ai.identifier
	}
	if key == "" {
		return "", ai, false
	}
	return key, ai, true
}

// valueToF64 取浮点（RESP3 下 WEIGHT 是 Double、RESP2 下是字符串）。
func valueToF64(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case string:
		if f, err := strconv.ParseFloat(x, 64); err == nil {
			return f, true
		}
	case []byte:
		if f, err := strconv.ParseFloat(string(x), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}
