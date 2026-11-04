package search

import (
	"context"
	"encoding/json"
	"reflect"

	"github.com/redis/go-redis/v9"
)

// array.go —— JSON_ARRAY / JSON_ARRAY_BUCKET 操作（对照 Rust search/array.rs 的 JsonArrayOps）。
//
// 模型（对照 Rust）：
//   - JsonArray：1 个 ARRAY key（prefix + ArrayKey 值拼接）装多个子文档，子文档以 id 在数组内唯一；
//     查询/删除走 RedisJSON JSONPath filter；
//   - JsonArrayBucket：同一组 array key 散到 N 个桶（子文档按 floorMod(JavaStringHash(subId),N) 定桶
//     ——持久化协议，见 DocMeta）；所有桶 key 共享 {body} hash tag 必落同 slot，跨桶操作用 Lua
//     一次 RTT 扫全桶且不触发 CROSSSLOT。
//
// 5 个 Lua 脚本逐字节照搬 Rust array.rs（与 Java/Rust 进程共享 server 端脚本缓存，SHA1 一致）。
// go-redis 的 redis.Script 内建 EVALSHA→NOSCRIPT fallback（对照 Rust redis::Script）。
//
// ⚠ Dragonfly 不支持 `$[?()]` JSONPath 谓词——本模块仅在 Redis Stack（RedisJSON 支持 filter）可用，
// 否则 find/remove/count_in_array 失效。优先用 HASH/JSON 模式（见 doc.go 兼容说明）。
//
// ⚠ ArrayKey/BucketCount 不可变约束：SaveOrReplace 只在当前算出的目标 key 上 DEL+APPEND——
// 业务改了 array key 字段值再保存，旧 key 里旧子文档不会被清（跨 key/slot，CROSSSLOT 阻拦），
// 必须先显式 RemoveSubDoc(旧 parts) 再 Save。

// ───────────────────────── 5 个 Lua（逐字节照搬 Rust array.rs）─────────────────────────

// initOrAppend：key 不存在则 JSON.SET 初始化 array，否则 JSON.ARRAPPEND 追加。单 key，多 value。
const initOrAppend = `if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('JSON.SET', KEYS[1], '$', '[' .. table.concat(ARGV, ',') .. ']')
else
  for i = 1, #ARGV do
    redis.call('JSON.ARRAPPEND', KEYS[1], '$', ARGV[i])
  end
end
return #ARGV
`

// replaceOrAppend：先 JSON.DEL 旧子文档（若 key 存在），再判 key 是否还在，不在则 SET 初始化，在则 ARRAPPEND。
// ARGV[1]=idFilter，ARGV[2]=新子文档 JSON。
const replaceOrAppend = `if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('JSON.DEL', KEYS[1], ARGV[1])
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('JSON.SET', KEYS[1], '$', '[' .. ARGV[2] .. ']')
else
  redis.call('JSON.ARRAPPEND', KEYS[1], '$', ARGV[2])
end
return 1
`

// multiGet：跨桶 JSON.GET filter，返回每桶非空 JSON 字符串的 list（空桶/无命中跳过）。
const multiGet = `local out = {}
for i = 1, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    local s = redis.call('JSON.GET', KEYS[i], ARGV[1])
    if s and s ~= '[]' and s ~= 'null' then
      out[#out+1] = s
    end
  end
end
return out
`

// multiDel：跨桶 JSON.DEL filter，返回总删除子文档数（sum）。
const multiDel = `local total = 0
for i = 1, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    local n = redis.call('JSON.DEL', KEYS[i], ARGV[1])
    if n then total = total + n end
  end
end
return total
`

// multiCount：跨桶 count，cjson.decode 解每桶 GET 结果数子文档数，返回 sum。
const multiCount = `local total = 0
for i = 1, #KEYS do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    local s = redis.call('JSON.GET', KEYS[i], ARGV[1])
    if s and s ~= '[]' and s ~= 'null' then
      local arr = cjson.decode(s)
      total = total + #arr
    end
  end
end
return total
`

// JsonArrayOps 是 JSON 数组操作执行器（对照 Rust JsonArrayOps；仅 ARRAY 系 DataType 可绑定）。
type JsonArrayOps[T any] struct {
	client redis.UniversalClient
	meta   *DocMeta
	info   *docInfo
	// go-redis Script 持有源文本 + SHA1，自动 EVALSHA→NOSCRIPT fallback。
	scInitOrAppend    *redis.Script
	scReplaceOrAppend *redis.Script
	scMultiGet        *redis.Script
	scMultiDel        *redis.Script
	scMultiCount      *redis.Script
}

// NewJsonArrayOps 绑定：meta 反射推导 + 校验（必须 ARRAY 系）+ RedisJSON capability 探测（fail-fast）。
func NewJsonArrayOps[T any](ctx context.Context, client redis.UniversalClient) (*JsonArrayOps[T], error) {
	info, err := docInfoOf[T]()
	if err != nil {
		return nil, err
	}
	meta := info.meta
	if !meta.DataType.IsArray() {
		return nil, configErr("%s 不是 ARRAY 模式（得到 %v）—— JsonArrayOps 仅适用 JsonArray/JsonArrayBucket", meta.Index, meta.DataType)
	}
	// capability：JSON.TYPE 缺 ReJSON 报 unknown command；非 unknown command 错误不静默忽略（对照 Rust 复审 P2）。
	if err := client.Do(ctx, "JSON.TYPE", "__nasa_probe__").Err(); err != nil && err != redis.Nil {
		if contains(err.Error(), "unknown command") {
			return nil, configErr("RedisJSON 模块不可用（ARRAY 模式需要）：%v", err)
		}
		return nil, redisErr(err, "JSON capability 探测失败")
	}
	return &JsonArrayOps[T]{
		client:            client,
		meta:              meta,
		info:              info,
		scInitOrAppend:    redis.NewScript(initOrAppend),
		scReplaceOrAppend: redis.NewScript(replaceOrAppend),
		scMultiGet:        redis.NewScript(multiGet),
		scMultiDel:        redis.NewScript(multiDel),
		scMultiCount:      redis.NewScript(multiCount),
	}, nil
}

// Meta 返回文档元数据。
func (o *JsonArrayOps[T]) Meta() *DocMeta { return o.meta }

// ───────── save 族 ─────────

// Save 追加保存（不查重）：initOrAppend 到实体算出的目标 key（ARRAY=单 key；BUCKET=按 subId 定桶）。
// 同 subId 重复 Save 会产生重复子文档——需要“同 id 覆盖”用 SaveOrReplace（对照 Rust save）。
func (o *JsonArrayOps[T]) Save(ctx context.Context, doc *T) error {
	key, body, err := o.keyAndBody(doc)
	if err != nil {
		return err
	}
	if err := o.scInitOrAppend.Run(ctx, o.client, []string{key}, body).Err(); err != nil {
		return redisErr(err, "INIT_OR_APPEND 失败")
	}
	return nil
}

// SaveOrReplace 替换-或-追加：同 subId 旧子文档先删再追加（replaceOrAppend 单脚本原子；对照 Rust save_or_replace）。
func (o *JsonArrayOps[T]) SaveOrReplace(ctx context.Context, doc *T) error {
	key, body, err := o.keyAndBody(doc)
	if err != nil {
		return err
	}
	v := reflect.ValueOf(doc)
	filter, err := o.idFilter(o.info.idOf(v))
	if err != nil {
		return err
	}
	if err := o.scReplaceOrAppend.Run(ctx, o.client, []string{key}, filter, body).Err(); err != nil {
		return redisErr(err, "REPLACE_OR_APPEND 失败")
	}
	return nil
}

// SaveAll 批量保存：按最终 key 分组（BUCKET 下不同 subId 自然分到不同桶），每组一条 initOrAppend。
// 用 go-redis Pipeline 单次 flush（对照 Rust save_all 的 PipelineSession）。
func (o *JsonArrayOps[T]) SaveAll(ctx context.Context, docs []T) (int, error) {
	if len(docs) == 0 {
		return 0, nil
	}
	// 分组：key → 该 key 下待追加的子文档 JSON 列表。
	grouped := map[string][]string{}
	for i := range docs {
		key, body, err := o.keyAndBody(&docs[i])
		if err != nil {
			return 0, err
		}
		grouped[key] = append(grouped[key], body)
	}
	pipe := o.client.Pipeline()
	cmds := make([]*redis.Cmd, 0, len(grouped))
	for key, bodies := range grouped {
		argv := make([]interface{}, len(bodies))
		for i, b := range bodies {
			argv[i] = b
		}
		cmds = append(cmds, o.scInitOrAppend.Run(ctx, pipe, []string{key}, argv...))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		for _, c := range cmds {
			if e := c.Err(); e != nil && e != redis.Nil {
				return 0, redisErr(e, "批量保存某组失败")
			}
		}
		return 0, redisErr(err, "批量保存 pipeline 失败")
	}
	return len(docs), nil
}

// ───────── 单子文档族（BUCKET 模式直接定位单桶，1 key 1 RTT）─────────

// FindSubDoc 按 subId 查单个子文档。
func (o *JsonArrayOps[T]) FindSubDoc(ctx context.Context, parts []string, subID string) (*T, error) {
	key, err := o.keyForSubDoc(parts, subID)
	if err != nil {
		return nil, err
	}
	filter, err := o.idFilter(subID)
	if err != nil {
		return nil, err
	}
	rows, err := o.jsonGetEntities(ctx, key, filter)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

// ExistsSubDoc 子文档存在性：只判 JSON.GET filter 是否命中，不反序列化（对照 Rust exists_sub_doc）。
func (o *JsonArrayOps[T]) ExistsSubDoc(ctx context.Context, parts []string, subID string) (bool, error) {
	key, err := o.keyForSubDoc(parts, subID)
	if err != nil {
		return false, err
	}
	filter, err := o.idFilter(subID)
	if err != nil {
		return false, err
	}
	chunk, err := o.jsonGetChunk(ctx, key, filter)
	if err != nil {
		return false, err
	}
	return chunkNonEmpty(chunk), nil
}

// RemoveSubDoc 按 subId 删单个子文档，返回删除数（0=不存在）。
func (o *JsonArrayOps[T]) RemoveSubDoc(ctx context.Context, parts []string, subID string) (uint64, error) {
	key, err := o.keyForSubDoc(parts, subID)
	if err != nil {
		return 0, err
	}
	filter, err := o.idFilter(subID)
	if err != nil {
		return 0, err
	}
	return o.jsonDel(ctx, key, filter)
}

// ───────── 全 array 族（BUCKET 模式跨桶 Lua，1 RTT 扫全桶）─────────

// FindInArray 条件查询全 array（query 经 RenderJSONPathFilter，构建期拒 sort/limit；对照 Rust find_in_array）。
func (o *JsonArrayOps[T]) FindInArray(ctx context.Context, parts []string, q *Query) ([]T, error) {
	filter, err := q.RenderJSONPathFilter(o.meta)
	if err != nil {
		return nil, err
	}
	if o.meta.DataType == TypeJSONArrayBucket {
		keys, err := o.meta.AllBucketKeys(parts)
		if err != nil {
			return nil, err
		}
		chunks, err := o.evalMultiGet(ctx, keys, filter)
		if err != nil {
			return nil, err
		}
		var out []T
		for _, chunk := range chunks {
			if !chunkNonEmpty(&chunk) {
				continue
			}
			var rows []T
			if err := json.Unmarshal([]byte(chunk), &rows); err != nil {
				return nil, codecErr("JSON 解码失败: %v", err)
			}
			out = append(out, rows...)
		}
		return out, nil
	}
	key, err := o.meta.ArrayKeyOf(parts)
	if err != nil {
		return nil, err
	}
	return o.jsonGetEntities(ctx, key, filter)
}

// RemoveInArray 条件删除全 array，返回总删除数（对照 Rust remove_in_array）。
func (o *JsonArrayOps[T]) RemoveInArray(ctx context.Context, parts []string, q *Query) (uint64, error) {
	filter, err := q.RenderJSONPathFilter(o.meta)
	if err != nil {
		return 0, err
	}
	if o.meta.DataType == TypeJSONArrayBucket {
		keys, err := o.meta.AllBucketKeys(parts)
		if err != nil {
			return 0, err
		}
		n, err := o.invokeMulti(ctx, o.scMultiDel, keys, filter)
		if err != nil {
			return 0, err
		}
		return clampU64(n), nil
	}
	key, err := o.meta.ArrayKeyOf(parts)
	if err != nil {
		return 0, err
	}
	return o.jsonDel(ctx, key, filter)
}

// CountInArray 条件计数全 array（只数个数，不构造实体；对照 Rust count_in_array）。
func (o *JsonArrayOps[T]) CountInArray(ctx context.Context, parts []string, q *Query) (uint64, error) {
	filter, err := q.RenderJSONPathFilter(o.meta)
	if err != nil {
		return 0, err
	}
	if o.meta.DataType == TypeJSONArrayBucket {
		keys, err := o.meta.AllBucketKeys(parts)
		if err != nil {
			return 0, err
		}
		n, err := o.invokeMulti(ctx, o.scMultiCount, keys, filter)
		if err != nil {
			return 0, err
		}
		return clampU64(n), nil
	}
	key, err := o.meta.ArrayKeyOf(parts)
	if err != nil {
		return 0, err
	}
	chunk, err := o.jsonGetChunk(ctx, key, filter)
	if err != nil {
		return 0, err
	}
	if !chunkNonEmpty(chunk) {
		return 0, nil
	}
	// 解成通用数组数个数（不经 T，省实体构造）。
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(*chunk), &arr); err != nil {
		return 0, codecErr("JSON 解码失败: %v", err)
	}
	return uint64(len(arr)), nil
}

// ───────── 内部工具 ─────────

// keyAndBody 算目标 key（ARRAY=单 key；BUCKET=按 subId 定桶）+ 序列化文档 JSON。
func (o *JsonArrayOps[T]) keyAndBody(doc *T) (string, string, error) {
	v := reflect.ValueOf(doc)
	parts := o.info.arrayKeyParts(v)
	key, err := o.meta.ArrayKeyFor(parts, o.info.idOf(v))
	if err != nil {
		return "", "", err
	}
	// 用 toJSONOmitNull 剔除 null 成员（NON_NULL），与 Java/Rust 共享同一 JSON_ARRAY key 时字节对齐。
	body, err := toJSONOmitNull(*doc)
	if err != nil {
		return "", "", err
	}
	return key, string(body), nil
}

// keyForSubDoc 路由：ARRAY 模式单 key；BUCKET 模式按 subId 定桶（对照 Rust key_for_sub_doc）。
func (o *JsonArrayOps[T]) keyForSubDoc(parts []string, subID string) (string, error) {
	if o.meta.DataType == TypeJSONArrayBucket {
		return o.meta.BucketKey(parts, subID)
	}
	return o.meta.ArrayKeyOf(parts)
}

// idFilter 构造 `$[?(@.{IDName}=={literal})]` filter（按 subId 精确查/删；对照 Rust id_filter）。
// 字面量形态按 meta.IDNumeric：数字直出（校验可解析），字符串走引号字面量——形态错了 `==` 永不命中。
func (o *JsonArrayOps[T]) idFilter(subID string) (string, error) {
	var lit string
	if o.meta.IDNumeric {
		// 用解析后规范化的数字串，不回写原串（原串可能是 JSONPath 数字文法拒绝的形态：科学计数/前导零/前导+）。
		// 先试 int64（保大整数精度），再退 float64，与 query.go 数字渲染口径统一。
		if n, err := parseInt64(subID); err == nil {
			lit = intToString(n)
		} else {
			f, err := parseFloat64(subID)
			if err != nil {
				return "", configErr("IDNumeric=true 但 subId %q 不是数字", subID)
			}
			if !isFinite(f) {
				return "", configErr("JSONPath 数值必须有限（NaN/Infinity 非法）")
			}
			lit = formatFloat(f)
		}
	} else {
		l, err := jsonPathLiteral(subID)
		if err != nil {
			return "", err
		}
		lit = l
	}
	return "$[?(@." + o.meta.IDName + "==" + lit + ")]", nil
}

// jsonGetChunk JSON.GET key filter 取原始 chunk（JSONPath 命中结果，通常是 JSON 数组）。无命中/无 key 返 nil。
func (o *JsonArrayOps[T]) jsonGetChunk(ctx context.Context, key, filter string) (*string, error) {
	raw, err := o.client.Do(ctx, "JSON.GET", key, filter).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, redisErr(err, "JSON.GET 失败")
	}
	s, ok := asString(raw)
	if !ok {
		return nil, nil
	}
	return &s, nil
}

// jsonGetEntities chunk → []T（经 json 一次解析直达实体）。
func (o *JsonArrayOps[T]) jsonGetEntities(ctx context.Context, key, filter string) ([]T, error) {
	chunk, err := o.jsonGetChunk(ctx, key, filter)
	if err != nil {
		return nil, err
	}
	if !chunkNonEmpty(chunk) {
		return nil, nil
	}
	var out []T
	if err := json.Unmarshal([]byte(*chunk), &out); err != nil {
		return nil, codecErr("JSON 解码失败: %v", err)
	}
	return out, nil
}

// jsonDel JSON.DEL key filter，返回删除数（对照 Rust json_del；missing key 返 0 不报错，单条 RTT 幂等）。
func (o *JsonArrayOps[T]) jsonDel(ctx context.Context, key, filter string) (uint64, error) {
	raw, err := o.client.Do(ctx, "JSON.DEL", key, filter).Result()
	if err != nil {
		if err == redis.Nil {
			return 0, nil
		}
		return 0, redisErr(err, "JSON.DEL 失败")
	}
	if n, ok := valueToU64(raw); ok {
		return n, nil
	}
	return 0, nil
}

// evalMultiGet multiGet：返回每桶非空 JSON chunk 列表。
func (o *JsonArrayOps[T]) evalMultiGet(ctx context.Context, keys []string, filter string) ([]string, error) {
	raw, err := o.scMultiGet.Run(ctx, o.client, keys, filter).Result()
	if err != nil {
		return nil, redisErr(err, "MULTI_GET 失败")
	}
	arr, ok := raw.([]interface{})
	if !ok {
		return nil, nil
	}
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		if s, ok := asString(v); ok {
			out = append(out, s)
		}
	}
	return out, nil
}

// invokeMulti multiDel / multiCount 共用：KEYS=全桶，ARGV[1]=filter，返回整数。
func (o *JsonArrayOps[T]) invokeMulti(ctx context.Context, script *redis.Script, keys []string, filter string) (int64, error) {
	raw, err := script.Run(ctx, o.client, keys, filter).Result()
	if err != nil {
		return 0, redisErr(err, "跨桶 Lua 失败")
	}
	switch x := raw.(type) {
	case int64:
		return x, nil
	case float64:
		return int64(x), nil
	default:
		return 0, nil
	}
}

// chunkNonEmpty chunk 是否含命中：非 nil/空串/空数组/null（对照 Rust chunk_non_empty）。
func chunkNonEmpty(chunk *string) bool {
	if chunk == nil {
		return false
	}
	s := *chunk
	return s != "" && s != "[]" && s != "null"
}

func clampU64(n int64) uint64 {
	if n < 0 {
		return 0
	}
	return uint64(n)
}
