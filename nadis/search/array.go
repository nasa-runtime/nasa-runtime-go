package search

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"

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
// Lua 把数组检查和写入放在 Redis 的同一次执行中。脚本执行错误不会撤销已完成的命令。
//
// ⚠ Dragonfly 不支持 `$[?()]` JSONPath 谓词——本模块仅在 Redis Stack（RedisJSON 支持 filter）可用，
// 否则 find/remove/count_in_array 失效。优先用 HASH/JSON 模式（见 doc.go 兼容说明）。
//
// ⚠ ArrayKey/BucketCount 不可变约束：SaveOrReplace 只在当前算出的目标 key 上 DEL+APPEND——
// 业务改了 array key 字段值再保存，旧 key 里旧子文档不会被清（跨 key/slot，CROSSSLOT 阻拦），
// 必须先显式 RemoveSubDoc(旧 parts) 再 Save。

const arrayRootCheckLua = `-- 在读取或修改数组身份前检查物理布局，避免操作普通对象的成员。
local root_type = redis.call('JSON.TYPE', KEYS[1])
if root_type and root_type ~= 'array' then
  return redis.error_reply('ARRAY root must be an array')
end
`

const arrayIntegerCheckLua = `-- 历史浮点身份可能命中相邻大整数，在同一次脚本内检查全部命中类型。
local function identity_error(path)
  if type(path) ~= 'string' then
    return 'ARRAY identity guard is required'
  end
  if not root_type or path == '' then
    return nil
  end
  local id_types = redis.call('JSON.TYPE', KEYS[1], path)
  if type(id_types) ~= 'table' then
    return 'ARRAY identity types are unavailable'
  end
  for i = 1, #id_types do
    if id_types[i] ~= 'integer' then
      return 'ARRAY large integer identity matches a non-integer value'
    end
  end
  return nil
end
`

// initOrAppend：key 不存在则 JSON.SET 初始化 array，否则 JSON.ARRAPPEND 追加。单 key，多 value。
const initOrAppend = arrayRootCheckLua + `if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('JSON.SET', KEYS[1], '$', '[' .. table.concat(ARGV, ',') .. ']')
else
  for i = 1, #ARGV do
    redis.call('JSON.ARRAPPEND', KEYS[1], '$', ARGV[i])
  end
end
return #ARGV
`

// replaceOrAppend：先 JSON.DEL 旧子文档（若 key 存在），再判 key 是否还在，不在则 SET 初始化，在则 ARRAPPEND。
// ARGV[1] 为 ID 过滤器，ARGV[2] 为新正文，ARGV[3] 为大整数身份检查路径或空字符串。
const replaceOrAppend = arrayRootCheckLua + arrayIntegerCheckLua + `local err = identity_error(ARGV[3])
if err then
  return redis.error_reply(err)
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('JSON.DEL', KEYS[1], ARGV[1])
end
if redis.call('EXISTS', KEYS[1]) == 0 then
  redis.call('JSON.SET', KEYS[1], '$', '[' .. ARGV[2] .. ']')
else
  redis.call('JSON.ARRAPPEND', KEYS[1], '$', ARGV[2])
end
return 1
`

// readOrDeleteIntegerID 复验大整数命中的全部物理类型后，在同一次脚本内完成读取或删除。
const readOrDeleteIntegerID = arrayRootCheckLua + arrayIntegerCheckLua + `local err = identity_error(ARGV[2])
if err then
  return redis.error_reply(err)
end
if ARGV[3] == 'remove' then
  if not root_type then
    return 0
  end
  return redis.call('JSON.DEL', KEYS[1], ARGV[1])
end
if not root_type then
  return false
end
return redis.call('JSON.GET', KEYS[1], ARGV[1])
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
	scIntegerIdentity *redis.Script
	scMultiGet        *redis.Script
	scMultiDel        *redis.Script
	scMultiCount      *redis.Script
}

// NewJsonArrayOps 绑定数组文档与 RedisJSON。
//
// 业务作用：从文档定义确定数组布局并准备所需的脚本入口。
// 参数说明:
//   - ctx：绑定时 RedisJSON 能力探测的取消和期限。
//   - client：负责 Redis 命令和脚本执行的客户端。
//
// 返回：数组元数据有效且 RedisJSON 探测成功时返回执行器，失败不写入业务文档。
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
		scIntegerIdentity: redis.NewScript(readOrDeleteIntegerID),
		scMultiGet:        redis.NewScript(multiGet),
		scMultiDel:        redis.NewScript(multiDel),
		scMultiCount:      redis.NewScript(multiCount),
	}, nil
}

// Meta 返回文档元数据。
func (o *JsonArrayOps[T]) Meta() *DocMeta { return o.meta }

// ───────── save 族 ─────────

// Save 向文档所在的数组或桶追加一个子文档。
//
// 业务作用：在业务分组内保存已核对持久身份的子文档，允许重复 ID。
// 参数说明:
//   - ctx：本次 Redis 操作的取消和期限。
//   - doc：提供分组、子文档 ID 与持久正文的业务对象。
//
// 返回：Redis 确认追加时成功；正文身份或物理根类型不符合约定时拒绝写入，其余错误可能需要回读确认。
func (o *JsonArrayOps[T]) Save(ctx context.Context, doc *T) error {
	key, body, _, err := o.keyAndBody(doc)
	if err != nil {
		return err
	}
	if err := o.scInitOrAppend.Run(ctx, o.client, []string{key}, body).Err(); err != nil {
		return redisErr(err, "INIT_OR_APPEND 失败")
	}
	return nil
}

// SaveOrReplace 在文档所在数组或桶内替换相同 ID 的子文档。
//
// 业务作用：让本次覆盖的选择条件与待写正文共用同一个业务身份。
// 参数说明:
//   - ctx：本次 Redis 操作的取消和期限。
//   - doc：提供分组、子文档 ID 与持久正文的业务对象。
//
// 返回：Redis 确认替换或追加时成功；正文身份、物理根类型或大整数命中类型不符合约定时保留旧值。
func (o *JsonArrayOps[T]) SaveOrReplace(ctx context.Context, doc *T) error {
	key, body, id, err := o.keyAndBody(doc)
	if err != nil {
		return err
	}
	selector, err := o.idSelector(id)
	if err != nil {
		return err
	}
	// 脚本必须在删除前复验大整数条件命中的类型，避免覆盖历史浮点记录。
	if err := o.scReplaceOrAppend.Run(ctx, o.client, []string{key}, selector.filter, body, selector.guard).Err(); err != nil {
		return redisErr(err, "REPLACE_OR_APPEND 失败")
	}
	return nil
}

// SaveAll 批量向各文档所在数组或桶追加子文档。
//
// 业务作用：先核对整批文档身份，再按物理键提交，防止错误正文导致部分分组提前写入。
// 参数说明:
//   - ctx：本次批量 Redis 操作的取消和期限。
//   - docs：需要追加的业务文档。
//
// 返回：全部分组获确认时返回文档数量；本地校验失败时写入数为零，Redis 或传输失败可能已有部分分组写入。
func (o *JsonArrayOps[T]) SaveAll(ctx context.Context, docs []T) (int, error) {
	if len(docs) == 0 {
		return 0, nil
	}
	// 在建立 Redis 批次前完成所有正文的身份校验，防止本地拒绝留下已写入的其它分组。
	grouped := map[string][]string{}
	for i := range docs {
		key, body, _, err := o.keyAndBody(&docs[i])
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
		// 流水线提交后才能看到 NOSCRIPT，直接发送脚本以支持冷节点，避免重放已有副作用的分组。
		cmds = append(cmds, o.scInitOrAppend.Eval(ctx, pipe, []string{key}, argv...))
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

// FindSubDoc 按 ID 读取首个命中的子文档。
//
// 业务作用：在普通数组或固定桶中取回经过身份检查的业务文档。
// 参数说明:
//   - ctx：本次 Redis 读取的取消和期限。
//   - parts：按元数据顺序排列的分组值。
//   - subID：用于选择子文档和计算桶的原始身份。
//
// 返回：命中时返回首个文档，缺失返回 nil；大整数条件命中非整数身份时拒绝读取。
func (o *JsonArrayOps[T]) FindSubDoc(ctx context.Context, parts []string, subID string) (*T, error) {
	key, err := o.keyForSubDoc(parts, subID)
	if err != nil {
		return nil, err
	}
	selector, err := o.idSelector(subID)
	if err != nil {
		return nil, err
	}
	chunk, err := o.jsonGetIdentityChunk(ctx, key, selector)
	if err != nil {
		return nil, err
	}
	rows, err := decodeArrayChunk[T](chunk)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

// ExistsSubDoc 判断 ID 对应的子文档是否存在。
//
// 业务作用：用路径命中结果验证身份，大整数需由 Redis 同时核对物理类型。
// 参数说明:
//   - ctx：本次 Redis 读取的取消和期限。
//   - parts：按元数据顺序排列的分组值。
//   - subID：需要检查的子文档身份。
//
// 返回：有命中时返回 true，缺失返回 false；大整数条件命中非整数身份时返回错误。
func (o *JsonArrayOps[T]) ExistsSubDoc(ctx context.Context, parts []string, subID string) (bool, error) {
	key, err := o.keyForSubDoc(parts, subID)
	if err != nil {
		return false, err
	}
	selector, err := o.idSelector(subID)
	if err != nil {
		return false, err
	}
	chunk, err := o.jsonGetIdentityChunk(ctx, key, selector)
	if err != nil {
		return false, err
	}
	return chunkNonEmpty(chunk), nil
}

// RemoveSubDoc 按 ID 删除命中的子文档。
//
// 业务作用：只删除对应普通数组或固定桶内符合身份条件的文档。
// 参数说明:
//   - ctx：本次 Redis 删除的取消和期限。
//   - parts：按元数据顺序排列的分组值。
//   - subID：待删除的业务身份，同时决定目标桶。
//
// 返回：Redis 确认后返回删除数，缺失返回零；大整数命中非整数时保留全部文档并返回错误。
func (o *JsonArrayOps[T]) RemoveSubDoc(ctx context.Context, parts []string, subID string) (uint64, error) {
	key, err := o.keyForSubDoc(parts, subID)
	if err != nil {
		return 0, err
	}
	selector, err := o.idSelector(subID)
	if err != nil {
		return 0, err
	}
	if selector.guard == "" {
		return o.jsonDel(ctx, key, selector.filter)
	}
	// 复验和删除必须同次执行，避免并发写入让检查通过后又出现可错选的浮点值。
	raw, err := o.scIntegerIdentity.Run(ctx, o.client, []string{key}, selector.filter, selector.guard, "remove").Result()
	if err != nil {
		return 0, redisErr(err, "删除数组整数身份失败")
	}
	count, ok := raw.(int64)
	if !ok || count < 0 {
		return 0, codecErr("数组整数身份删除未返回非负整数")
	}
	return uint64(count), nil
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

// keyAndBody 生成经过验证的单次文档写入所需内容。
//
// 业务作用：以同次观察的 ID 派生分桶键、核对持久正文，并供调用方匹配旧子文档。
// 参数说明:
//   - doc：提供分组、身份与 JSON 正文的业务文档。
//
// 返回：成功返回目标键、持久正文和原 ID；键布局、正文身份或编码不合约时返回错误，无 Redis 写入。
func (o *JsonArrayOps[T]) keyAndBody(doc *T) (string, string, string, error) {
	if doc == nil {
		return "", "", "", configErr("ARRAY 写入需要文档")
	}
	v := reflect.ValueOf(doc)
	id := o.info.idOf(v)
	parts := o.info.arrayKeyParts(v)
	key, err := o.meta.ArrayKeyFor(parts, id)
	if err != nil {
		return "", "", "", err
	}
	value, err := jsonValueOmitNull(*doc)
	if err != nil {
		return "", "", "", err
	}
	object, _ := value.(map[string]any)
	// 身份缺失、错型或改值时拒绝，避免 Lua 先删除按原 ID 查到的记录再写入不同身份。
	if !arrayIdentityMatches(id, object[o.meta.IDName], o.meta.IDNumeric) {
		return "", "", "", configErr("ARRAY 文档编码的身份与 ID 不一致")
	}
	body, err := marshalJSONDocument(value)
	if err != nil {
		return "", "", "", err
	}
	return key, string(body), id, nil
}

// arrayIdentityMatches 核对 JSON 对象中的身份能否代表已观察的业务 ID。
//
// 业务作用：保留 i64 全域的整数比较，阻止浮点舍入合并相邻身份。
// 参数说明:
//   - id：键与覆盖条件使用的业务 ID。
//   - stored：一次 JSON 编码后从根对象取得的身份值。
//   - numeric：元数据声明的身份是否使用数值。
//
// 返回：值和类型相符时返回 true；缺失、类型不符和歧义比较返回 false。
func arrayIdentityMatches(id string, stored any, numeric bool) bool {
	if !numeric {
		value, ok := stored.(string)
		return ok && value == id
	}
	number, ok := stored.(json.Number)
	if !ok {
		return false
	}
	expectedInt, expectedErr := parseInt64(id)
	storedInt, storedErr := number.Int64()
	if expectedErr == nil && storedErr == nil {
		return expectedInt == storedInt
	}
	// 任一侧为浮点形式时，只在相邻整数能精确区分的范围内比较。
	expected, expectedErr := parseFloat64(id)
	actual, storedErr := number.Float64()
	return expectedErr == nil && storedErr == nil &&
		math.Abs(expected) < arrayFloatIDLimit && math.Abs(actual) < arrayFloatIDLimit &&
		expected == actual
}

// keyForSubDoc 路由：ARRAY 模式单 key；BUCKET 模式按 subId 定桶（对照 Rust key_for_sub_doc）。
func (o *JsonArrayOps[T]) keyForSubDoc(parts []string, subID string) (string, error) {
	if o.meta.DataType == TypeJSONArrayBucket {
		return o.meta.BucketKey(parts, subID)
	}
	return o.meta.ArrayKeyOf(parts)
}

const arrayFloatIDLimit = 1 << 53

type arrayIDSelector struct {
	filter string
	guard  string
}

// idSelector 构造同一身份的选择路径与物理类型检查路径。
//
// 业务作用：以完整属性名匹配业务 ID，并要求大整数命中的实体使用整数身份。
// 参数说明:
//   - subID：用于选择数组子文档的原始身份文本。
//
// 返回：成功返回过滤路径，必要时附带 Redis 类型检查路径；文本或属性无法安全表达时返回配置错误。
func (o *JsonArrayOps[T]) idSelector(subID string) (arrayIDSelector, error) {
	property, err := arrayPathProperty(o.meta.IDName)
	if err != nil {
		return arrayIDSelector{}, err
	}
	var literal string
	var checkTypes bool
	if o.meta.IDNumeric {
		literal, checkTypes, err = numericArrayIDLiteral(subID)
	} else {
		literal, err = jsonPathLiteral(subID)
	}
	if err != nil {
		return arrayIDSelector{}, err
	}
	selector := arrayIDSelector{filter: "$[?(@" + property + "==" + literal + ")]"}
	if checkTypes {
		selector.guard = selector.filter + property
	}
	return selector, nil
}

// numericArrayIDLiteral 将数值身份转换为 RedisJSON 接受的十进制表示。
//
// 业务作用：拒绝可能因浮点展开、溢出或下溢而选择其它身份的数值文本。
// 参数说明:
//   - id：原始数值身份文本。
//
// 返回：成功返回十进制比较字面量及是否需要远端复验命中类型，非法或歧义文本返回配置错误。
func numericArrayIDLiteral(id string) (string, bool, error) {
	if n, err := parseInt64(id); err == nil {
		return intToString(n), n <= -arrayFloatIDLimit || n >= arrayFloatIDLimit, nil
	}
	value, err := parseFloat64(id)
	if err != nil || strings.ContainsAny(id, "_xXpP") || !isFinite(value) {
		return "", false, configErr("ARRAY 数值 ID 必须是有限十进制数")
	}
	if math.Abs(value) >= arrayFloatIDLimit {
		return "", false, configErr("ARRAY 大整数 ID 必须使用有符号 64 位整数文本")
	}
	coefficient := id
	if exponent := strings.IndexAny(id, "eE"); exponent >= 0 {
		coefficient = id[:exponent]
	}
	// 真正的零保持比较语义，非零系数下溢会选择原本无关的零身份。
	if value == 0 && strings.ContainsAny(coefficient, "123456789") {
		return "", false, configErr("ARRAY 非零数值 ID 不能下溢为零")
	}
	return formatFloat(value), false, nil
}

// arrayPathProperty 把完整的 JSON 属性名表达为单个路径选择器。
//
// 业务作用：让属性名中的点号和引号参与身份比较，防止把它们解释为额外的路径段。
// 参数说明:
//   - name：根对象内实际存储的属性名。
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

// jsonGetIdentityChunk 读取同一身份条件匹配的 JSON 数组。
//
// 业务作用：大整数读取在同一次 Redis 执行中完成类型复验与取值。
// 参数说明:
//   - ctx：本次 Redis 读取的取消和期限。
//   - key：目标数组或桶键。
//   - selector：同一身份的选择与类型检查路径。
//
// 返回：有结果时返回原 JSON，缺失返回 nil；命中类型歧义、脚本异常或通信失败时返回错误。
func (o *JsonArrayOps[T]) jsonGetIdentityChunk(ctx context.Context, key string, selector arrayIDSelector) (*string, error) {
	if selector.guard == "" {
		return o.jsonGetChunk(ctx, key, selector.filter)
	}
	// 同一次读取先确认命中类型，避免并发发布的浮点身份被当成对应整数。
	raw, err := o.scIntegerIdentity.Run(ctx, o.client, []string{key}, selector.filter, selector.guard, "read").Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, redisErr(err, "读取数组整数身份失败")
	}
	chunk, ok := raw.(string)
	if !ok {
		return nil, codecErr("数组整数身份读取未返回 JSON 文本")
	}
	return &chunk, nil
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

// jsonGetEntities 按数组条件读取并解码业务文档。
//
// 业务作用：将 RedisJSON 返回的匹配数组解码为与文档声明一致的对象。
// 参数说明:
//   - ctx：本次 Redis 读取的取消和期限。
//   - key：数组文档的存储键。
//   - filter：已经渲染的 JSONPath 过滤器。
//
// 返回：成功返回解码后的对象，缺失时返回空结果；命令或解码失败时返回错误。
func (o *JsonArrayOps[T]) jsonGetEntities(ctx context.Context, key, filter string) ([]T, error) {
	chunk, err := o.jsonGetChunk(ctx, key, filter)
	if err != nil {
		return nil, err
	}
	return decodeArrayChunk[T](chunk)
}

// decodeArrayChunk 将 RedisJSON 数组响应转换成业务文档。
//
// 业务作用：统一 Redis 缺失值与空集合的读取语义。
// 参数说明:
//   - chunk：Redis 返回的数组 JSON 文本，缺失时为 nil。
//
// 返回：成功返回解码后的对象，空响应返回空结果；编码不符合文档声明时返回 Codec 错误。
func decodeArrayChunk[T any](chunk *string) ([]T, error) {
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
