package partition

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"nasa/nadis"
)

// retryop.go —— ExactTargetRetry 的 retry-op marker 协议（对照 Rust partition/retryop.rs）。
//
// 解决的问题：XCLAIM RETRYCOUNT n 是【直接置值】，盲目重放会把 delivery count 调低、回退已被
// 合法重投的计数。必须先把意图（desired count）写进 Redis 端 marker，重放才有事实依据。
//
// 协议（按 operation_id 键控，消除 per-partition 单 marker 串扰）：
//
//	marker = {prefix}:retryop:{p}:{op_id}（HASH + TTL 600s）
//	op_id  = fnv1a64(sorted(ids) | group | consumer | claim_term)
//	首次：逐 ID 查 count → desired=count+1 → 写 Pending+TTL → 逐 ID CAS → finish 删 marker；
//	重放：读回 desired 不重算（幂等）。
//
// CAS 五规则见 retryCASLUA。

// retryopMarkerTTL retry-op marker TTL（防 finish 失败/crash 留孤儿 marker）。
const retryopMarkerTTL = 600 * time.Second

// retryopMarkerKey 业务作用：为一个重投意图定位独立的持久状态，避免同分区操作互相覆盖。
// 参数说明：
// - l：消费组布局。
// - p：物理分区。
// - opID：稳定重投操作身份。
// 返回：该操作的完整 marker 键。
func retryopMarkerKey(l KeyLayout, p uint32, opID string) string {
	return l.Prefix + ":retryop:" + itoa(uint64(p)) + ":" + opID
}

// retryOperationID 业务作用：让同一批重投沿用持久意图，不重复抬高期望投递次数。
// 参数说明：
// - l：消费组布局。
// - consumer：本节点消费者身份。
// - claimTerm：本地批次代际。
// - ids：目标消息 ID 集合。
// 返回：按共享排序与 FNV-1a64 合同派生的稳定身份；不修改输入切片。
func retryOperationID(l KeyLayout, consumer string, claimTerm uint64, ids []string) string {
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	payload := strings.Join(sorted, ",") + "|" + l.Group() + "|" + consumer + "|" + itoa(claimTerm)
	return nadis.Fnv1a64Hex([]byte(payload))
}

// retryIntent marker 中一条目标的意图记录。
type retryIntent struct {
	ID      string `json:"id"`
	Desired uint64 `json:"desired"`
}

// retryOutcomeKind 单 ID 的 CAS 归约结果种类。
type retryOutcomeKind int

const (
	retryClaimed          retryOutcomeKind = iota // 本次执行 XCLAIM RETRYCOUNT（desired-1 → desired）
	retryHave                                     // 前次已执行（count==desired）：仅取 payload
	retryResolved                                 // 已不在 PEL（AlreadyResolved/EntryDeleted）
	retryOwnershipChanged                         // owner 已变：放弃该 ID
	retrySuperseded                               // count > desired：已被更新重投取代
	retryCorrupt                                  // count < desired-1：协议损坏，停止自动修改
)

// retryOutcome 单 ID 归约结果（payload 仅 Claimed/Have 有效）。
type retryOutcome struct {
	id      string
	kind    retryOutcomeKind
	payload []byte
}

// 单 ID CAS Lua（五规则 + owner/fence 前缀）。逐字节照搬 Rust RETRY_CAS_LUA。
const retryCASLUA = `
-- N2 owner/fence 前缀：KEYS[2]=lock KEYS[3]=fence；ARGV[5]=holder ARGV[6]=has_fence
--   ARGV[7]=round ARGV[8]=nonce ARGV[9]=p ARGV[10]=counter。任一不符 → 'OWNER'。
if redis.call('hexists', KEYS[2], ARGV[5]) == 0 then return {'OWNER'} end
if ARGV[6] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then return {'OWNER'} end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[7] then return {'OWNER'} end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[8] then return {'OWNER'} end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[9]) ~= ARGV[10] then return {'OWNER'} end
end
local pend = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #pend == 0 then
    return {'RESOLVED'}
end
local owner = pend[1][2]
local count = tonumber(pend[1][4])
local desired = tonumber(ARGV[4])
if owner ~= ARGV[2] then
    return {'OWNER'}
end
if count > desired then
    return {'SUPERSEDED'}
end
if count < desired - 1 then
    return {'CORRUPT'}
end
local function payload_of()
    local rows = redis.call('XRANGE', KEYS[1], ARGV[3], ARGV[3])
    if #rows == 0 then
        return nil
    end
    local fields = rows[1][2]
    for i = 1, #fields, 2 do
        if fields[i] == 'data' then
            return fields[i + 1]
        end
    end
    return nil
end
if count == desired then
    local pl = payload_of()
    if pl == nil then return {'RESOLVED'} end
    return {'HAVE', pl}
end
local claimed = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'RETRYCOUNT', desired)
if #claimed == 0 then
    return {'RESOLVED'}
end
local pl = payload_of()
if pl == nil then return {'RESOLVED'} end
return {'CLAIMED', pl}
`

// 原子写 retry-op Pending marker + TTL（防半 marker/永久 marker）。逐字节照搬 Rust ENSURE_PENDING_LUA。
const ensurePendingLUA = `
redis.call('HSET', KEYS[1], 'ids', ARGV[1], 'state', 'Pending')
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
`

// retryFenceArgs owner/fence 凭据（CAS 改 PEL 前证明持锁 + 任期最新）。fenceKey 空 = JavaV1。
type retryFenceArgs struct {
	holder   string
	lockKey  string
	fenceKey string
	round    uint64
	nonce    string
	counter  uint64
}

// hasFence 业务作用：向共享 CAS Lua 明确是否必须核验强 fencing 字段。
// 参数说明：无。
// 返回：存在 fence key 返回协议值 1，否则返回 0；owner 锁校验始终保留。
func (f *retryFenceArgs) hasFence() string {
	if f.fenceKey == "" {
		return "0"
	}
	return "1"
}

// ensurePending 业务作用：在改动 PEL 投递次数前持久化期望值，重放只使用原有意图。
// 参数说明：
// - ctx：本轮意图操作期限。
// - client：冻结的 Redis 来源。
// - l：消费组布局。
// - p：物理分区。
// - opID：稳定操作身份。
// - ids：已取得容量的精确消息 ID 集合。
// 返回：成功返回有界、身份匹配的意图；超量、重复、碰撞、损坏或 I/O 失败均拒绝继续。
func ensurePending(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string, ids []string) ([]retryIntent, error) {
	// 显式拒绝请求中的重复 ID（绝不静默去重）。
	uniq := make(map[string]bool, len(ids))
	for _, id := range ids {
		uniq[id] = true
	}
	if len(uniq) != len(ids) {
		return nil, errProtocol("retry-op 请求含重复 ID(分区 %d)", p)
	}
	mkey := retryopMarkerKey(l, p, opID)
	statePtr, err := hgetStr(ctx, client, mkey, "state")
	if err != nil {
		return nil, err
	}
	if statePtr != nil && *statePtr == "Pending" {
		jsonPtr, jerr := hgetStr(ctx, client, mkey, "ids")
		if jerr != nil {
			return nil, jerr
		}
		var old []retryIntent
		if jsonPtr != nil {
			// marker 由有限目标列表生成，超量持久正文不能在恢复时扩张成无界本地责任。
			if len(*jsonPtr) > 128*len(ids)+2 {
				return nil, errSourceResponseCapacity
			}
			if uerr := json.Unmarshal([]byte(*jsonPtr), &old); uerr != nil {
				return nil, errCodec("retryop ids 解析失败: %v", uerr)
			}
		}
		if len(old) > len(ids) {
			return nil, errSourceResponseCapacity
		}
		// 防 op_id 碰撞：marker ids 集合必须与本次请求一致，否则 fail-closed。
		markerSet := make(map[string]bool, len(old))
		for _, i := range old {
			markerSet[i.ID] = true
		}
		reqSet := make(map[string]bool, len(ids))
		for _, id := range ids {
			reqSet[id] = true
		}
		if len(markerSet) == len(old) && mapEq(markerSet, reqSet) {
			return old, nil // 重放：沿用已落盘 desired
		}
		return nil, errProtocol("retry-op op_id 碰撞(marker ids 与请求不一致)，op_id=%s", opID)
	}

	// 首次：逐 ID 查 count → desired = count+1。
	var intents []retryIntent
	for _, id := range ids {
		cnt, cerr := actualCount(ctx, client, l, p, id)
		if cerr != nil {
			return nil, cerr
		}
		if cnt != nil {
			intents = append(intents, retryIntent{
				ID:      id,
				Desired: *cnt + 1,
			})
		}
	}
	if len(intents) == 0 {
		return intents, nil // 全部已出 PEL
	}
	js, _ := json.Marshal(intents)
	if err := client.Eval(ctx, ensurePendingLUA, []string{mkey}, string(js), retryopMarkerTTL.Milliseconds()).Err(); err != nil {
		return nil, wrapRedis(err, "ensure_pending eval 失败")
	}
	return intents, nil
}

// execute 业务作用：逐条推进受 owner 保护的重投 CAS，在正文超量时停止余下读取并保留持久意图。
// 参数说明：
// - ctx：本轮重投的取消信号。
// - client：已冻结的 Redis 来源。
// - l：消费组物理布局。
// - p：当前任期分区。
// - consumer：接收本次重投的消费者。
// - intents：已登记的精确 ID 和期望投递次数。
// - fence：原始 owner 与可选强 fencing 凭据。
// - maxRecordBytes：复制正文前执行的单条线格式上限。
// 返回：成功返回逐 ID 结果；网络失败或正文超量返回错误，已发生的 CAS 不回滚、不推断业务成功。
func execute(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, consumer string, intents []retryIntent, fence *retryFenceArgs, maxRecordBytes int) ([]retryOutcome, error) {
	stream := l.Stream(p)
	out := make([]retryOutcome, 0, len(intents))
	for _, it := range intents {
		res, err := client.Eval(ctx, retryCASLUA,
			[]string{stream, fence.lockKey, fence.fenceKey},
			l.Group(), consumer, it.ID, it.Desired,
			fence.holder, fence.hasFence(), strconv.FormatUint(fence.round, 10), fence.nonce,
			strconv.FormatUint(uint64(p), 10), strconv.FormatUint(fence.counter, 10)).Result()
		if err != nil {
			return nil, wrapRedis(err, "retry CAS eval 失败")
		}
		if fields, ok := res.([]interface{}); ok && len(fields) >= 2 {
			tag := asString(fields[0])
			if (tag == "CLAIMED" || tag == "HAVE") && !wireBodyFits(fields[len(fields)-1], maxRecordBytes) {
				// 服务端可能已完成本条认领，但超量正文不能复制或进入业务，也不能继续累积后缀。
				return nil, errSourceResponseCapacity
			}
		}
		out = append(out, parseRetryOutcome(it.ID, res))
	}
	return out, nil
}

// actualCount 业务作用：读取真实投递次数作为重投 CAS 与毒消息决策的持久证据。
// 参数说明：
// - ctx：查询期限。
// - client：Redis 来源。
// - l：消费组布局。
// - p：物理分区。
// - id：精确消息 ID。
// 返回：存在时返回计数，不在 PEL 返回 nil；响应非法或查询失败返回错误。
func actualCount(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, id string) (*uint64, error) {
	res, err := client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: l.Stream(p),
		Group:  l.Group(),
		Start:  id,
		End:    id,
		Count:  1,
	}).Result()
	if err != nil {
		return nil, wrapRedis(err, "XPENDING 失败(分区 %d id=%s)", p, id)
	}
	if len(res) == 0 {
		return nil, nil // 确证不在 PEL
	}
	// go-redis XPendingExt 返回 RetryCount（已解析）；负值不可能（库已 uint 化为 int64）。
	rc := res[0].RetryCount
	if rc < 0 {
		return nil, errProtocol("XPENDING delivery count 为负(分区 %d id=%s): %d", p, id, rc)
	}
	c := uint64(rc)
	return &c, nil
}

// finish 业务作用：在重投操作已完成后清除其独立持久意图。
// 参数说明：
// - ctx：清理期限。
// - client：Redis 来源。
// - l：消费组布局。
// - p：物理分区。
// - opID：已完成的操作身份。
// 返回：删除成功返回 nil；失败返回错误，残留 marker 仍受原 TTL 约束。
func finish(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string) error {
	if err := client.Del(ctx, retryopMarkerKey(l, p, opID)).Err(); err != nil {
		return wrapRedis(err, "finish 删 retry-op marker 失败")
	}
	return nil
}

// parseRetryOutcome 业务作用：把共享 CAS 回执转换为可决定继续、停止或恢复的明确结果。
// 参数说明：
// - id：本次请求的原始消息 ID。
// - v：已完成正文容量检查的 Lua 回执。
// 返回：合法标签返回对应状态；缺字段、未知标签或无正文的执行回执归为损坏，不推断成功。
func parseRetryOutcome(id string, v interface{}) retryOutcome {
	arr, ok := v.([]interface{})
	if !ok || len(arr) == 0 {
		return retryOutcome{
			id:   id,
			kind: retryCorrupt,
		}
	}
	tag := asString(arr[0])
	switch tag {
	case "CLAIMED", "HAVE":
		if len(arr) < 2 {
			return retryOutcome{
				id:   id,
				kind: retryCorrupt,
			} // 缺 payload = 协议损坏
		}
		pl := asBytes(arr[len(arr)-1])
		if pl == nil {
			return retryOutcome{
				id:   id,
				kind: retryCorrupt,
			}
		}
		if tag == "CLAIMED" {
			return retryOutcome{
				id:      id,
				kind:    retryClaimed,
				payload: pl,
			}
		}
		return retryOutcome{
			id:      id,
			kind:    retryHave,
			payload: pl,
		}
	case "RESOLVED":
		return retryOutcome{
			id:   id,
			kind: retryResolved,
		}
	case "OWNER":
		return retryOutcome{
			id:   id,
			kind: retryOwnershipChanged,
		}
	case "SUPERSEDED":
		return retryOutcome{
			id:   id,
			kind: retrySuperseded,
		}
	default:
		return retryOutcome{
			id:   id,
			kind: retryCorrupt,
		}
	}
}

// mapEq 业务作用：核对持久意图是否仍属于完全相同的目标集合。
// 参数说明：
// - a：已登记目标集合。
// - b：本次请求目标集合。
// 返回：键集合精确相同返回 true，不进行归一化或子集放宽。
func mapEq(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}
