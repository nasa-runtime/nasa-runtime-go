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

// retryopMarkerKey retry-op marker key（按 operation_id 键控）。
func retryopMarkerKey(l KeyLayout, p uint32, opID string) string {
	return l.Prefix + ":retryop:" + itoa(uint64(p)) + ":" + opID
}

// retryOperationID 计算 operation_id：对(排序后的 target ids + group + consumer + claim_term)做 FNV-1a64。
// 同一批重试稳定（重放找回同 marker）；跨 dispatch 周期（claim_term 变）新建。复用父包 Fnv1a64Hex。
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

func (f *retryFenceArgs) hasFence() string {
	if f.fenceKey == "" {
		return "0"
	}
	return "1"
}

// ensurePending 确保 Pending 意图已持久化（按 op_id 键控，对照 Rust ensure_pending）。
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
			if uerr := json.Unmarshal([]byte(*jsonPtr), &old); uerr != nil {
				return nil, errCodec("retryop ids 解析失败: %v", uerr)
			}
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
		if mapEq(markerSet, reqSet) {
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
			intents = append(intents, retryIntent{ID: id, Desired: *cnt + 1})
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

// execute 逐 ID 执行 CAS 归约（可重放；owner-fenced）。对照 Rust retryop::execute。
func execute(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, consumer string, intents []retryIntent, fence *retryFenceArgs) ([]retryOutcome, error) {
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
		out = append(out, parseRetryOutcome(it.ID, res))
	}
	return out, nil
}

// actualCount 读单 ID 在本组 PEL 的真实 delivery count（None = 已不在 PEL）。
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

// finish 收宗：删除该 op_id 的 marker（删除失败由 TTL 兜底）。
func finish(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, opID string) error {
	if err := client.Del(ctx, retryopMarkerKey(l, p, opID)).Err(); err != nil {
		return wrapRedis(err, "finish 删 retry-op marker 失败")
	}
	return nil
}

// parseRetryOutcome 解析 Lua 返回：["TAG"(, payload)]。
func parseRetryOutcome(id string, v interface{}) retryOutcome {
	arr, ok := v.([]interface{})
	if !ok || len(arr) == 0 {
		return retryOutcome{id: id, kind: retryCorrupt}
	}
	tag := asString(arr[0])
	switch tag {
	case "CLAIMED", "HAVE":
		if len(arr) < 2 {
			return retryOutcome{id: id, kind: retryCorrupt} // 缺 payload = 协议损坏
		}
		pl := asBytes(arr[len(arr)-1])
		if pl == nil {
			return retryOutcome{id: id, kind: retryCorrupt}
		}
		if tag == "CLAIMED" {
			return retryOutcome{id: id, kind: retryClaimed, payload: pl}
		}
		return retryOutcome{id: id, kind: retryHave, payload: pl}
	case "RESOLVED":
		return retryOutcome{id: id, kind: retryResolved}
	case "OWNER":
		return retryOutcome{id: id, kind: retryOwnershipChanged}
	case "SUPERSEDED":
		return retryOutcome{id: id, kind: retrySuperseded}
	default:
		return retryOutcome{id: id, kind: retryCorrupt}
	}
}

// mapEq 两 string-set 是否相等。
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
