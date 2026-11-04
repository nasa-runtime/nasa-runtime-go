package partition

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// disposition.go —— 毒消息处置状态机：Park / Resume / Drop / Dlq / ForceRepublish
// （对照 Rust partition/disposition.rs）。
//
// marker 状态机（终态带 24h TTL 供对账）：
//
//	(无) → Parked → ResumePublishing → Resumed(终态)
//	              ↘ DlqPublishing     → Dlqed(终态)
//	              ↘ Dropping          → Dropped(终态)
//	   ResumeIndeterminate → ForcePublishing → Resumed(forced,终态)
//
// owner-fence 原则（贯穿所有 mutator）：
//   - 每个 mutator 开头 verifyOwnerFenced（确认调用者仍是当前 owner：holder 持锁 + fence
//     Ready/round/nonce + 任期 counter）；任一不符 → OwnershipChanged（**留 PEL 交新 owner，
//     绝不 Rejected+ACK/XDEL 永久丢弃**）。
//   - 状态转换用 claimTransition（owner-fenced CAS + HINCRBY version + 记
//     transition_operation_id），把「是谁认领了这次在途转换」写进 marker。
//   - *Publishing 重入用 assertOpOwns：marker 记的 op 必须 == 本 op，否则 OperationConflict
//     （**op B 不得续作 op A 的在途转换**；command 路径据此在 producer 窗口内留 PEL）。
//
// 所有 Lua 脚本逐字节照搬 Rust。

// marker key（每分区一个）。
func markerKey(l KeyLayout, p uint32) string { return l.Prefix + ":disposition:" + itoa(uint64(p)) }

// quarantine key（确定性：同 park_id 重入即幂等覆盖）。
func quarantineKey(l KeyLayout, parkID string) string { return l.Prefix + ":quarantine:" + parkID }

// parked 索引 key（value = park_id；新 owner 接管时读它恢复停拉）。
func parkedIndexKey(l KeyLayout, p uint32) string { return l.Prefix + ":parked:" + itoa(uint64(p)) }

// DLQ stream key（组级一条）。
func dlqStreamKey(l KeyLayout) string { return l.Prefix + ":dlq" }

// dataField stream entry 中装信封的 field 名（与 Java DATA_FIELD 同款）。
const dataField = "data"

// terminalTTL 终态 marker 保留时长（长于 producer 查询窗口）。
const terminalTTL = 24 * time.Hour

// ownerLease owner 凭据（对照 Rust OwnerLease）：证明调用者是当前 partition owner，且携带
// 本次管理操作的稳定 operationID。fenceKey 为空 = JavaV1（仅校验 holder 持锁）；非空 = RustV2。
type ownerLease struct {
	partition   uint32
	operationID string
	holder      string
	lockKey     string
	fenceKey    string
	round       uint64
	nonce       string
	counter     uint64
}

func (o *ownerLease) hasFence() string {
	if o.fenceKey == "" {
		return "0"
	}
	return "1"
}

// 管理转换 owner-fenced CAS-claim Lua。逐字节照搬 Rust CLAIM_TRANSITION_FENCED_LUA。
const claimTransitionFencedLUA = `
if redis.call('hexists', KEYS[2], ARGV[3]) == 0 then return {'NOT_HOLDER', ''} end
if ARGV[4] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then return {'FENCE_NOT_READY', ''} end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[5] then return {'ROUND_MISMATCH', ''} end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[6] then return {'NONCE_MISMATCH', ''} end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[7]) ~= ARGV[8] then return {'STALE_STAMP', ''} end
end
local cur = redis.call('HGET', KEYS[1], 'state')
if cur ~= ARGV[1] then return {'CONFLICT', cur or ''} end
local v = redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[1], 'state', ARGV[2], 'owner_holder', ARGV[3], 'transition_operation_id', ARGV[9])
return {'OK', tostring(v)}
`

// owner/fence 只读校验 Lua。逐字节照搬 Rust VERIFY_OWNER_LUA。
const verifyOwnerLUA = `
if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then return 'NOT_HOLDER' end
if ARGV[2] == '1' then
    if redis.call('HGET', KEYS[2], 'state') ~= 'Ready' then return 'FENCE_NOT_READY' end
    if redis.call('HGET', KEYS[2], 'round') ~= ARGV[3] then return 'ROUND_MISMATCH' end
    if redis.call('HGET', KEYS[2], 'nonce') ~= ARGV[4] then return 'NONCE_MISMATCH' end
    if redis.call('HGET', KEYS[2], 'c:' .. ARGV[5]) ~= ARGV[6] then return 'STALE_STAMP' end
end
return 'OK'
`

// fenced PARK 脚本（写前 TYPE 预检消除 WRONGTYPE 半提交）。逐字节照搬 Rust PARK_LUA。
const parkLUA = `
-- KEYS[1]=分区锁完整key KEYS[2]=源stream KEYS[3]=quarantine KEYS[4]=marker KEYS[5]=parked索引
-- ARGV[1]=holder ARGV[2]=group ARGV[3]=park_id ARGV[4]=墙钟ms ARGV[5]=条数 n
-- ARGV[6..6+2n-1] = id1,payload1,id2,payload2,...

local function type_bad(key, want)
    local t = redis.call('TYPE', key)['ok']
    return t ~= 'none' and t ~= want
end
if type_bad(KEYS[1], 'hash')   then return 'PRECHECK_LOCK_TYPE' end
if type_bad(KEYS[2], 'stream') then return 'PRECHECK_STREAM_TYPE' end
if type_bad(KEYS[3], 'hash')   then return 'PRECHECK_QUARANTINE_TYPE' end
if type_bad(KEYS[4], 'hash')   then return 'PRECHECK_MARKER_TYPE' end
if type_bad(KEYS[5], 'string') then return 'PRECHECK_INDEX_TYPE' end

if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then
    return 'NOT_HOLDER'
end

local mstate = redis.call('HGET', KEYS[4], 'state')
local mpark  = redis.call('HGET', KEYS[4], 'park_id')
if mstate == 'Parked' and mpark == ARGV[3] then
    return 1
end
if mstate ~= false and mstate ~= 'Resumed' and mstate ~= 'Dropped' and mstate ~= 'Dlqed' then
    return 'PRECHECK_MARKER_STATE:' .. tostring(mstate)
end

local n = tonumber(ARGV[5])
for i = 0, n - 1 do
    local id = ARGV[6 + i * 2]
    local pend = redis.call('XPENDING', KEYS[2], ARGV[2], id, id, 1)
    if #pend == 0 then
        return 'NOT_IN_PEL:' .. id
    end
end

for i = 0, n - 1 do
    redis.call('HSET', KEYS[3], tostring(i), ARGV[7 + i * 2])
    redis.call('HSET', KEYS[3], 'id:' .. tostring(i), ARGV[6 + i * 2])
end
redis.call('HSET', KEYS[3], 'n', ARGV[5])
for i = 0, n - 1 do
    redis.call('XACK', KEYS[2], ARGV[2], ARGV[6 + i * 2])
end
local next_ver = 1
if mstate == 'Resumed' or mstate == 'Dropped' or mstate == 'Dlqed' then
    local old_ver = tonumber(redis.call('HGET', KEYS[4], 'version') or '0') or 0
    next_ver = old_ver + 1
    redis.call('DEL', KEYS[4])
end
redis.call('HSET', KEYS[4], 'state', 'Parked', 'park_id', ARGV[3], 'n', ARGV[5], 'parked_at', ARGV[4], 'version', next_ver)
redis.call('SET', KEYS[5], ARGV[3])
return 1
`

// liveness-takeover state-CAS 覆写 op Lua。逐字节照搬 Rust TAKEOVER_LUA。
const takeoverLUA = `
if redis.call('HGET', KEYS[1], 'state') == ARGV[1] then
    redis.call('HSET', KEYS[1], 'transition_operation_id', ARGV[2])
    return 1
end
return 0
`

// 非终态（冻结业务消费）与终态集合。
var dispositionNonTerminal = map[string]bool{
	"Parked": true, "ResumePublishing": true, "DlqPublishing": true,
	"ForcePublishing": true, "Dropping": true, "ResumeIndeterminate": true, "DlqIndeterminate": true,
}
var dispositionTerminal = map[string]bool{"Resumed": true, "Dlqed": true, "Dropped": true}

// autoOpID auto-poison 处置的稳定 op（可被接管方自动续作；对照 Rust auto_op_id）。
func autoOpID(p uint32, parkID string) string {
	return "auto:" + itoa(uint64(p)) + ":" + parkID
}

// isAutoOp 是否 auto-poison 处置 op。
func isAutoOp(opID string) bool { return strings.HasPrefix(opID, "auto:") }

// markerVersion 读 marker 当前 version（无 marker/无字段 → 0）。
func markerVersion(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32) (uint64, error) {
	v, err := hgetUint(ctx, client, markerKey(l, p), "version")
	if err != nil {
		return 0, err
	}
	if v == nil {
		return 0, nil
	}
	return *v, nil
}

// claimTransition 原子认领管理转换（owner-fenced + 记 operation_id）。
// 返回 new version；owner/fence 失败 → OwnershipChanged（留 PEL 交新 owner）；状态冲突 → Config。
func claimTransition(ctx context.Context, client redis.UniversalClient, marker, expected, newState string, lease *ownerLease) (uint64, error) {
	res, err := client.Eval(ctx, claimTransitionFencedLUA,
		[]string{marker, lease.lockKey, lease.fenceKey},
		expected, newState, lease.holder, lease.hasFence(),
		strconv.FormatUint(lease.round, 10), lease.nonce,
		strconv.FormatUint(uint64(lease.partition), 10),
		strconv.FormatUint(lease.counter, 10), lease.operationID).Result()
	if err != nil {
		return 0, wrapRedis(err, "claim_transition eval 失败")
	}
	arr, ok := res.([]interface{})
	if !ok || len(arr) == 0 {
		return 0, errProtocol("claim_transition 响应异常")
	}
	tag := asString(arr[0])
	if tag == "OK" {
		if len(arr) < 2 {
			return 0, errProtocol("claim_transition OK 但缺 version 段")
		}
		ver, perr := parseUint(asString(arr[1]))
		if perr != nil {
			return 0, errProtocol("claim_transition 返回的 version 不可解析")
		}
		return ver, nil
	}
	switch tag {
	case "NOT_HOLDER", "FENCE_NOT_READY", "ROUND_MISMATCH", "NONCE_MISMATCH", "STALE_STAMP":
		return 0, errOwnership("分区 %d：认领转换被 owner-fence 拒绝(%s)", lease.partition, tag)
	}
	cur := ""
	if len(arr) >= 2 {
		cur = asString(arr[1])
	}
	return 0, errConfig("管理转换冲突(VersionConflict)：期望 state=%s 实际=%s", expected, cur)
}

// verifyOwnerFenced 入口 owner-fence 校验（每个 mutator 开头调用）。
func verifyOwnerFenced(ctx context.Context, client redis.UniversalClient, lease *ownerLease) error {
	tag, err := evalString(ctx, client, verifyOwnerLUA,
		[]string{lease.lockKey, lease.fenceKey},
		lease.holder, lease.hasFence(), strconv.FormatUint(lease.round, 10), lease.nonce,
		strconv.FormatUint(uint64(lease.partition), 10), strconv.FormatUint(lease.counter, 10))
	if err != nil {
		return err
	}
	if tag == "OK" {
		return nil
	}
	return errOwnership("分区 %d：owner-fence 校验失败(%s)，拒绝改 disposition(留 PEL 交新 owner)", lease.partition, tag)
}

// assertOpOwns 重入身份校验：marker 记的 transition_operation_id 必须 == 本 op，否则 OperationConflict。
func assertOpOwns(ctx context.Context, client redis.UniversalClient, marker, opID string) error {
	owner, err := hgetStr(ctx, client, marker, "transition_operation_id")
	if err != nil {
		return err
	}
	if owner == nil || *owner == "" || *owner == opID {
		return nil
	}
	return errOpConflict("在途转换属 operation=%s，本 operation=%s 不得接管", *owner, opID)
}

// park Park 一批毒消息（coordinator 在重投超限 + policy=Park/Dlq 时调用）。records=(源 entry ID, payload)。
func park(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, lockFull, holder string, records []record) (string, error) {
	// 空 records 守门（fail-closed，绝不 park 空批 → 防分区冻结 + 毒消息静默丢失）。
	if len(records) == 0 {
		return "", errConfig("分区 %d park 被拒：records 为空", p)
	}
	parkID := randToken()
	nowMs := time.Now().UnixMilli()
	args := []interface{}{holder, l.Group(), parkID, nowMs, len(records)}
	for _, r := range records {
		args = append(args, r.id, r.body)
	}
	keys := []string{lockFull, l.Stream(p), quarantineKey(l, parkID), markerKey(l, p), parkedIndexKey(l, p)}
	res, err := client.Eval(ctx, parkLUA, keys, args...).Result()
	if err != nil {
		return "", wrapRedis(err, "park eval 失败")
	}
	if n, ok := res.(int64); ok && n == 1 {
		return parkID, nil
	}
	return "", errConfig("park 被拒绝(fenced 校验失败): %v", res)
}

// takeoverKind 接管时 disposition 归约结果种类。
type takeoverKind int

const (
	takeoverNotParked     takeoverKind = iota // 无处置在途 → 可进 Recovering/Ready
	takeoverFrozen                            // 处置在途（marker 非终态）→ 冻结禁业务 poll
	takeoverAutoResumeDlq                     // auto-DLQ 在途 → 接管方自动续作到终态
	takeoverInconsistent                      // marker/index 不一致或损坏 → fail-closed 放弃接管
)

// takeoverResult 接管归约结果（marker 是权威事实源，index 仅校验）。
type takeoverResult struct {
	kind        takeoverKind
	parkID      string
	operationID string
	reason      string
}

// takeoverDisposition 接管时归约 disposition marker + parked index（对照 Rust takeover_disposition）。
func takeoverDisposition(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32) (takeoverResult, error) {
	mkey := markerKey(l, p)
	mstate, err := hgetStr(ctx, client, mkey, "state")
	if err != nil {
		return takeoverResult{}, err
	}
	mpark, err := hgetStr(ctx, client, mkey, "park_id")
	if err != nil {
		return takeoverResult{}, err
	}
	mop, err := hgetStr(ctx, client, mkey, "transition_operation_id")
	if err != nil {
		return takeoverResult{}, err
	}
	index, err := getStr(ctx, client, parkedIndexKey(l, p))
	if err != nil {
		return takeoverResult{}, err
	}

	if mstate == nil {
		// marker 缺失：index 也缺失 → 真正未 Park；index 存在 → 不确定，fail-closed。
		if index == nil {
			return takeoverResult{kind: takeoverNotParked}, nil
		}
		return takeoverResult{kind: takeoverInconsistent,
			reason: "parked index 存在但 disposition marker 缺失：Park 元数据可能部分丢失，需对账"}, nil
	}
	s := *mstate
	if dispositionTerminal[s] {
		// 终态：不冻结（index 残留仅告警放行）。
		return takeoverResult{kind: takeoverNotParked}, nil
	}
	if dispositionNonTerminal[s] {
		parkID := ""
		if mpark != nil {
			parkID = *mpark
		}
		if parkID == "" {
			return takeoverResult{kind: takeoverInconsistent,
				reason: "disposition marker 非终态(" + s + ")但缺 park_id，无法恢复"}, nil
		}
		// auto-DLQ 在途（DlqPublishing + auto: op）→ 接管方自动续作。
		if s == "DlqPublishing" && mop != nil && isAutoOp(*mop) {
			return takeoverResult{kind: takeoverAutoResumeDlq, parkID: parkID, operationID: *mop}, nil
		}
		return takeoverResult{kind: takeoverFrozen, parkID: parkID}, nil
	}
	// 未知 marker 状态：fail-closed。
	return takeoverResult{kind: takeoverInconsistent, reason: "未知 disposition marker 状态: " + s}, nil
}

// parkedID 查询分区 Park 信息（管理/诊断）。损坏状态返回错误（不误报 None）。
func parkedID(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32) (*string, error) {
	r, err := takeoverDisposition(ctx, client, l, p)
	if err != nil {
		return nil, err
	}
	switch r.kind {
	case takeoverNotParked:
		return nil, nil
	case takeoverFrozen, takeoverAutoResumeDlq:
		pk := r.parkID
		return &pk, nil
	default:
		return nil, errProtocol("分区 %d disposition 状态不一致/损坏: %s", p, r.reason)
	}
}

// ── planned-ID reservations 协议辅助（resume/dlq/force 共用）──

// parseSID 解析 stream ID "ms-seq"。无 '-' 时整串作 ms、seq=0
// （对齐 Rust splitn(2,'-')+unwrap_or("0")：裸 "100" 解析为 (100,0) 而非失败）。
func parseSID(s string) (uint64, uint64, bool) {
	dash := strings.IndexByte(s, '-')
	if dash < 0 {
		ms, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		return ms, 0, true
	}
	ms, err1 := strconv.ParseUint(s[:dash], 10, 64)
	seq, err2 := strconv.ParseUint(s[dash+1:], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return ms, seq, true
}

// planIDs 从 base(last-generated-id) 起预约 n 个严格递增 ID（seq 溢出进位 ms+1；不 wrapping）。
func planIDs(baseMs, baseSeq uint64, n int) ([]string, error) {
	ms, seq := baseMs, baseSeq
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		if seq == ^uint64(0) {
			if ms == ^uint64(0) {
				return nil, errConfig("StreamIdExhausted: ID 空间耗尽")
			}
			ms++
			seq = 0
		} else {
			seq++
		}
		out = append(out, itoa(ms)+"-"+itoa(seq))
	}
	return out, nil
}

// lastGenerated 读源 stream 的 last-generated-id（stream 不存在 → 0-0）。
func lastGenerated(ctx context.Context, client redis.UniversalClient, stream string) (uint64, uint64, error) {
	info, err := client.XInfoStream(ctx, stream).Result()
	if err != nil {
		if strings.Contains(err.Error(), "no such key") {
			return 0, 0, nil
		}
		return 0, 0, wrapRedis(err, "XINFO STREAM %s 失败", stream)
	}
	ms, seq, ok := parseSID(info.LastGeneratedID)
	if !ok {
		return 0, 0, errProtocol("XINFO STREAM %s last-generated-id 不可解析: %q", stream, info.LastGeneratedID)
	}
	return ms, seq, nil
}

// loadQuarantinePayloads 读 quarantine 批次全部 payload（fail-closed：缺字段=损坏，绝不空字节替代）。
func loadQuarantinePayloads(ctx context.Context, client redis.UniversalClient, qkey string, p uint32, parkID string) ([][]byte, error) {
	nPtr, err := hgetUint(ctx, client, qkey, "n")
	if err != nil {
		return nil, err
	}
	if nPtr == nil {
		return nil, errProtocol("quarantine 损坏：分区 %d park_id=%s 缺 'n' 字段(fail-closed)", p, parkID)
	}
	n := *nPtr
	// 预分配封顶：n 来自 Redis hash 字段，若 Redis 被篡改/损坏返回巨大 n，直接 make(0,n) 会 OOM。
	// 容量仅是提示，append 会按需增长；封顶不影响正确性（缺字段在循环里 fail-closed 报错）。
	capHint := n
	if capHint > 4096 {
		capHint = 4096
	}
	payloads := make([][]byte, 0, capHint)
	for i := uint64(0); i < n; i++ {
		pl, exists, herr := hgetBytes(ctx, client, qkey, itoa(i))
		if herr != nil {
			return nil, herr
		}
		if !exists {
			return nil, errProtocol("quarantine 损坏：分区 %d park_id=%s 缺第 %d 条 payload(n=%d，fail-closed)", p, parkID, i, n)
		}
		payloads = append(payloads, pl)
	}
	return payloads, nil
}

// reconcileOne 单条 reservation 对账：返回 (true,nil)=已确认发布；(false,nil)=Indeterminate；
// (false, RETRYABLE 哨兵)=可安全首发；其他 err 上抛。用 errRetryableSignal 表示 RETRYABLE。
var errRetryableSignal = errConfig("RETRYABLE")

func reconcileOne(ctx context.Context, client redis.UniversalClient, stream, planned string, expectPayload []byte) (bool, error) {
	rows, err := client.XRangeN(ctx, stream, planned, planned, 1).Result()
	if err != nil {
		return false, wrapRedis(err, "reconcile XRANGE 失败")
	}
	if len(rows) > 0 {
		// entry 存在：取 data field 与 quarantine 原文逐字节比对。
		if v, ok := rows[0].Values[dataField]; ok {
			return asBytes(v) != nil && string(asBytes(v)) == string(expectPayload), nil
		}
		return false, nil // 结构异常：保守 Indeterminate
	}
	// entry 不存在：last-gen < planned → 可补发；≥ → Indeterminate。
	lgMs, lgSeq, lerr := lastGenerated(ctx, client, stream)
	if lerr != nil {
		return false, lerr
	}
	plMs, plSeq, ok := parseSID(planned)
	if !ok {
		return false, errProtocol("reconcile：planned ID 不可解析: %q", planned)
	}
	if lgMs < plMs || (lgMs == plMs && lgSeq < plSeq) {
		return false, errRetryableSignal
	}
	return false, nil
}

// xaddExplicit 显式 ID XADD（写 data field）；写出后断线 → ExecutionUnknown（可重入）。
func xaddExplicit(ctx context.Context, client redis.UniversalClient, stream, id string, payload []byte) error {
	err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		ID:     id,
		Values: map[string]interface{}{dataField: payload},
	}).Err()
	if err == nil {
		return nil
	}
	if isRedisIOError(err) {
		return errExecUnknown("分区发布 planned=%s 写出后断线: %v", id, err)
	}
	return err
}

// publishReserved 按 reservations 逐条发布 + 对账；全部确认才收尾到终态（resume/dlq 共用）。
func publishReserved(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32,
	marker, qkey string, planned []string, payloads [][]byte, targetStream, finalState, indeterminateState string) ([]string, error) {

	var uncertain []int
	for i := range planned {
		pid, payload := planned[i], payloads[i]
		ok, err := reconcileOne(ctx, client, targetStream, pid, payload)
		switch {
		case err == nil && ok:
			continue // 已发布且一致
		case err == nil && !ok:
			uncertain = append(uncertain, i)
			continue
		case err == errRetryableSignal:
			// entry 不存在且 last-gen < planned：执行显式 ID XADD。
			werr := xaddExplicit(ctx, client, targetStream, pid, payload)
			if werr == nil {
				continue
			}
			// 写出后断线 → ExecutionUnknown 上抛（marker 留 *Publishing 可重入）。
			var pe *perr
			if asPerr(werr, &pe) && pe.kind == kindExecutionUnknown {
				return nil, werr
			}
			// 否则视为「被越过」→ 复账（第二次 reconcile 的错误也传播）。
			ok2, e2 := reconcileOne(ctx, client, targetStream, pid, payload)
			if e2 != nil && e2 != errRetryableSignal {
				return nil, e2
			}
			if ok2 {
				continue
			}
			uncertain = append(uncertain, i)
		default:
			return nil, err // 真实网络/协议错误：上抛
		}
	}

	if len(uncertain) > 0 {
		uj, _ := json.Marshal(uncertain)
		if err := client.HSet(ctx, marker, "uncertain", string(uj)).Err(); err != nil {
			return nil, wrapRedis(err, "写 uncertain 失败")
		}
		if err := client.HSet(ctx, marker, "state", indeterminateState).Err(); err != nil {
			return nil, wrapRedis(err, "写 indeterminate state 失败")
		}
		return nil, errPublishIndeterminate("分区 %d 有 %d 条 reservation 结果不确定(indexes=%v)：需 force_republish 或人工对账", p, len(uncertain), uncertain)
	}

	// 全部确认 → 收尾：先写终态事实，最后删 quarantine（任一步后 crash 重入都落终态分支幂等补删）。
	if err := client.HSet(ctx, marker, "new_ids", strings.Join(planned, ",")).Err(); err != nil {
		return nil, wrapRedis(err, "写 new_ids 失败")
	}
	if err := client.HSet(ctx, marker, "state", finalState).Err(); err != nil {
		return nil, wrapRedis(err, "写终态失败")
	}
	if err := client.Del(ctx, parkedIndexKey(l, p)).Err(); err != nil {
		return nil, wrapRedis(err, "删 parked index 失败")
	}
	if err := client.Del(ctx, qkey).Err(); err != nil {
		return nil, wrapRedis(err, "删 quarantine 失败")
	}
	if err := client.Expire(ctx, marker, terminalTTL).Err(); err != nil {
		return nil, wrapRedis(err, "设 marker TTL 失败")
	}
	return planned, nil
}

// publishStep 发布步骤（resume/dlq 共用）：marker 已认领进 *Publishing 态后调用。
// 读 planned（缺失则补规划，用 HSETNX 独占首写），读 payload（fail-closed），逐条发布对账。
func publishStep(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32,
	marker, qkey, parkID, targetStream, finalState, indeterminateState string) ([]string, error) {

	plannedStr, err := hgetStr(ctx, client, marker, "planned")
	if err != nil {
		return nil, err
	}
	var planned []string
	if plannedStr != nil && *plannedStr != "" {
		if jerr := json.Unmarshal([]byte(*plannedStr), &planned); jerr != nil {
			return nil, errCodec("planned 解析失败: %v", jerr)
		}
	} else {
		// 认领成功但崩溃在写 planned 之前：按当前 target last-gen 重新规划，HSETNX 独占首写。
		payloads, perr := loadQuarantinePayloads(ctx, client, qkey, p, parkID)
		if perr != nil {
			return nil, perr
		}
		ms, seq, lerr := lastGenerated(ctx, client, targetStream)
		if lerr != nil {
			return nil, lerr
		}
		pl, plerr := planIDs(ms, seq, len(payloads))
		if plerr != nil {
			return nil, plerr
		}
		plJSON, _ := json.Marshal(pl)
		won, herr := client.HSetNX(ctx, marker, "planned", string(plJSON)).Result()
		if herr != nil {
			return nil, wrapRedis(herr, "HSETNX planned 失败")
		}
		if won {
			planned = pl
		} else {
			existing, _ := hgetStr(ctx, client, marker, "planned")
			if existing == nil {
				return nil, errCodec("planned 读回为空")
			}
			if jerr := json.Unmarshal([]byte(*existing), &planned); jerr != nil {
				return nil, errCodec("planned 读回解析失败: %v", jerr)
			}
		}
	}
	payloads, err := loadQuarantinePayloads(ctx, client, qkey, p, parkID)
	if err != nil {
		return nil, err
	}
	if len(payloads) != len(planned) {
		return nil, errProtocol("quarantine 损坏：分区 %d payload 数 %d 与 planned 数 %d 不符", p, len(payloads), len(planned))
	}
	return publishReserved(ctx, client, l, p, marker, qkey, planned, payloads, targetStream, finalState, indeterminateState)
}

// resume Resume：planned-ID reservations 协议（幂等可重入；对照 Rust disposition::resume）。
func resume(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, lease *ownerLease) ([]string, error) {
	if err := verifyOwnerFenced(ctx, client, lease); err != nil {
		return nil, err
	}
	marker := markerKey(l, p)
	state, parkID, err := readMarkerStatePark(ctx, client, marker, p)
	if err != nil {
		return nil, err
	}
	stream := l.Stream(p)
	qkey := quarantineKey(l, parkID)
	switch state {
	case "Parked":
		// 先 CAS 认领 Parked → ResumePublishing（并发管理操作只一个成功），再规划发布。
		if _, cerr := claimTransition(ctx, client, marker, "Parked", "ResumePublishing", lease); cerr != nil {
			return nil, cerr
		}
		return publishStep(ctx, client, l, p, marker, qkey, parkID, stream, "Resumed", "ResumeIndeterminate")
	case "ResumePublishing":
		// 重入（认领后/发布中 crash）：须同一 operation 才能续作。
		if aerr := assertOpOwns(ctx, client, marker, lease.operationID); aerr != nil {
			return nil, aerr
		}
		return publishStep(ctx, client, l, p, marker, qkey, parkID, stream, "Resumed", "ResumeIndeterminate")
	case "ResumeIndeterminate":
		return nil, errInDoubt("分区 %d 处于 ResumeIndeterminate：普通 resume 被拒，需 force_republish 或人工对账", p)
	case "Resumed":
		// 幂等：已完成。终态重入幂等补删 index/quarantine + 补 EXPIRE。
		return terminalCleanup(ctx, client, l, p, marker, qkey)
	default:
		return nil, errConfig("分区 %d marker 状态 %s，拒绝 resume", p, state)
	}
}

// dlqFromParked Dlq：把 Parked 消息按 planned-ID 协议发布到 DLQ stream（与 resume 同构）。
func dlqFromParked(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, lease *ownerLease) ([]string, error) {
	if err := verifyOwnerFenced(ctx, client, lease); err != nil {
		return nil, err
	}
	marker := markerKey(l, p)
	state, parkID, err := readMarkerStatePark(ctx, client, marker, p)
	if err != nil {
		return nil, err
	}
	dlq := dlqStreamKey(l)
	qkey := quarantineKey(l, parkID)
	switch state {
	case "Parked":
		if _, cerr := claimTransition(ctx, client, marker, "Parked", "DlqPublishing", lease); cerr != nil {
			return nil, cerr
		}
		return publishStep(ctx, client, l, p, marker, qkey, parkID, dlq, "Dlqed", "DlqIndeterminate")
	case "DlqPublishing":
		if aerr := assertOpOwns(ctx, client, marker, lease.operationID); aerr != nil {
			return nil, aerr
		}
		return publishStep(ctx, client, l, p, marker, qkey, parkID, dlq, "Dlqed", "DlqIndeterminate")
	case "DlqIndeterminate":
		return nil, errInDoubt("分区 %d 处于 DlqIndeterminate：需人工对账", p)
	case "Dlqed":
		return terminalCleanup(ctx, client, l, p, marker, qkey)
	default:
		return nil, errConfig("分区 %d marker 状态 %s，拒绝 dlq", p, state)
	}
}

// dropParked Drop：放弃 Park 消息（payload 删除，marker 终态 Dropped 留审计；清理可重入）。
func dropParked(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, lease *ownerLease) error {
	if err := verifyOwnerFenced(ctx, client, lease); err != nil {
		return err
	}
	marker := markerKey(l, p)
	state, parkID, err := readMarkerStatePark(ctx, client, marker, p)
	if err != nil {
		return err
	}
	switch state {
	case "Parked":
		if _, cerr := claimTransition(ctx, client, marker, "Parked", "Dropping", lease); cerr != nil {
			return cerr
		}
	case "Dropping":
		if aerr := assertOpOwns(ctx, client, marker, lease.operationID); aerr != nil {
			return aerr
		}
	case "Dropped":
		// 终态幂等清理（不再校验 op）。
	default:
		return errConfig("分区 %d marker 状态 %s，非 Parked，拒绝 drop", p, state)
	}
	// 幂等清理：删 quarantine + index → 切终态 Dropped → 设 TTL。
	if derr := client.Del(ctx, quarantineKey(l, parkID)).Err(); derr != nil {
		return wrapRedis(derr, "删 quarantine 失败")
	}
	if derr := client.Del(ctx, parkedIndexKey(l, p)).Err(); derr != nil {
		return wrapRedis(derr, "删 parked index 失败")
	}
	if herr := client.HSet(ctx, marker, "state", "Dropped").Err(); herr != nil {
		return wrapRedis(herr, "写 Dropped 失败")
	}
	if eerr := client.Expire(ctx, marker, terminalTTL).Err(); eerr != nil {
		return wrapRedis(eerr, "设 marker TTL 失败")
	}
	return nil
}

// forceRepublish ForceRepublish：仅 ResumeIndeterminate 可调；为不确定 index 分配全新 planned 重发
// （显式接受重复/变序风险；审计字段记录新旧 planned 对照）。对照 Rust force_republish。
func forceRepublish(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, lease *ownerLease) ([]string, error) {
	if err := verifyOwnerFenced(ctx, client, lease); err != nil {
		return nil, err
	}
	marker := markerKey(l, p)
	statePtr, err := hgetStr(ctx, client, marker, "state")
	if err != nil {
		return nil, err
	}
	st := ""
	if statePtr != nil {
		st = *statePtr
	}
	if st != "ResumeIndeterminate" && st != "ForcePublishing" {
		return nil, errConfig("分区 %d 非 ResumeIndeterminate(当前 %q)，force_republish 被拒", p, st)
	}
	if st == "ForcePublishing" {
		if aerr := assertOpOwns(ctx, client, marker, lease.operationID); aerr != nil {
			return nil, aerr
		}
	}

	// Phase 0：只读预检，绝不改状态。
	parkIDPtr, err := hgetStr(ctx, client, marker, "park_id")
	if err != nil {
		return nil, err
	}
	if parkIDPtr == nil || *parkIDPtr == "" {
		return nil, errProtocol("分区 %d force：marker 缺 park_id(损坏)", p)
	}
	parkID := *parkIDPtr
	qkey := quarantineKey(l, parkID)
	plannedStr, err := hgetStr(ctx, client, marker, "planned")
	if err != nil {
		return nil, err
	}
	if plannedStr == nil {
		return nil, errProtocol("分区 %d force：marker 缺 planned 字段(损坏)", p)
	}
	var planned []string
	if jerr := json.Unmarshal([]byte(*plannedStr), &planned); jerr != nil {
		return nil, errProtocol("分区 %d force：planned 损坏不可解析: %v", p, jerr)
	}
	uncertainStr, err := hgetStr(ctx, client, marker, "uncertain")
	if err != nil {
		return nil, err
	}
	if uncertainStr == nil {
		return nil, errProtocol("分区 %d force：marker 缺 uncertain 字段(损坏)", p)
	}
	var uncertain []int
	if jerr := json.Unmarshal([]byte(*uncertainStr), &uncertain); jerr != nil {
		return nil, errProtocol("分区 %d force：uncertain 损坏不可解析: %v", p, jerr)
	}
	if len(uncertain) == 0 {
		return nil, errProtocol("分区 %d force：uncertain 为空，不应进入 force", p)
	}
	// 拒绝重复 / 越界 index。
	seen := make(map[int]bool, len(uncertain))
	for _, i := range uncertain {
		if i < 0 || i >= len(planned) {
			return nil, errProtocol("分区 %d force：uncertain index %d 越界(planned.len=%d)", p, i, len(planned))
		}
		if seen[i] {
			return nil, errProtocol("分区 %d force：uncertain 含重复 index %d", p, i)
		}
		seen[i] = true
	}
	// 预读全部 uncertain payload（fail-closed）。
	type idxPayload struct {
		i  int
		pl []byte
	}
	payloads := make([]idxPayload, 0, len(uncertain))
	for _, i := range uncertain {
		pl, exists, herr := hgetBytes(ctx, client, qkey, itoa(uint64(i)))
		if herr != nil {
			return nil, herr
		}
		if !exists {
			return nil, errProtocol("quarantine 损坏：分区 %d park_id=%s 缺第 %d 条 payload，force 拒绝", p, parkID, i)
		}
		payloads = append(payloads, idxPayload{i: i, pl: pl})
	}

	// Phase 1：预检全过才 CAS 认领 ResumeIndeterminate → ForcePublishing。
	if st == "ResumeIndeterminate" {
		if _, cerr := claimTransition(ctx, client, marker, "ResumeIndeterminate", "ForcePublishing", lease); cerr != nil {
			return nil, cerr
		}
	}

	// Phase 2：逐 index 对账/重发（每个 index 在 XADD 前先持久化 force:{i}=target，重入只对账同 target）。
	stream := l.Stream(p)
	finalIDs := append([]string(nil), planned...)
	type auditRec struct {
		i     int
		oldID string
		newID string
	}
	var audit []auditRec
	for _, ip := range payloads {
		i, payload := ip.i, ip.pl
		itemField := "force:" + itoa(uint64(i))
		// 重入：本 index 已提交过 target → 只对账/补发同一 target。
		if tPtr, terr := hgetStr(ctx, client, marker, itemField); terr != nil {
			return nil, terr
		} else if tPtr != nil {
			target := *tPtr
			ok, rerr := reconcileOne(ctx, client, stream, target, payload)
			switch {
			case rerr == nil && ok:
				finalIDs[i] = target
				continue
			case rerr == errRetryableSignal:
				if werr := xaddForceTarget(ctx, client, stream, target, payload, i); werr != nil {
					return nil, werr
				}
				finalIDs[i] = target
				continue
			case rerr == nil && !ok:
				// 已提交 target 被越过且从未发布 = 死 target：弃死、重分配 > last-gen 的全新 target。
				ms, seq, lerr := lastGenerated(ctx, client, stream)
				if lerr != nil {
					return nil, lerr
				}
				fresh, ferr := planIDs(ms, seq, 1)
				if ferr != nil {
					return nil, ferr
				}
				if herr := client.HSet(ctx, marker, itemField, fresh[0]).Err(); herr != nil {
					return nil, wrapRedis(herr, "覆写死 target 失败")
				}
				if werr := xaddForceTarget(ctx, client, stream, fresh[0], payload, i); werr != nil {
					return nil, werr
				}
				audit = append(audit, auditRec{i: i, oldID: target, newID: fresh[0]})
				finalIDs[i] = fresh[0]
				continue
			default:
				return nil, rerr
			}
		}
		// 首次：决定 target。
		var target string
		ok, rerr := reconcileOne(ctx, client, stream, planned[i], payload)
		switch {
		case rerr == nil && ok:
			finalIDs[i] = planned[i]
			continue // 原 planned 已发布且一致
		case rerr == errRetryableSignal:
			target = planned[i]
		case rerr == nil && !ok:
			ms, seq, lerr := lastGenerated(ctx, client, stream)
			if lerr != nil {
				return nil, lerr
			}
			fresh, ferr := planIDs(ms, seq, 1)
			if ferr != nil {
				return nil, ferr
			}
			target = fresh[0]
		default:
			return nil, rerr
		}
		if herr := client.HSet(ctx, marker, itemField, target).Err(); herr != nil {
			return nil, wrapRedis(herr, "持久化 force target 失败")
		}
		if werr := xaddForceTarget(ctx, client, stream, target, payload, i); werr != nil {
			return nil, werr
		}
		if target != planned[i] {
			audit = append(audit, auditRec{i: i, oldID: planned[i], newID: target})
		}
		finalIDs[i] = target
	}

	// Phase 3 收尾：先写完整 terminal 事实，再删 quarantine。
	if herr := client.HSet(ctx, marker, "forced", "1").Err(); herr != nil {
		return nil, wrapRedis(herr, "写 forced 失败")
	}
	auditJSON, _ := json.Marshal(audit)
	if herr := client.HSet(ctx, marker, "force_audit", string(auditJSON)).Err(); herr != nil {
		return nil, wrapRedis(herr, "写 force_audit 失败")
	}
	if herr := client.HSet(ctx, marker, "new_ids", strings.Join(finalIDs, ",")).Err(); herr != nil {
		return nil, wrapRedis(herr, "写 new_ids 失败")
	}
	if herr := client.HSet(ctx, marker, "state", "Resumed").Err(); herr != nil {
		return nil, wrapRedis(herr, "写 Resumed 失败")
	}
	if derr := client.Del(ctx, parkedIndexKey(l, p)).Err(); derr != nil {
		return nil, wrapRedis(derr, "删 parked index 失败")
	}
	if derr := client.Del(ctx, qkey).Err(); derr != nil {
		return nil, wrapRedis(derr, "删 quarantine 失败")
	}
	if eerr := client.Expire(ctx, marker, terminalTTL).Err(); eerr != nil {
		return nil, wrapRedis(eerr, "设 marker TTL 失败")
	}
	return finalIDs, nil
}

// xaddForceTarget force 的显式-ID XADD（写已提交 target）。断线 → ExecutionUnknown；被越过 → 复账。
func xaddForceTarget(ctx context.Context, client redis.UniversalClient, stream, target string, payload []byte, i int) error {
	err := client.XAdd(ctx, &redis.XAddArgs{Stream: stream, ID: target, Values: map[string]interface{}{dataField: payload}}).Err()
	if err == nil {
		return nil
	}
	if isRedisIOError(err) {
		return errExecUnknown("force XADD target=%s(index %d)写出后断线: %v", target, i, err)
	}
	ok, rerr := reconcileOne(ctx, client, stream, target, payload)
	if rerr != nil && rerr != errRetryableSignal {
		return rerr
	}
	if ok {
		return nil
	}
	return errPublishIndeterminate("force index %d：target=%s 被越过且无法发布(真不确定)，需 operator 介入", i, target)
}

// forceTakeover 通用 liveness-takeover：强制接管卡死的在途 *Publishing/Dropping（原 op 已死）。
// state-CAS 覆写 transition_operation_id 为本 op 后续作到终态。对照 Rust force_takeover。
func forceTakeover(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, lease *ownerLease) ([]string, error) {
	if err := verifyOwnerFenced(ctx, client, lease); err != nil {
		return nil, err
	}
	marker := markerKey(l, p)
	statePtr, err := hgetStr(ctx, client, marker, "state")
	if err != nil {
		return nil, err
	}
	if statePtr == nil {
		return nil, errConfig("分区 %d 无 marker，无在途转换可接管", p)
	}
	state := *statePtr
	switch state {
	case "ResumePublishing", "DlqPublishing", "ForcePublishing", "Dropping":
	default:
		return nil, errConfig("分区 %d state=%s 非可接管的在途 *Publishing/Dropping", p, state)
	}
	// state-CAS 覆写 op（仅当 state 未变才覆写，防把活 op 刚推进的状态覆盖）。
	res, err := client.Eval(ctx, takeoverLUA, []string{marker}, state, lease.operationID).Result()
	if err != nil {
		return nil, wrapRedis(err, "takeover eval 失败")
	}
	if n, ok := res.(int64); !ok || n != 1 {
		return nil, errOpConflict("分区 %d 接管期间 state 已从 %s 变更(原 op 可能仍活跃)", p, state)
	}
	switch state {
	case "ResumePublishing":
		return resume(ctx, client, l, p, lease)
	case "DlqPublishing":
		return dlqFromParked(ctx, client, l, p, lease)
	case "ForcePublishing":
		return forceRepublish(ctx, client, l, p, lease)
	case "Dropping":
		if derr := dropParked(ctx, client, l, p, lease); derr != nil {
			return nil, derr
		}
		return nil, nil
	default:
		return nil, errConfig("unreachable")
	}
}

// ── 共用小工具 ──

// readMarkerStatePark 读 marker 的 state + park_id（任一缺失 → 无 Park 记录）。
func readMarkerStatePark(ctx context.Context, client redis.UniversalClient, marker string, p uint32) (string, string, error) {
	state, err := hgetStr(ctx, client, marker, "state")
	if err != nil {
		return "", "", err
	}
	parkID, err := hgetStr(ctx, client, marker, "park_id")
	if err != nil {
		return "", "", err
	}
	if state == nil || parkID == nil {
		return "", "", errConfig("分区 %d 无 Park 记录", p)
	}
	return *state, *parkID, nil
}

// terminalCleanup 终态重入幂等补删 index+quarantine + 补 EXPIRE，并返回已发布的 new_ids。
func terminalCleanup(ctx context.Context, client redis.UniversalClient, l KeyLayout, p uint32, marker, qkey string) ([]string, error) {
	if err := client.Del(ctx, parkedIndexKey(l, p)).Err(); err != nil {
		return nil, wrapRedis(err, "删 parked index 失败")
	}
	if err := client.Del(ctx, qkey).Err(); err != nil {
		return nil, wrapRedis(err, "删 quarantine 失败")
	}
	if err := client.Expire(ctx, marker, terminalTTL).Err(); err != nil {
		return nil, wrapRedis(err, "设 marker TTL 失败")
	}
	idsPtr, err := hgetStr(ctx, client, marker, "new_ids")
	if err != nil {
		return nil, err
	}
	if idsPtr == nil || *idsPtr == "" {
		return nil, nil
	}
	parts := strings.Split(*idsPtr, ",")
	out := parts[:0]
	for _, s := range parts {
		if s != "" {
			out = append(out, s)
		}
	}
	return out, nil
}

// asPerr 把 err 解包为 *perr（errors.As 薄封装，避免每处声明 var）。
func asPerr(err error, target **perr) bool {
	return errorsAs(err, target)
}
