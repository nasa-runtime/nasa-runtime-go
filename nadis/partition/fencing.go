package partition

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// fencing.go —— V2 FencingStamp / bootstrap 状态机（对照 Rust partition/fencing.rs）。
//
// 解决的问题：holds 双检查（V1）在「检查与 ACK 之间」仍有失锁窗口——V2 用**单 Lua 原子
// 校验 holder + 任期 stamp 后才 XACK**，旧 owner（更早任期）的迟到 ACK 被 counter 比较拒绝（STALE）。
//
// fencing token 定宽零填充：counter 由 HINCRBY 单调产生，本模块把它格式化成 20 位零填充
// 十进制字符串（fmtFenceToken），使**字典序 == 数值序**——这样即使下游用字符串比较
// （如 ZSET member / Lua 字符串 HGET 比对）也不会出现 "10" < "9" 的错排。
//
// 多 group 隔离的关键坑（seed_tag 修复）：全局 bootstrap marker 是 **namespace 级**
// （nasa:fence-bootstrap:{ns}），但每个组有自己的 per-tag fence（{prefix}:fence）。新隔离组
// 首次 Bootstrap 时全局 marker 可能已 Ready（被默认组/别的组建好），此时**不能**直接返回，
// 必须用全局**既有** round/nonce 去 seed 本组的 tag（seedTag）——否则本组 fence 永远不 Ready，
// 本组所有分区的 acquireStamp/fencedAck 全被拒。这正是「组级围栏 marker 带 group tag」修复。

// 全局 bootstrap marker key。
func bootstrapKey(namespace string) string { return "nasa:fence-bootstrap:" + namespace }

// bootstrap owner lease key（SET NX PX 独占，值 = owner token）。
func bootstrapOwnerKey(namespace string) string { return "nasa:fence-bootstrap-owner:" + namespace }

// per-tag fence HASH key。
func fenceKey(l KeyLayout) string { return l.Prefix + ":fence" }

const (
	// owner lease TTL：远大于 bootstrap 实际耗时（几个 RTT）；过期 = owner 崩溃，新 owner 接管。
	ownerLeaseTTLMs = 10_000
	// 非 owner 等待 Ready 的轮询间隔 / 总等待上限。
	waitPollMs     = 200
	waitDeadlineMs = 30_000
	// fenceTokenWidth fencing token 的定宽零填充宽度（20 位足够容纳 i64::MAX）。
	fenceTokenWidth = 20
)

// fmtFenceToken 把单调 counter 格式化为定宽零填充十进制（字典序 == 数值序）。
// 对照需求：fencing token 单调 + 定宽零填充使字典序=数值序（fmt.Sprintf("%020d", n)）。
func fmtFenceToken(n uint64) string {
	s := strconv.FormatUint(n, 10)
	if len(s) >= fenceTokenWidth {
		return s
	}
	buf := make([]byte, fenceTokenWidth)
	pad := fenceTokenWidth - len(s)
	for i := 0; i < pad; i++ {
		buf[i] = '0'
	}
	copy(buf[pad:], s)
	return string(buf)
}

// token 匹配才 DEL 的释放 Lua（防误删新 owner 的 lease）。逐字节照搬 Rust RELEASE_OWNER_LUA。
const releaseOwnerLUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
`

// per-tag init Lua（v3.8 五规则）。逐字节照搬 Rust TAG_INIT_LUA。
const tagInitLUA = `
local state = redis.call('HGET', KEYS[1], 'state')
local round = tonumber(redis.call('HGET', KEYS[1], 'round') or '0')
local input = tonumber(ARGV[1])
if state == false then
    redis.call('HSET', KEYS[1], 'state', 'Initializing', 'round', ARGV[1], 'epoch', ARGV[2])
    return 'OK'
end
if round == input then
    if redis.call('HGET', KEYS[1], 'epoch') == false then return 'CORRUPT' end
    return 'OK'
end
if round > input then return 'REJECT_OLD_OWNER' end
if state == 'Initializing' then
    local keys = redis.call('HKEYS', KEYS[1])
    for _, k in ipairs(keys) do
        if string.sub(k, 1, 2) == 'c:' then return 'REJECT_HAS_COUNTERS' end
    end
    redis.call('DEL', KEYS[1])
    redis.call('HSET', KEYS[1], 'state', 'Initializing', 'round', ARGV[1], 'epoch', ARGV[2])
    return 'OK'
end
return 'REJECT_READY'
`

// per-tag activate Lua（同 round 才激活；写 nonce；幂等）。逐字节照搬 Rust TAG_ACTIVATE_LUA。
const tagActivateLUA = `
local round = redis.call('HGET', KEYS[1], 'round')
if round ~= ARGV[1] then return 'ROUND_MISMATCH' end
redis.call('HSET', KEYS[1], 'state', 'Ready', 'nonce', ARGV[2])
return 'OK'
`

// acquire stamp Lua：校验 Ready+round+nonce → HINCRBY c:{p} → 返回 {epoch, counter}。
// 逐字节照搬 Rust ACQUIRE_STAMP_LUA。
const acquireStampLUA = `
if redis.call('HGET', KEYS[1], 'state') ~= 'Ready' then return {'FENCE_NOT_READY'} end
if redis.call('HGET', KEYS[1], 'round') ~= ARGV[1] then return {'ROUND_MISMATCH'} end
if redis.call('HGET', KEYS[1], 'nonce') ~= ARGV[2] then return {'NONCE_MISMATCH'} end
local c = redis.call('HINCRBY', KEYS[1], 'c:' .. ARGV[3], 1)
local epoch = redis.call('HGET', KEYS[1], 'epoch')
return {'OK', epoch, tostring(c)}
`

// V2 fenced ACK Lua：holder + fence 三元组 + 任期 counter 全部原子校验后才 XACK。
// KEYS=[锁key, stream, fence]；ARGV=[holder, group, round, nonce, p, my_counter, id...]
// 逐字节照搬 Rust FENCED_ACK_LUA。
const fencedAckLUA = `
if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then return 'NOT_HOLDER' end
if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then return 'FENCE_NOT_READY' end
if redis.call('HGET', KEYS[3], 'round') ~= ARGV[3] then return 'ROUND_MISMATCH' end
if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[4] then return 'NONCE_MISMATCH' end
local cur = redis.call('HGET', KEYS[3], 'c:' .. ARGV[5])
if cur ~= ARGV[6] then return 'STALE_STAMP' end
local n = 0
for i = 7, #ARGV do
    n = n + redis.call('XACK', KEYS[2], ARGV[2], ARGV[i])
end
return n
`

// fencingStamp 任期凭据（scope = 分区；对照 Rust FencingStamp）。
type fencingStamp struct {
	p       uint32
	epoch   uint64
	counter uint64
}

// fenceMeta fence 运行参数（bootstrap 完成后缓存于 coordinator；acquire/ACK Lua 逐次携带比对）。
type fenceMeta struct {
	round uint64
	nonce string
	epoch uint64
}

// bootstrapMarker 全局 bootstrap marker（JSON）。
type bootstrapMarker struct {
	State     string `json:"state"` // Initializing | Activating | Ready
	Round     uint64 `json:"round"`
	OwnerTerm uint64 `json:"owner_term"`
	Nonce     string `json:"nonce"`
}

// bootstrap 执行 fence bootstrap（幂等可重入；对照 Rust fencing::bootstrap）。
// Ready 快路径 → 否则抢 owner lease；抢到 = 单 owner 推进状态机；没抢到 = 轮询等 Ready。
// 多组：全局 Ready 但本组 tag 未 seed（新隔离组）→ 用既有 round/nonce seed 本组 tag。
func bootstrap(ctx context.Context, client redis.UniversalClient, l KeyLayout, namespace string, epoch uint64) (*fenceMeta, error) {
	bkey := bootstrapKey(namespace)
	okey := bootstrapOwnerKey(namespace)
	fkey := fenceKey(l)
	deadline := time.Now().Add(waitDeadlineMs * time.Millisecond)

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// ── Ready 快路径（无论是否 owner，先看一眼）──
		raw, err := client.Get(ctx, bkey).Result()
		if err == nil {
			var marker bootstrapMarker
			if jerr := json.Unmarshal([]byte(raw), &marker); jerr != nil {
				return nil, errCodec("bootstrap marker 解析失败: %v", jerr)
			}
			if marker.State == "Ready" {
				// 全局 Ready 且本组 tag 已 seed → 快返回；本组 tag 未 seed（多组）→ 落 owner 路径 seed。
				if verifyTagReady(ctx, client, fkey, marker.Round, marker.Nonce) == nil {
					epochNow, eerr := hgetUint(ctx, client, fkey, "epoch")
					if eerr != nil {
						return nil, eerr
					}
					if epochNow == nil {
						return nil, errProtocol("fence %s 为 Ready 但缺 epoch 字段(协议损坏)", fkey)
					}
					return &fenceMeta{round: marker.Round, nonce: marker.Nonce, epoch: *epochNow}, nil
				}
			}
		} else if err != redis.Nil {
			return nil, wrapRedis(err, "读 bootstrap marker 失败")
		}

		// ── 抢 owner lease（SET NX PX；token 防误删他人 lease）──
		token := randToken()
		got, serr := client.SetNX(ctx, okey, token, ownerLeaseTTLMs*time.Millisecond).Result()
		if serr != nil {
			return nil, wrapRedis(serr, "抢 bootstrap owner lease 失败")
		}
		if got {
			// 当上 owner：推进状态机；无论成败都释放 lease（token 匹配才 DEL）。
			meta, rerr := bootstrapAsOwner(ctx, client, bkey, fkey, epoch)
			_ = client.Eval(ctx, releaseOwnerLUA, []string{okey}, token).Err()
			return meta, rerr
		}

		// ── 没抢到：owner 正在推进，等一拍再看 ──
		if time.Now().After(deadline) {
			return nil, errProtocol("bootstrap 等待全局 Ready 超时(owner 持续未完成)")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(waitPollMs * time.Millisecond):
		}
	}
}

// bootstrapAsOwner owner 视角的状态机推进（调用方已持 owner lease；marker 写入仅此处发生）。
func bootstrapAsOwner(ctx context.Context, client redis.UniversalClient, bkey, fkey string, epoch uint64) (*fenceMeta, error) {
	// ① 全局 marker：读取或建 Initializing。
	var marker bootstrapMarker
	freshCreated := false
	raw, err := client.Get(ctx, bkey).Result()
	switch {
	case err == nil:
		if jerr := json.Unmarshal([]byte(raw), &marker); jerr != nil {
			return nil, errCodec("bootstrap marker 解析失败: %v", jerr)
		}
	case err == redis.Nil:
		marker = bootstrapMarker{State: "Initializing", Round: 1, OwnerTerm: 1}
		payload, _ := json.Marshal(marker)
		created, serr := client.SetNX(ctx, bkey, payload, 0).Result()
		if serr != nil {
			return nil, wrapRedis(serr, "建 bootstrap marker 失败")
		}
		if created {
			freshCreated = true
		} else {
			// 理论不可达（我们持 lease）；防御读回。
			rb, rerr := client.Get(ctx, bkey).Result()
			if rerr != nil {
				return nil, wrapRedis(rerr, "读回 bootstrap marker 失败")
			}
			if jerr := json.Unmarshal([]byte(rb), &marker); jerr != nil {
				return nil, errCodec("%v", jerr)
			}
		}
	default:
		return nil, wrapRedis(err, "读 bootstrap marker 失败")
	}

	// ② Ready：上任 owner 刚完成 → 快路径。多组：本组 tag 未 seed → 用既有 round/nonce seed。
	if marker.State == "Ready" {
		if verifyTagReady(ctx, client, fkey, marker.Round, marker.Nonce) != nil {
			if serr := seedTag(ctx, client, fkey, marker.Round, marker.Nonce, epoch); serr != nil {
				return nil, serr
			}
		}
		epochNow, eerr := hgetUint(ctx, client, fkey, "epoch")
		if eerr != nil {
			return nil, eerr
		}
		if epochNow == nil {
			return nil, errProtocol("fence %s 为 Ready 但缺 epoch 字段(协议损坏)", fkey)
		}
		return &fenceMeta{round: marker.Round, nonce: marker.Nonce, epoch: *epochNow}, nil
	}

	// 未知全局 state 显式拒绝（不继续推损坏态成 Ready）。
	if marker.State != "Initializing" && marker.State != "Activating" {
		return nil, errProtocol("bootstrap marker 未知/损坏 state=%s(非 Initializing/Activating/Ready)", marker.State)
	}
	if marker.State == "Activating" && marker.Nonce == "" {
		return nil, errProtocol("bootstrap marker 为 Activating 但 nonce 为空(协议损坏)")
	}

	// ②′ 接管已存在的非 Ready 半成品（上任 owner 崩溃）→ owner_term+1（round/nonce 不动）。
	if !freshCreated {
		marker.OwnerTerm++
		payload, _ := json.Marshal(marker)
		if serr := client.Set(ctx, bkey, payload, 0).Err(); serr != nil {
			return nil, wrapRedis(serr, "接管 bootstrap marker 写入失败")
		}
	}

	// ③ per-tag init（五规则 Lua，幂等续建）。
	if r, lerr := evalString(ctx, client, tagInitLUA, []string{fkey}, marker.Round, epoch); lerr != nil {
		return nil, lerr
	} else if r != "OK" {
		return nil, errProtocol("fence init 被拒: %s", r)
	}

	// ④ 全局 → Activating（生成/沿用 nonce）。
	if marker.State == "Initializing" {
		marker.State = "Activating"
		marker.Nonce = randToken()
		payload, _ := json.Marshal(marker)
		if serr := client.Set(ctx, bkey, payload, 0).Err(); serr != nil {
			return nil, wrapRedis(serr, "bootstrap → Activating 写入失败")
		}
	}

	// ⑤ per-tag activate（同 round + nonce）。
	if r, lerr := evalString(ctx, client, tagActivateLUA, []string{fkey}, marker.Round, marker.Nonce); lerr != nil {
		return nil, lerr
	} else if r != "OK" {
		return nil, errProtocol("fence activate 被拒: %s", r)
	}

	// ⑥ 重验全部 tag Ready（单 tag = 一次）→ 才置全局 Ready。
	if verr := verifyTagReady(ctx, client, fkey, marker.Round, marker.Nonce); verr != nil {
		return nil, verr
	}
	marker.State = "Ready"
	payload, _ := json.Marshal(marker)
	if serr := client.Set(ctx, bkey, payload, 0).Err(); serr != nil {
		return nil, wrapRedis(serr, "bootstrap → Ready 写入失败")
	}
	return &fenceMeta{round: marker.Round, nonce: marker.Nonce, epoch: epoch}, nil
}

// verifyTagReady 校验 per-tag fence 已 Ready 且三元组一致。
func verifyTagReady(ctx context.Context, client redis.UniversalClient, fkey string, round uint64, nonce string) error {
	state, err := hgetStr(ctx, client, fkey, "state")
	if err != nil {
		return err
	}
	rnd, err := hgetUint(ctx, client, fkey, "round")
	if err != nil {
		return err
	}
	n, err := hgetStr(ctx, client, fkey, "nonce")
	if err != nil {
		return err
	}
	if state == nil || *state != "Ready" || rnd == nil || *rnd != round || n == nil || *n != nonce {
		return errProtocol("fence tag 未就绪/不一致(state/round/nonce)")
	}
	return nil
}

// seedTag 把一个 per-tag fence seed 到给定 round/nonce/epoch（TAG_INIT + TAG_ACTIVATE，均幂等），
// 并校验 Ready。**多组 seed_tag 修复的核心**：全局 marker 已 Ready（namespace 级），新隔离组
// 用既有 round/nonce seed 自己的 tag，与 bootstrapAsOwner 主流程 ③⑤ 同 Lua，只是不动全局 marker。
func seedTag(ctx context.Context, client redis.UniversalClient, fkey string, round uint64, nonce string, epoch uint64) error {
	if r, err := evalString(ctx, client, tagInitLUA, []string{fkey}, round, epoch); err != nil {
		return err
	} else if r != "OK" {
		return errProtocol("fence init 被拒(seedTag): %s", r)
	}
	if r, err := evalString(ctx, client, tagActivateLUA, []string{fkey}, round, nonce); err != nil {
		return err
	} else if r != "OK" {
		return errProtocol("fence activate 被拒(seedTag): %s", r)
	}
	return verifyTagReady(ctx, client, fkey, round, nonce)
}

// acquireStamp 获取分区任期 stamp（锁 acquire 成功后调用；新任期使旧 stamp 失效）。
func acquireStamp(ctx context.Context, client redis.UniversalClient, l KeyLayout, meta *fenceMeta, p uint32) (*fencingStamp, error) {
	res, err := client.Eval(ctx, acquireStampLUA, []string{fenceKey(l)}, meta.round, meta.nonce, p).Result()
	if err != nil {
		return nil, wrapRedis(err, "acquire_stamp eval 失败")
	}
	arr, ok := res.([]interface{})
	if !ok || len(arr) == 0 {
		return nil, errProtocol("acquire_stamp 响应异常")
	}
	tag := asString(arr[0])
	if tag != "OK" {
		return nil, errProtocol("acquire_stamp 被拒: %s", tag)
	}
	if len(arr) < 3 {
		return nil, errProtocol("acquire_stamp 响应缺 epoch/counter")
	}
	epoch, eerr := parseUint(asString(arr[1]))
	if eerr != nil {
		return nil, errProtocol("fence epoch 字段损坏: %v", arr[1])
	}
	counter, cerr := parseUint(asString(arr[2]))
	if cerr != nil {
		return nil, errProtocol("fence counter 字段损坏: %v", arr[2])
	}
	// counter 数值边界：必须 1..=i64::MAX（不猜值、不 wrapping）。
	if counter == 0 || counter > uint64(1<<63-1) {
		return nil, errProtocol("fence counter 越界(必须 1..=i64::MAX): %d", counter)
	}
	return &fencingStamp{p: p, epoch: epoch, counter: counter}, nil
}

// fencedAckResult fenced ACK 结果。
type fencedAckResult struct {
	acked    int64  // 已原子 ACK 条数（rejected==false 时有效）
	rejected bool   // true = 任期已被取代/不再持锁/fence 失配（一律不 ACK）
	reason   string // rejected 时的拒绝标签
}

// fencedAck V2 原子 fenced ACK（worker 专用）：单 Lua 校验 holder+fence+任期后 XACK。
func fencedAck(ctx context.Context, client redis.UniversalClient, l KeyLayout, meta *fenceMeta, stamp *fencingStamp, lockFull, holder string, ids []string) (fencedAckResult, error) {
	args := []interface{}{holder, l.Group(), meta.round, meta.nonce, stamp.p, stamp.counter}
	for _, id := range ids {
		args = append(args, id)
	}
	keys := []string{lockFull, l.Stream(stamp.p), fenceKey(l)}
	res, err := client.Eval(ctx, fencedAckLUA, keys, args...).Result()
	if err != nil {
		return fencedAckResult{}, wrapRedis(err, "fenced_ack eval 失败")
	}
	switch v := res.(type) {
	case int64:
		return fencedAckResult{acked: v}, nil
	case string:
		return fencedAckResult{rejected: true, reason: v}, nil
	default:
		return fencedAckResult{rejected: true, reason: asString(res)}, nil
	}
}
