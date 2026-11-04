// ============================================================================
// grouped.go —— GroupedCache 分组缓存(对照 Rust cache.rs 的 GroupedCache,
// 后者又对标 Java MybatisCache)。
//
// 一个 group = 一个 Redis Hash,一条缓存 = hash 的一个 field。
// 以【显式失效】为主(写库后主动 invalidate 保新鲜)、【长兜底 TTL】兜底(防漏清/防 OOM)。
//
// ── 两级单飞(防分布式击穿)──
//
//	① 进程内单飞(golang.org/x/sync/singleflight):本节点同 key 并发压成 1。
//	   (替代 Rust 的进程内 tokio::Mutex + DashMap 锁表。)
//	② Redis SET NX PX 分布式锁:跨节点压成 1,只有抢到锁的节点回源。
//	   没抢到的节点轮询等缓存出现(wait_ms/poll_ms);超时降级自行回源(防持锁节点崩溃饿死)。
//	   释放锁用 compare-and-del Lua(防误删:锁可能已超时被别人重抢)。
//
// ── per-field 兜底 TTL ──
//
//	用 Redis 7.4+ 的 HPEXPIRE ... NX 给单个 field 设过期(set-once:从 field 首次创建起算、
//	不被后续写续命)。空哨兵/正常值各自到点自动淘汰,穿透产生的负缓存 field 也按 field 单独淘汰。
//	(Redis <7.4 不支持 HPEXPIRE,该命令静默失败,退化为"无 field 级兜底",不影响读写正确性。)
//
// ── 级联失效(@CacheClearRef)──
//
//	RegisterClearRef(source, also...) 注册关联组;InvalidateGroup(source) 会连带 DEL 关联组。
//
// ============================================================================
package cacheable

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	mrand "math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// unlockLua 释放分布式锁的 compare-and-del 脚本(Lua,Redis 服务端原子执行)。
// 只有锁值仍等于自己写入的 token 才删,否则不动 —— 防"本节点回源慢、锁已超时被别人重抢"时误删他人锁。
// 对照 Rust UNLOCK_LUA。
var unlockLua = redis.NewScript(
	"if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
)

// SEP 键约定的统一分隔符(对照 Rust SEP)。业务串内禁止出现它,否则拼接后可能碰撞。
const SEP = ":"

// GroupedCache 分组缓存层。被多个 service 共享(传指针)。对照 Rust GroupedCache。
type GroupedCache struct {
	redis         redis.Cmdable                  // Redis 客户端(go-redis Cmdable)
	backstopTTLMs int64                          // per-field 兜底 TTL(毫秒,0=不设)。纯安全网,新鲜度靠显式失效。
	lockTTLMs     int64                          // 分布式锁持有 TTL(毫秒):抢锁节点最多持这么久,崩了也到点自动释放。
	waitMs        int64                          // 没抢到锁时轮询等"缓存被别节点填好"的最长时间(毫秒)。
	pollMs        int64                          // 轮询间隔(毫秒)。
	sf            singleflight.Group             // 进程内单飞:同 (group,field) 并发压成 1。
	clearMu       sync.RWMutex                   // 保护 clearMap 的读写锁(注册罕见、读多)。
	clearMap      map[string]map[string]struct{} // 关联失效表:source_group → {连带失效的组}。
}

// NewGroupedCache 构造分组缓存。backstopTTLSecs=兜底 TTL(秒,建议小时/天级;0=关闭兜底)。
// 其余参数(锁 TTL/等待/轮询)用与 Rust 一致的保守默认值。
func NewGroupedCache(rds redis.Cmdable, backstopTTLSecs int64) *GroupedCache {
	return &GroupedCache{
		redis:         rds,
		backstopTTLMs: backstopTTLSecs * 1000,
		lockTTLMs:     3000, // 锁默认最多持 3s
		waitMs:        1000, // 最多等 1s 别人把缓存填好
		pollMs:        20,   // 每 20ms 探一次缓存
		clearMap:      make(map[string]map[string]struct{}),
	}
}

// Field 拼 hash field(子业务隔离串):多段用 SEP 连接(对照 Rust field())。
// 用它而非各处手拼,统一分隔符、避免不一致。
func Field(parts ...string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += SEP
		}
		out += p
	}
	return out
}

// RegisterClearRef 注册关联失效(对照 Rust register_clear_ref / Java @CacheClearRef)。
// 失效 sourceGroup 时,连带失效 alsoClear 里的组。
func (g *GroupedCache) RegisterClearRef(sourceGroup string, alsoClear ...string) {
	g.clearMu.Lock()
	defer g.clearMu.Unlock()
	set, ok := g.clearMap[sourceGroup]
	if !ok {
		set = make(map[string]struct{})
		g.clearMap[sourceGroup] = set
	}
	for _, c := range alsoClear {
		set[c] = struct{}{}
	}
}

// GetOrLoad cache-aside 取值:先查 Hash,未命中则两级单飞回源并回填(对照 Rust GroupedCache::get_or_load)。
//
// loader 返回已序列化的 JSON 字节;返回值同样是 JSON 字节(上层负责 Unmarshal)。
func (g *GroupedCache) GetOrLoad(ctx context.Context, group, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	// ---- 1. 先查缓存(HGET group field)。命中(含空哨兵→防穿透)直接返回 ----
	if b, ok := g.tryRead(ctx, group, field); ok {
		return b, nil
	}

	// ---- 2. 进程内单飞(本节点并发压成 1)----
	// singleflight 替代 Rust 的 DashMap<key,Arc<Mutex>> + FlightGuard。
	sfKey := group + "::" + field
	v, err, _ := g.sf.Do(sfKey, func() (any, error) {
		// ---- 3. double-check:进飞行后再查一次缓存 ----
		if b, ok := g.tryRead(ctx, group, field); ok {
			return b, nil
		}

		// ---- 4. 跨节点单飞:抢 Redis 分布式锁(SET key token NX PX ttl)----
		lockKey := "sf:lock:" + group + "::" + field
		token := randToken()
		acquired, lerr := g.redis.SetNX(ctx, lockKey, token, time.Duration(g.lockTTLMs)*time.Millisecond).Result()
		if lerr != nil {
			// Redis 出错:当作"没抢到",走下面等待/降级(不让缓存层挂掉)。
			acquired = false
		}

		if acquired {
			// 抢到了:本节点(此刻全局唯一)负责回源 + 回填。
			res, rerr := g.loadAndFill(ctx, group, field, loader)
			// 释放锁(compare-and-del Lua):只有锁值还是自己的 token 才删,防超时后误删别人锁。
			_ = unlockLua.Run(ctx, g.redis, []string{lockKey}, token).Err()
			return res, rerr
		}

		// ---- 5. 没抢到锁:别节点正在回源,轮询等缓存出现(有界,防无限等)----
		deadline := time.Now().Add(time.Duration(g.waitMs) * time.Millisecond)
		for time.Now().Before(deadline) {
			time.Sleep(time.Duration(g.pollMs) * time.Millisecond)
			if b, ok := g.tryRead(ctx, group, field); ok {
				return b, nil // 别节点填好了:本请求没打 DB(跨节点去重的收益)
			}
		}

		// ---- 6. 等待超时降级:自行回源(防持锁节点崩溃时本请求饿死)----
		return g.loadAndFill(ctx, group, field, loader)
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

// InvalidateField 失效单个条目(对照 Rust invalidate_field / Java removeObject):HDEL group field。
func (g *GroupedCache) InvalidateField(ctx context.Context, group, field string) error {
	return g.redis.HDel(ctx, group, field).Err()
}

// InvalidateGroup 失效整个组 + 关联组(对照 Rust invalidate_group / Java clear() + @CacheClearRef 级联)。
func (g *GroupedCache) InvalidateGroup(ctx context.Context, group string) error {
	targets := g.cascadeTargets(group)
	return g.redis.Del(ctx, targets...).Err()
}

// ── 内部辅助 ─────────────────────────────────────────────────────────────────

// tryRead 读 Hash field 并返回字节;脏值/Redis 报错都降级为"未命中"(ok=false 继续回源)。
// 对照 Rust try_read。命中空哨兵(field 存了 "[]"/"null" 等)也算命中(防穿透)。
func (g *GroupedCache) tryRead(ctx context.Context, group, field string) ([]byte, bool) {
	val, err := g.redis.HGet(ctx, group, field).Result()
	if err == redis.Nil {
		return nil, false // field 不存在 → 未命中
	}
	if err != nil {
		return nil, false // Redis 报错 → 降级回源
	}
	return []byte(val), true // 命中(含空哨兵)
}

// loadAndFill 回源 + 回填(HSET),并按需给该 field 设 per-field 兜底 TTL(HPEXPIRE NX,带抖动防雪崩)。
// 对照 Rust load_and_fill。
func (g *GroupedCache) loadAndFill(ctx context.Context, group, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	data, err := loader(ctx)
	if err != nil {
		return nil, err // 回源失败:不写缓存,上抛
	}
	payload := data
	if payload == nil {
		payload = []byte("")
	}
	// 空结果也写入(防穿透:下次 HGET 命中空哨兵直接还原,不再打 DB)。
	// HSET group field payload。写失败不影响业务返回(数据已从 loader 拿到),吞掉错误。
	if err := g.redis.HSet(ctx, group, field, payload).Err(); err == nil && g.backstopTTLMs > 0 {
		// per-field 兜底 TTL(Redis 7.4+ HPEXPIRE ... NX FIELDS 1 field),set-once,加抖动防雪崩。
		// Redis <7.4 不支持 → 命令报错被吞,退化为无 field 级兜底,不影响正确性。
		jitter := mrand.Int64N(1001) // [0,1000]
		ms := g.backstopTTLMs + jitter
		// redis.Cmdable 接口无 Do,故用 Eval 执行 HPEXPIRE(毫秒级 set-once 兜底,Redis 7.4+)。
		// HPEXPIRE key ms NX FIELDS 1 field;Redis <7.4 或 miniredis 不支持时报错被吞,退化为无 field 级兜底。
		_ = g.redis.Eval(ctx,
			"return redis.call('HPEXPIRE', KEYS[1], ARGV[1], 'NX', 'FIELDS', 1, ARGV[2])",
			[]string{group}, ms, field).Err()
	}
	return payload, nil
}

// cascadeTargets 计算失效 group 时要 DEL 的目标集合:自身 + clearMap 里登记的关联组(去重)。
// 对照 Rust cascade_targets。
func (g *GroupedCache) cascadeTargets(group string) []string {
	g.clearMu.RLock()
	defer g.clearMu.RUnlock()
	set := map[string]struct{}{group: {}} // 自身一定在内
	if deps, ok := g.clearMap[group]; ok {
		for d := range deps {
			set[d] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return out
}

// randToken 生成分布式锁的唯一 token(16 位十六进制)。对照 Rust format!("{:016x}", rand::random::<u64>())。
// 用 crypto/rand 取 8 字节随机,失败极罕见时退回时间戳(仍唯一性足够)。
func randToken() string {
	var b [8]byte
	if _, err := cryptorand.Read(b[:]); err != nil {
		// 退路:极罕见,用纳秒时间戳填充
		t := time.Now().UnixNano()
		for i := 0; i < 8; i++ {
			b[i] = byte(t >> (i * 8))
		}
	}
	return hex.EncodeToString(b[:])
}
