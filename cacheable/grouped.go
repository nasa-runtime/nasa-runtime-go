package cacheable

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// unlockLua 仅删除当前 token 的锁，避免较慢的回源请求删除后来获得的锁。
var unlockLua = redis.NewScript(
	"if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
)

// SEP 是 Field 使用的分隔符，调用方应保证每个组成部分不含该字符。
const SEP = ":"

// GroupedCache 将一个缓存组保存在一个 Redis Hash 中，以显式失效维护新鲜度。
// 正 TTL 的回填原子安装字段过期；零 TTL 表示允许永久字段。
// 进程内合并与 Redis 短锁只削减重复回源，不能保证业务唯一执行。
// 必须通过构造函数取得并共享指针，不得复制使用后的值；Redis 客户端由宿主管理。
type GroupedCache struct {
	redis         redis.Cmdable
	backstopTTLMs int64
	lockTTLMs     int64
	waitMs        int64
	pollMs        int64
	sf            singleflight.Group
	clearMu       sync.RWMutex
	clearMap      map[string]map[string]struct{}
	writeSuccess  atomic.Uint64
	writeFailure  atomic.Uint64
}

// NewGroupedCache 业务作用：按固定锁和轮询策略构造分组缓存，配置错误立即中止装配。
// 参数说明：
// - rds：宿主拥有的 Redis 命令客户端，不能为 nil。
// - backstopTTLSecs：字段兜底秒数，范围为 0 到 365 天；零值显式关闭过期。
// 返回：有效配置对应的缓存；非法配置触发 panic。需要返回错误和启动探测时使用 PrepareGroupedCache。
func NewGroupedCache(rds redis.Cmdable, backstopTTLSecs int64) *GroupedCache {
	g, err := TryNewGroupedCache(rds, backstopTTLSecs)
	if err != nil {
		panic(err)
	}
	return g
}

// Field 业务作用：按约定分隔符组合组内条目标识，不改变既有 Redis 字段布局。
// 参数说明：
// - parts：由调用方保证不含 SEP 的业务标识片段，本入口不执行转义或校验。
// 返回：以 SEP 连接的字段名；没有片段时返回空串。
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

// RegisterClearRef 业务作用：登记清理一个缓存组时需要一并失效的直接关联组。
// 参数说明：
// - sourceGroup：触发关联失效的源组。
// - alsoClear：需要一并清理的目标组，只展开一层关联。
// 返回：登记完成后后续 InvalidateGroup 使用新关系，不立即删除缓存。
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

// GetOrLoad 业务作用：优先读取组内缓存，缺失或 Redis 读取失败时合并回源并尝试回填。
// 参数说明：
// - ctx：本次读取及成为合并发起者后执行回源的 context。
// - group：Redis Hash 的完整键。
// - field：组内缓存字段。
// - loader：返回已序列化字节的同步回源函数；跨语言共享值时由业务遵守共同编码。
// 返回：缓存或回源数据；loader 错误直接返回，回填写入失败只累加 Stats，不覆盖业务成功结果。
func (g *GroupedCache) GetOrLoad(ctx context.Context, group, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	return g.getOrLoad(ctx, group, field, nil, loader)
}

// getOrLoad 业务作用：在同一组内单飞和 Redis 短租约下复用数据，保证需要检查的读路径在回源竞争前使用同一合同。
// 参数说明：
// - ctx：本次读取及取得回源责任后的共同期限。
// - group：原 Redis Hash 键。
// - field：Hash 内的确切字段。
// - accept：可选的已存正文校验。不接受的原值按未命中处理。
// - loader：返回同一业务编码的同步回源函数。
// 返回：已接受的缓存或回源结果。回源错误传播，缓存错误继续按既有降级策略处理。
func (g *GroupedCache) getOrLoad(ctx context.Context, group, field string, accept func([]byte) bool,
	loader func(context.Context) ([]byte, error)) ([]byte, error) {
	// ---- 1. 先查缓存(HGET group field)。命中(含空哨兵→防穿透)直接返回 ----
	if b, ok := g.tryRead(ctx, group, field, accept); ok {
		return b, nil
	}

	// ---- 2. 进程内单飞(本节点并发压成 1)----
	// 长度固定 group 的字节边界，名称中包含分隔符也不能借用其它字段的回源结果。
	sfKey := groupedIdentity(group, field)
	v, err, _ := g.sf.Do(sfKey, func() (any, error) {
		// ---- 3. double-check:进飞行后再查一次缓存 ----
		if b, ok := g.tryRead(ctx, group, field, accept); ok {
			return b, nil
		}

		// ---- 4. 跨节点单飞:抢 Redis 分布式锁(SET key token NX PX ttl)----
		lockKey := "sf:lock:" + sfKey
		token := randToken()
		acquired, lerr := g.redis.SetNX(ctx, lockKey, token, time.Duration(g.lockTTLMs)*time.Millisecond).Result()
		if lerr != nil {
			// Redis 出错:当作"没抢到",走下面等待/降级(不让缓存层挂掉)。
			acquired = false
		}

		if acquired {
			// 短锁只削减同时回源；锁到期或其它节点等待超时后仍可能重复加载。
			res, rerr := g.loadAndFill(ctx, group, field, loader)
			// 释放锁(compare-and-del Lua):只有锁值还是自己的 token 才删,防超时后误删别人锁。
			_ = unlockLua.Run(ctx, g.redis, []string{lockKey}, token).Err()
			return res, rerr
		}

		// ---- 5. 没抢到锁:别节点正在回源,轮询等缓存出现(有界,防无限等)----
		deadline := time.Now().Add(time.Duration(g.waitMs) * time.Millisecond)
		for time.Now().Before(deadline) {
			time.Sleep(time.Duration(g.pollMs) * time.Millisecond)
			if b, ok := g.tryRead(ctx, group, field, accept); ok {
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

// groupedIdentity 业务作用：为本地合并与跨节点短锁提供无歧义的组和字段身份。
// 参数说明：
// - group：Redis Hash 完整键，长度按原始字节计量，不归一化 Unicode。
// - field：Hash 字段原文，不做分隔符转义或大小写转换。
// 返回：十进制组名字节数、冒号、组名和字段的连续编码；不同输入对不会碰撞。
func groupedIdentity(group, field string) string {
	return strconv.Itoa(len(group)) + ":" + group + field
}

// InvalidateField 业务作用：显式删除一个组内字段，不阻止在途 loader 后续回填。
// 参数说明：
// - ctx：删除操作的取消和期限。
// - group：目标 Hash 完整键。
// - field：需要失效的字段。
// 返回：Redis 确认删除或字段原本不存在时成功，命令失败向调用方传播。
func (g *GroupedCache) InvalidateField(ctx context.Context, group, field string) error {
	return g.redis.HDel(ctx, group, field).Err()
}

// InvalidateGroup 业务作用：同时清理源组与直接登记的关联组。
// 参数说明：
// - ctx：删除操作的取消和期限。
// - group：需要失效的源组。
// 返回：DEL 得到确认后成功，Redis 错误传播；集群部署要求各目标键满足同槽约束。
func (g *GroupedCache) InvalidateGroup(ctx context.Context, group string) error {
	targets := g.cascadeTargets(group)
	return g.redis.Del(ctx, targets...).Err()
}

// ── 内部辅助 ─────────────────────────────────────────────────────────────────

// tryRead 业务作用：读取原始缓存字节，将缺失和读取失败交给回源策略处理。
// 参数说明：
// - ctx：读取操作的取消和期限。
// - group：目标 Hash 完整键。
// - field：目标字段。
// - accept：可选的当前业务解码验证，确认为本类型才交付。
// 返回：读取成功且验证通过时返回字节和 true。后端失败或不接受的缓存都允许原业务回源。
func (g *GroupedCache) tryRead(ctx context.Context, group, field string, accept func([]byte) bool) ([]byte, bool) {
	val, err := g.redis.HGet(ctx, group, field).Result()
	if err == redis.Nil {
		return nil, false // field 不存在 → 未命中
	}
	if err != nil {
		return nil, false // Redis 报错 → 降级回源
	}
	data := []byte(val)
	if accept != nil && !accept(data) {
		// 旧数据无法由确切类型消费时沿原回源与锁合同更新，避免提前删除其它节点刚发布的值。
		return nil, false
	}
	return data, true
}

// loadAndFill 业务作用：保留回源结果，并按配置安装缓存及其过期边界。
// 参数说明：
// - ctx：回源和缓存写入共用的取消及期限。
// - group：回填 Hash 完整键。
// - field：回填字段。
// - loader：同步取得业务字节的函数。
// 返回：loader 失败时不回填；成功时返回字节，nil 转为空字节，缓存确认结果单独累计。
func (g *GroupedCache) loadAndFill(ctx context.Context, group, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	data, err := loader(ctx)
	if err != nil {
		return nil, err // 回源失败:不写缓存,上抛
	}
	payload := data
	if payload == nil {
		payload = []byte("")
	}
	// 缓存失败不能抹去已经取得的业务结果；未确认写入也不能计为写入成功。
	if err := g.writeField(ctx, group, field, payload); err != nil {
		g.writeFailure.Add(1)
	} else {
		g.writeSuccess.Add(1)
	}
	return payload, nil
}

// cascadeTargets 业务作用：构造一次组失效操作的去重目标集合。
// 参数说明：
// - group：源组，始终包含在结果中。
// 返回：源组和直接关联组的快照，不递归展开关系，顺序不作保证。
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

// randToken 业务作用：为一次短锁竞争生成释放时需要比对的标识。
// 参数说明: 无。
// 返回：随机字节的十六进制表示；随机源不可用时采用时间值，不能用于安全凭据或业务幂等身份。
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
