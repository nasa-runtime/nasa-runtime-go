// ============================================================================
// cacheable.go —— 两级缓存门面(运行端)
//
// 对照 Rust cacheable/src/{lib.rs,cache.rs(CacheLayer 部分)}。三件事:
//
//	① Init(layer)              —— main 启动时把 L2(*CacheLayer)注入包级单例(对照 Rust init)。
//	② Cached[T](...)           —— 读:L1(local_cache,软刷新)→ L2(CacheLayer Redis 三防)→ loader(DB)。
//	③ Invalidate(scene, key)   —— 写后失效:删 L1 + 删 L2 + redis pub/sub 跨节点广播(对照 Rust invalidate)。
//
// ── 宏 → 泛型高阶函数(地道 Go,核心!)──
// Rust 的 #[cached]/#[cache_invalidate] 是【过程宏】,编译期把"拼 key + 调运行期 helper"
// 注入被注解函数。Go 没有宏,改成【泛型高阶函数】:
//
//	· #[cached]          → Cached[T](ctx, scene, key, refreshMs, expireMs, loader)
//	· #[cache_invalidate] → Invalidate(ctx, scene, key)
//
// 宏的"key 模板自动捕获同名参数"能力丢失 → 调用方手写 key
// (如 fmt.Sprintf("kline:%s:%d", symbol, period))。这是地道 Go 的显式风格。
// 运行端能力 100% 保留(L1/L2/三防/软刷新/广播一个不少)。
//
// ── 缓存值用 []byte(JSON)──
// Go 接口天生类型擦除,缓存里统一存 JSON 字节最自然:Cached 内部 json.Marshal/Unmarshal 到 T。
// (对照 Rust 用 Serialize/DeserializeOwned + serde_json,语义一致。)
// ============================================================================
package cacheable

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// ── L2(远程 Redis 缓存层)的包级单例(对照 Rust static L2: OnceLock)──
// 为什么用包级 var + sync.Once:Cached/Invalidate 在各处被调,需要一个全局可取的 L2 句柄;
// 由 main 在启动时 Init 注入一次。
var (
	l2Layer *CacheLayer
	l2Once  sync.Once
)

// Init 注入 L2 缓存层。★ main 构造好 *CacheLayer 后调用一次(对照 Rust init)。
// sync.Once 保证"只注入一次"语义,重复调用忽略。
func Init(layer *CacheLayer) {
	l2Once.Do(func() {
		l2Layer = layer
	})
}

// l2 取 L2 句柄。未注入则 panic 提示 —— 属编程错误(忘了在 main 调 Init)。
func l2() *CacheLayer {
	if l2Layer == nil {
		panic("cacheable 未初始化:请在 main 启动时调用 cacheable.Init(layer)")
	}
	return l2Layer
}

// ════════════════════════════════════════════════════════════════════════════
// Cached —— 两级缓存读路径(= Rust get_or_load_2level + #[cached])
// ════════════════════════════════════════════════════════════════════════════

// Cached 两级缓存读取(泛型高阶函数,替代 Rust #[cached] 宏)。
//
// 数据流:L1(软刷新,µs 级,返旧值 + 后台刷)→ miss/刷新走 L2(Redis 三防)→ 再 miss 跑 loader(查 DB)+ 双回填。
//
// 参数:
//
//	ctx        上下文(L2 Redis 命令、loader 都用它;L1 后台异步刷新会换 Background)
//	scene      L1 池名(local_cache 按 scene 分池)
//	key        完整缓存 key(调用方手写,如 fmt.Sprintf("kline:%s:%d", symbol, period))
//	refreshMs  L1 软刷新阈值(到点返旧值、后台/同步重载)
//	expireMs   L1 硬过期(到点淘汰,下次必重载)
//	loader     回源闭包(查 DB),返回 (T, error)
//
// 泛型 T:缓存值类型,需可 json.Marshal/Unmarshal(对照 Rust Serialize + DeserializeOwned)。
//
// 注:本读路径里 loader 恒"有值"(查 DB 成功就有 T),L1 不走空哨兵分支
// (对照 Rust 注释"本场景永远有值,不用 L1 的空哨兵 None")。防穿透在 L2(CacheLayer)里做。
func Cached[T any](ctx context.Context, scene, key string, refreshMs, expireMs int64, loader func(context.Context) (T, error)) (T, error) {
	var zero T
	pool := getScenePool(scene, refreshMs, expireMs)

	// L1 快路径: 如果命中 L1 且处于新鲜期,直接类型断言并返回,避免构造闭包引起堆分配
	if s, ok := pool.cache.Get(key); ok && s.present {
		elapsed := time.Since(s.loadedAt)
		refresh := time.Duration(pool.refreshMs) * time.Millisecond
		expire := time.Duration(pool.expireMs) * time.Millisecond

		if pool.expireMs <= 0 || elapsed < expire {
			if elapsed < refresh {
				return s.value.(T), nil
			}
		}
	}

	// 慢路径: 缺失/已过期/软刷新窗。此时才构造闭包并调用 getRefresh
	val, _, err := pool.getRefresh(ctx, key, false, func(ctx context.Context) (l1LoadResult, error) {
		// L2 返回 JSON 字节(穿透时是空哨兵 JSON,如 "null"/"[]");业务 loader 经它包一层。
		b, err := l2().GetOrLoad(ctx, key, func(ctx context.Context) ([]byte, error) {
			v, err := loader(ctx)
			if err != nil {
				return nil, err
			}
			return json.Marshal(v)
		})
		if err != nil {
			return l1LoadResult{}, err
		}
		// 反序列化 L2 拿到的 JSON 字节为 T。
		var out T
		if err := json.Unmarshal(b, &out); err != nil {
			return l1LoadResult{}, fmt.Errorf("cacheable: 反序列化缓存值失败 scene=%s key=%s: %w", scene, key, err)
		}
		// L1 恒视为"有值"(present=true)
		return l1LoadResult{value: out, present: true}, nil
	})
	if err != nil {
		return zero, err
	}

	return val.(T), nil
}

// Invalidate 失效 key 对应的 L1 + L2 并跨节点广播(泛型高阶函数,替代 Rust #[cache_invalidate])。
//
// 三步(对照 Rust invalidate):
//
//	① 删本节点 L1(从该 scene 池删 key)。
//	② 删 L2(Redis DEL,共享 Redis,所有节点的 L2 都没了)。
//	③ 广播失效(Redis PUBLISH),让【其它节点】删它们各自的 L1(本节点已在 ① 删)。
//
// Go 接口天生类型擦除,L1 缓存值统一 []byte,故无需 Rust 那样传 value 类型参数。
func Invalidate(ctx context.Context, scene, key string) error {
	// ① 失效本节点 L1
	l1Remove(scene, key)
	// ② 失效 L2(Redis DEL);失败上抛由调用方决定
	if err := l2().Delete(ctx, key); err != nil {
		return err
	}
	// ③ 广播失效(fire-and-forget:未启用广播则退化为仅本地失效)
	publishInvalidate(scene, key)
	return nil
}

// ════════════════════════════════════════════════════════════════════════════
// CacheLayer —— 通用 cache-aside + 缓存三防(扁平 key + TTL 为主)
// 对照 Rust cache.rs 的 CacheLayer。
//
// 三防(逐一对照 Rust):
//   ① 穿透 —— 回源返"空"也写缓存(短 nullTTL),后续相同 key 直接命中空哨兵,不再打 DB。
//             空判断:JSON 为 []/null/{}/"" 视为空。
//   ② 击穿 —— key 级单飞(singleflight)+ double-check(拿到飞行权后再查一次缓存)。
//             热点 key 失效瞬间,同 key 并发只有一个真正回源,其余复用结果。
//             (替代 Rust 的"进程内 DashMap<key,Arc<Mutex>> + FlightGuard";singleflight 更地道,
//              且自带飞行中去重 + 自动回收,无需手动维护锁表 / RAII 守卫。)
//   ③ 雪崩 —— 非空结果 TTL 加 0..=1000ms 随机抖动,避免大量 key 同刻失效。
//
// 用 PSetEX(毫秒 TTL):秒级 TTL 配毫秒抖动会被截断,抖动等于失效。
// ════════════════════════════════════════════════════════════════════════════

// CacheLayer 通用 cache-aside + 三防层。被多个 service 共享(传指针)。
type CacheLayer struct {
	redis        redis.Cmdable      // Redis 客户端(单机/集群/Ring 均可,go-redis 统一 Cmdable 接口)
	cacheTTLSecs int64              // 缓存基础 TTL(秒)
	nullTTLSecs  int64              // 空结果 TTL(秒),用于防穿透
	sf           singleflight.Group // key 级单飞:同 key 仅一个请求穿透到回源(防击穿)
}

// NewCacheLayer 构造 L2 缓存层。由 main 装配,传入 Redis 客户端与 TTL 配置。
func NewCacheLayer(rds redis.Cmdable, cacheTTLSecs, nullTTLSecs int64) *CacheLayer {
	return &CacheLayer{
		redis:        rds,
		cacheTTLSecs: cacheTTLSecs,
		nullTTLSecs:  nullTTLSecs,
	}
}

// Delete 删除一个 key(给缓存失效用,对照 Rust CacheLayer::delete)。删 L2(Redis)这一份。
func (c *CacheLayer) Delete(ctx context.Context, key string) error {
	return c.redis.Del(ctx, key).Err()
}

// GetOrLoad 通用 cache-aside:先查缓存,未命中则在单飞临界区内回源并回填(对照 Rust get_or_load)。
//
// loader 返回已序列化好的 JSON 字节([]byte)。返回值同样是 JSON 字节(命中/回源统一)。
// 上层(Cached)负责 Unmarshal 到具体类型。
func (c *CacheLayer) GetOrLoad(ctx context.Context, key string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	// ---- 1. 先查缓存 ----
	val, err := c.redis.Get(ctx, key).Result()
	if err == nil {
		// 命中(含空哨兵 "[]"/"null" → 上层 Unmarshal 还原空值 → 防穿透)
		return []byte(val), nil
	}
	if err != redis.Nil {
		// Redis 不可用:降级回源,不让请求挂掉(不打日志依赖,保持纯净;调用方可加 hook)。
		// 继续往下走 single-flight + 回源。
	}

	// ---- 2. 未命中:进入 key 级单飞(防击穿)----
	// singleflight 替代 Rust 的"DashMap<key,Arc<Mutex>> + lock().await + FlightGuard":
	//   同 key 并发只有第一个真正执行下面的回源闭包,其余 goroutine 阻塞等同一结果。
	//   飞行结束 singleflight 自动清理飞行记录,无需手动回收锁表(无 Go 的 Drop)。
	v, ferr, _ := c.sf.Do(key, func() (any, error) {
		// ---- 3. double-check:拿到飞行权后再查一次,避免每个等待者各自回源 ----
		// (经典 DCL:第一个请求回源+回填期间,后到的同 key 请求堵在 sf.Do;
		//  但 singleflight 已把它们合并成"等同一结果",故 double-check 主要兜住
		//  "上一轮飞行刚结束、缓存刚写好、本轮飞行才启动"的窗口。)
		if val, err := c.redis.Get(ctx, key).Result(); err == nil {
			return []byte(val), nil
		}

		// ---- 4. 回源(调用方 loader,查 DB)----
		data, err := loader(ctx)
		if err != nil {
			return nil, err
		}

		// ---- 5. 回填(空结果短 TTL 防穿透;非空 TTL 加抖动防雪崩)----
		payload := data
		if payload == nil {
			// loader 返回 nil 字节当作空串处理(防 Set nil)
			payload = []byte("")
		}
		var ttlMs int64
		if isEmptyPayload(payload) {
			// 穿透防护:空结果也写缓存,短 nullTTL。
			ttlMs = c.nullTTLSecs * 1000
		} else {
			// 雪崩防护:非空 TTL 加 0..=1000ms 抖动。
			jitter := rand.Int63n(1001) // [0,1000]
			ttlMs = c.cacheTTLSecs*1000 + jitter
		}
		// 用 PSetEX(毫秒 TTL)。写缓存失败不影响业务返回(数据已从 loader 拿到),吞掉错误。
		_ = c.redis.Set(ctx, key, payload, time.Duration(ttlMs)*time.Millisecond).Err()
		return payload, nil
	})
	if ferr != nil {
		return nil, ferr
	}
	return v.([]byte), nil
}

// isEmptyPayload 通用"空"判断:空数组 / null / 空对象 / 空串都算空(对照 Rust is_empty_payload)。
// 用于防穿透(空结果用短 nullTTL)。
func isEmptyPayload(b []byte) bool {
	switch string(b) {
	case "[]", "null", "{}", "":
		return true
	default:
		return false
	}
}
