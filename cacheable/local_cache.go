// ============================================================================
// local_cache.go —— L1 本地缓存(对照 Rust cacheable/src/local_cache.rs,
// 后者又对照 Java com.nasa.common.cache.LocalCache)。
//
// 底层用 ristretto(TinyLFU,Rust 用 moka,均源自 Caffeine):TinyLFU 淘汰 + 容量上限。
// 但 ristretto【没有】Rust moka 的两个关键能力,这里自己补上:
//
//	① 软刷新双阈值(refresh_ms 软刷新 vs expire_ms 硬过期)—— ristretto 只有单一 TTL,
//	   故我们【不靠 ristretto 的 TTL 做软刷新】,而是把"写入时刻 loadedAt"存进 Slot,
//	   读取时自己算 elapsed 判断在哪个窗口(新鲜/刷新窗/已过期)。ristretto 的 TTL
//	   设成 expire_ms 作硬上限兜底淘汰。
//	② 单飞加载(同 key 并发只跑一次 loader,防击穿)—— 用 golang.org/x/sync/singleflight
//	   替代 Rust moka 的 try_get_with(也即原来"进程内 key 级锁"的地道 Go 写法)。
//
// 按 scene(场景名)分池;每个 scene 一个 *scenePool。值缺失用空哨兵(Slot.Value==nil
// 但 Slot.present==true)表达 —— loader 返回"无此数据"也会被缓存(防穿透),读返回 nil。
//
// ── 关键设计:类型擦除 ──
//
//	Rust 用 Any + 泛型分池;Go 接口天生类型擦除,这里缓存值原先统一存 []byte(JSON):
//	写入前 json.Marshal,读取后由上层 json.Unmarshal 到具体 T。故 scenePool 无需泛型,
//	但为了实现 L1 命中 0 拷贝/0 反序列化,我们把缓存值 slot.value 改为 any (强类型 V 或空哨兵 nil)。
//	这样,新鲜期内命中直接返回 any 并作类型断言,真正做到 0 allocation / 0 overhead。
//
// ============================================================================
package cacheable

import (
	"context"
	"sync"
	"time"

	"github.com/dgraph-io/ristretto/v2"
	"golang.org/x/sync/singleflight"
)

// l1DefaultCapacity L1 单池最大条目数上限(TinyLFU 到顶后按命中率淘汰冷数据)。
// 对照 Rust DEFAULT_CAPACITY=100_000。ristretto 用 MaxCost+成本计;每条成本记 1。
const l1DefaultCapacity = 100_000

// slot 一个缓存槽:值(any)+ 是否存在(空哨兵)+ 写入时刻。
//
// 对照 Rust Slot<V>{ value: Option<Arc<V>>, loaded_at: Instant }:
//   - value==nil 且 present==true  → "空哨兵"(loader 明确返回"无此数据",防穿透),读返回 nil。
//   - value!=nil 且 present==true  → 真实值(具体反序列化后的结构体/对象)。
//   - loadedAt 用来算 elapsed,判断落在 [0,refresh)新鲜 / [refresh,expire)刷新窗 / 其余已淘汰。
type slot struct {
	value    any       // 缓存的值(any);nil 表示空哨兵
	present  bool      // 是否为有效槽(防止把"零值 slot{}"误当命中)
	loadedAt time.Time // 写入缓存的时刻;软刷新双阈值据此判定窗口
}

// scenePool 一个 scene 的本地缓存池:ristretto 缓存 + 软刷新阈值 + 单飞器。
//
// 对照 Rust SceneState<K,V>{ cache: moka, refreshing: DashMap, refresh_ms }。
// 这里不需要 refreshing 表 —— singleflight.Group 天然把"同 key 并发刷新/加载"压成一次。
type scenePool struct {
	cache     *ristretto.Cache[string, slot] // 真正存储:键=string,值=slot(带写入时刻)
	refreshMs int64                          // 软刷新阈值(毫秒):写入后超过它进入刷新窗口
	expireMs  int64                          // 硬过期(毫秒):ristretto TTL 上限;超过必重载
	sf        *singleflight.Group            // 单飞:同 key 并发(缺失/过期加载、刷新窗重载)只跑一次 loader
	// asyncRefreshing 记录"该 key 是否正有一个后台异步刷新在跑",避免软刷新窗内反复 spawn。
	// 对照 Rust 的 refreshing DashMap;这里只在 sync=false 异步刷新路径用到。
	asyncRefreshing sync.Map // map[string]struct{}
}

// ── 全局 scene 注册表(对照 Rust REGISTRY / Java STRING_CACHE)──
// scene 名 → *scenePool。读多写少(建池仅首次),用 RWMutex + double-check 建池。
var (
	l1Registry   = make(map[string]*scenePool)
	l1RegistryMu sync.RWMutex
)

// l1LoadResult 是 L1 回源闭包的返回值。对照 Rust loader 返回 anyhow::Result<Option<V>>:
//   - {value, present:true}  → 真实值。
//   - {nil,   present:false} → 空哨兵(loader 明确返回"无此数据",缓存它防穿透,读返回 nil)。
//   - 闭包返回 error          → 加载失败:【不缓存】,错误上抛(对照 Caffeine:loader 抛异常不缓存)。
type l1LoadResult struct {
	value   any
	present bool // true=有值;false=空哨兵
}

// getScenePool 取/建某 scene 的池(computeIfAbsent 语义)。
// 对照 Rust scene<K,V>():读锁快路径命中常态,miss 才升级写锁建池(并 double-check)。
func getScenePool(name string, refreshMs, expireMs int64) *scenePool {
	// 读锁快路径:warmup 后的常态,并发读互不阻塞。
	l1RegistryMu.RLock()
	if p, ok := l1Registry[name]; ok {
		l1RegistryMu.RUnlock()
		return p
	}
	l1RegistryMu.RUnlock()

	// miss:升级写锁建池。double-check —— 拿到写锁前可能已被别的 goroutine 建好。
	l1RegistryMu.Lock()
	defer l1RegistryMu.Unlock()
	if p, ok := l1Registry[name]; ok {
		return p
	}
	// ristretto 配置:NumCounters 取容量 10 倍(官方建议),MaxCost=容量(每条成本 1)。
	cache, err := ristretto.NewCache(&ristretto.Config[string, slot]{
		NumCounters: l1DefaultCapacity * 10,
		MaxCost:     l1DefaultCapacity,
		BufferItems: 64,
	})
	if err != nil {
		// 配置写死且合法,建池失败属编程错误,直接 panic 暴露。
		panic("cacheable: 创建 L1 ristretto 缓存失败: " + err.Error())
	}
	p := &scenePool{
		cache:     cache,
		refreshMs: refreshMs,
		expireMs:  expireMs,
		sf:        &singleflight.Group{},
	}
	l1Registry[name] = p
	return p
}

// l1ttl 把硬过期 expireMs 转成 ristretto 的 TTL Duration(0 或负 → 不设 TTL,纯靠 loadedAt 判过期)。
func l1ttl(expireMs int64) time.Duration {
	if expireMs <= 0 {
		return 0
	}
	return time.Duration(expireMs) * time.Millisecond
}

// getRefresh L1 软刷新双阈值读取(对照 Rust local_cache::getRefresh)。
//
// 三段窗口(写入后 elapsed):
//   - [0, refreshMs)        新鲜期:命中直接返旧值,不触发任何加载。
//   - [refreshMs, expireMs) 刷新窗:返旧值,同时触发重载 ——
//     sync=true  当场 await loader 重载,成功返新值(其余并发请求由 singleflight 复用)。
//     sync=false 立刻返旧值,起 goroutine 后台重载(stale-while-revalidate,请求侧永不阻塞)。
//   - >=expireMs / 缺失      已过期/未命中:走 singleflight 阻塞加载(同 key 并发只跑一次,防击穿)。
//
// 返回 (value any, present bool, err error):
//
//	present=false 且 err=nil → 空哨兵(缓存命中"无此数据")。
func (p *scenePool) getRefresh(ctx context.Context, key string, syncReload bool, loader func(context.Context) (l1LoadResult, error)) (any, bool, error) {
	// 先纯查一次(不触发加载)。ristretto Get 命中且 present 才算有效槽。
	if s, ok := p.cache.Get(key); ok && s.present {
		elapsed := time.Since(s.loadedAt)
		refresh := time.Duration(p.refreshMs) * time.Millisecond
		expire := time.Duration(p.expireMs) * time.Millisecond

		// 已超硬过期(ristretto TTL 兜底外的双保险):当作未命中,落到下面 singleflight 重载。
		if p.expireMs > 0 && elapsed >= expire {
			// fallthrough 到缺失加载路径
		} else if elapsed < refresh {
			// 新鲜期:直接返旧值。
			return s.value, s.value != nil, nil
		} else {
			// 刷新窗:返旧值 + 触发重载。
			if syncReload {
				// 同步重载:用 singleflight 把同 key 并发压成一次;成功返新值,失败保留旧值返旧值。
				res, err := p.loadAndStore(ctx, key, loader)
				if err != nil {
					// 刷新失败保留旧值(对照 Caffeine 刷新失败保旧值),不上抛。
					return s.value, s.value != nil, nil
				}
				return res.value, res.present, nil
			}
			// 异步重载:抢"刷新权"(同 key 只起一个后台任务),立刻返旧值。
			// LoadOrStore 返回 busy=true 表示已有后台刷新在跑 → 不重复 spawn(对照 Rust refreshing 表抢刷新权)。
			if _, busy := p.asyncRefreshing.LoadOrStore(key, struct{}{}); !busy {
				go func() {
					defer p.asyncRefreshing.Delete(key)
					// 后台刷新用 context.Background():请求侧的 ctx 可能已取消,后台重载不应受其影响。
					_, _ = p.loadAndStore(context.Background(), key, loader)
				}()
			}
			return s.value, s.value != nil, nil
		}
	}

	// 缺失或已过期:singleflight 阻塞加载(同 key 并发只跑一次 → 防击穿)。
	res, err := p.loadAndStore(ctx, key, loader)
	if err != nil {
		return nil, false, err
	}
	return res.value, res.present, nil
}

// loadAndStore 通过 singleflight 跑一次 loader 并写回缓存(成功才写;失败不缓存、上抛)。
// 对照 Rust moka try_get_with:同 key 并发只有一个真正执行 loader,其余复用其结果。
func (p *scenePool) loadAndStore(ctx context.Context, key string, loader func(context.Context) (l1LoadResult, error)) (l1LoadResult, error) {
	v, err, _ := p.sf.Do(key, func() (any, error) {
		res, err := loader(ctx)
		if err != nil {
			return l1LoadResult{}, err // 失败:不写缓存,错误传给所有等待者
		}
		// 成功:写回缓存(空哨兵也写,防穿透)。present=true 标记有效槽。
		// ristretto 的 Set 是【异步缓冲】的(写入不立刻可见);Wait() 把缓冲刷一遍,
		// 让随后的 Get 能命中 —— 对齐 Rust moka insert 的同步写入语义(尤其单飞下游立刻读)。
		p.cache.SetWithTTL(key, slot{
			value:    res.value,
			present:  true,
			loadedAt: time.Now(),
		}, 1, l1ttl(p.expireMs))
		p.cache.Wait()
		return res, nil
	})
	if err != nil {
		return l1LoadResult{}, err
	}
	return v.(l1LoadResult), nil
}

// l1Remove 失效本 scene 里某个 key(对照 Rust local_cache::remove)。scene 不存在则安全跳过。
func l1Remove(scene, key string) {
	l1RegistryMu.RLock()
	p, ok := l1Registry[scene]
	l1RegistryMu.RUnlock()
	if ok {
		p.cache.Del(key)
	}
}

// l1RemoveAny 非泛型按 scene+key 失效本节点 L1(对照 Rust SceneOps::invalidate_key / remove_any)。
// 供跨节点广播订阅端调用 —— 它只有 scene/key 字符串,无类型信息;直接 Del 即可。
func l1RemoveAny(scene, key string) {
	l1Remove(scene, key)
}

// l1RemoveAll 失效整个 scene(对照 Rust removeAll)。scene 不存在则跳过。
func l1RemoveAll(scene string) {
	l1RegistryMu.RLock()
	p, ok := l1Registry[scene]
	l1RegistryMu.RUnlock()
	if ok {
		p.cache.Clear()
	}
}

// defaultExpireMs 据软刷新阈值推导默认硬过期(对照 Rust defaultExpireMs):
// 刷新很快(<1s)→ 取 2 倍给后台刷新留缓冲;否则只比刷新多 1s。
func defaultExpireMs(refreshMs int64) int64 {
	if refreshMs < 1000 {
		return refreshMs * 2
	}
	return refreshMs + 1000
}
