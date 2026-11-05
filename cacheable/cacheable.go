// 两层缓存通过稳定 scene、完整 Redis key 和显式失效组织读写。
// 全局入口的刷新、值所有权及生命周期边界见组件 README。
package cacheable

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// ── L2(远程 Redis 缓存层)的包级单例(对照 Rust static L2: OnceLock)──
// 为什么用包级 var + sync.Once:Cached/Invalidate 在各处被调,需要一个全局可取的 L2 句柄;
// 由 main 在启动时 Init 注入一次。
var (
	l2Layer *CacheLayer
	l2Once  sync.Once
)

// Init 业务作用：在宿主开放缓存请求前安装默认 L2，保留进程内单次初始化约定。
// 参数说明：
// - layer：宿主持有并在全部使用者退出后关闭的 L2 owner。
// 返回：无返回值；只有首次安装生效，不接管全局 L1 刷新任务的生命周期。
func Init(layer *CacheLayer) {
	l2Once.Do(func() {
		l2Layer = layer
	})
}

// l2 业务作用：为兼容全局入口取得宿主预先安装的默认 L2。
// 参数说明：无。
// 返回：已安装来源；未安装时 panic，宿主须在开放并发调用之前完成 Init。
func l2() *CacheLayer {
	if l2Layer == nil {
		panic("cacheable 未初始化:请在 main 启动时调用 cacheable.Init(layer)")
	}
	return l2Layer
}

// ════════════════════════════════════════════════════════════════════════════
// Cached —— 两级缓存读路径(= Rust get_or_load_2level + #[cached])
// ════════════════════════════════════════════════════════════════════════════

// Cached 业务作用：通过兼容全局 L1 的软刷新和有界 L2 加载读取 JSON 业务值。
// 参数说明：
// - ctx：调用方等待预算，L2 实际共享执行使用独立 owner context。
// - scene：稳定 L1 场景，同名必须保持相同类型及刷新策略。
// - key：完整 Redis key，不自动加入 scene 或租户身份。
// - refreshMs：L1 软刷新毫秒阈值，由宿主保证合法。
// - expireMs：L1 硬过期毫秒阈值，不是数据源最大年龄。
// - loader：同步业务回源，返回值须能 JSON 编解码；不得依赖短命事务或派生未等待任务。
// 返回：L1 值或新加载值；L2 容量、取消、编码和业务错误返回。全局 L1 的引用值仍按只读约定使用。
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
		return l1LoadResult{
			value:   out,
			present: true,
		}, nil
	})
	if err != nil {
		return zero, err
	}

	return val.(T), nil
}

// Invalidate 业务作用：先撤下指定全局 L1，再删除共享 L2，最后向当前广播 owner 尽力提交通知。
// 参数说明：
// - ctx：L2 删除预算，已受理广播使用自己的原始期限。
// - scene：仅用于全局 L1 的精确场景名。
// - key：完整共享 Redis key，同时作为该场景的本地 key。
// 返回：L2 删除失败返回错误且不发布；成功不代表广播已受理或远端删除完成，发布结果从广播快照观察。
// 无广播 owner 时仍完成两层删除；不提供旧 loader 回填屏障或其它 scene 的别名失效。
func Invalidate(ctx context.Context, scene, key string) error {
	// 本地先撤下旧值；L2 失败时不得广播成已完成的共享删除。
	l1Remove(scene, key)
	if err := l2().Delete(ctx, key); err != nil {
		return err
	}
	publishInvalidate(scene, key)
	return nil
}

// isEmptyPayload 业务作用：按共享原文字节合同选择空结果的短 TTL，不重新解释业务 JSON。
// 参数说明：
// - b：已编码的完整缓存正文。
// 返回：精确 []、null、{} 或空字节返回 true；带空白或 JSON 空字符串使用正常 TTL。
func isEmptyPayload(b []byte) bool {
	switch string(b) {
	case "[]", "null", "{}", "":
		return true
	default:
		return false
	}
}
