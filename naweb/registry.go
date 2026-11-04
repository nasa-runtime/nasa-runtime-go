// ============================================================================
// registry —— 可选的「显式收集器」(对应 Rust mvc_router! 的「先收集再统一装配 + 打印清单」风格)
//
// Rust 的 mvc_router! 生成一张全局 ROUTES 表,各处注解往里塞,最后 register_all 遍历装配并打印
// 「[mvc] 收集到路由 GET /x ...」清单。Registry 提供等价的【显式】体验:先 Add 把路由攒起来,
// 最后 Mount 一次性装进 chi.Router 并打印清单。
//
// 与 Rust 的本质区别(诚实写明):Rust 的收集是 linkme 链接期【自动】的(贴了注解就进表);
// Registry 是【完全显式】的——你得手动 Add 每一条,没有任何「自动汇总散落符号」的魔法。
// 它只是把「攒路由 + 统一装配 + 打印清单」这套工作流封装得顺手一点,本质仍是显式注册。
//
// 用 Register 还是 Registry?
//   - 路由少、就地装配:直接 naweb.Register(r, Get(...), Post(...)) 即可,无需 Registry。
//   - 想集中攒一批、统一 Mount、看启动清单:用 Registry。
// ============================================================================

package naweb

import (
	"log/slog"

	"github.com/go-chi/chi/v5"
)

// Registry 是一个显式的路由收集器,等价 Rust mvc_router! 生成的 __mvc 模块(ROUTES + register_all)。
// 区别在于这里全靠手动 Add,没有 linkme 那种链接期自动收集。
type Registry struct {
	routes []Route
}

// NewRegistry 新建一个空收集器。
func NewRegistry() *Registry {
	return &Registry{}
}

// Add 把一条/一组路由攒进收集器(替代 Rust 注解自动塞进 ROUTES)。返回自身以便链式调用。
func (reg *Registry) Add(routes ...Route) *Registry {
	reg.routes = append(reg.routes, routes...)
	return reg
}

// Routes 返回当前收集到的所有路由(只读快照,便于调试/断言)。
func (reg *Registry) Routes() []Route {
	out := make([]Route, len(reg.routes))
	copy(out, reg.routes)
	return out
}

// Mount 把收集到的所有路由一次性装进 chi.Router,并打印清单(对齐 Rust register_all 的日志)。
// 复用 Register 做实际装配(produces/consumes 中间件逻辑只有一份)。
func (reg *Registry) Mount(r chi.Router) {
	for _, rt := range reg.routes {
		// 对齐 Rust「[mvc] 收集到路由 {:>4} {}{}」的清单日志(produces/consumes 附在后面)。
		attrs := []any{"method", rt.Method, "path", rt.Path}
		if rt.Produces != "" {
			attrs = append(attrs, "produces", rt.Produces)
		}
		if rt.Consumes != "" {
			attrs = append(attrs, "consumes", rt.Consumes)
		}
		slog.Info("[mvc] 收集到路由", attrs...)
	}
	Register(r, reg.routes...)
	slog.Info("[mvc] 路由装配完成", "count", len(reg.routes))
}
