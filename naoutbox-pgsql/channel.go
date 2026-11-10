package naoutbox_pgsql

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"nasa/nalog"
	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrRoutesFrozen = errors.New("naoutbox-pgsql: channel routes already frozen")
	ErrRoutesBusy   = errors.New("naoutbox-pgsql: channel route preparation active")
	ErrRoutesScope  = natx.ErrActiveSQLScope
	processRoutes   atomic.Pointer[channelPolicy]
	routesPreparing atomic.Bool
	routeFaults     [4]nalog.EventGate
)

type channelPolicy struct {
	routes   naoutbox_core.ChannelRoutes
	keys     []string
	laneMode bool
}

type ChannelRoutingSnapshot struct {
	Installed bool
	Routes    int
	LaneMode  bool
	Preparing bool
}

// InstallChannelRoutes 业务作用：在组件准备前一次性安装PostgreSQL聚合类型到lane的完整声明，拒绝运行期换路由。
// 参数说明：
// - ctx：独立准备的原预算，不接受事务或独占会话context。
// - routes：最多1024条完整映射，原材料在调用结束前不得并发修改。
// 返回：首次发布或同声明重放时nil；异值、繁忙、非法或取消拒绝，已发布策略不因最终观察异常撤回。
func InstallChannelRoutes(ctx context.Context, routes map[string]string) error {
	_, err := prepareChannelRoutes(ctx, routes)
	return err
}

// ChannelOf 业务作用：只读查询当前进程PostgreSQL策略的精确lane归属，不取得持久投递或安装资格。
// 参数说明：
// - aggregateType：1至128字节合法UTF-8且无NUL的原聚合类型。
// 返回：命中lane或global；非法类型拒绝，尚未安装时只读取默认值而不冻结策略。
func ChannelOf(aggregateType string) (string, error) {
	if len(aggregateType) == 0 || len(aggregateType) > 128 || !utf8.ValidString(aggregateType) || strings.IndexByte(aggregateType, 0) >= 0 {
		return "", ErrInvalid
	}
	if policy := processRoutes.Load(); policy != nil {
		return policy.routes.Resolve(aggregateType)
	}
	return naoutbox_core.DefaultChannel, nil
}

// ChannelRoutingState 业务作用：观察进程声明是否已固定及其有界准备责任，不输出路由材料。
// 参数说明: 无。
// 返回：独立数量快照；Preparing包含最终观察，Installed表示逻辑发布已发生而不是持久lane投递已接入。
func ChannelRoutingState() ChannelRoutingSnapshot {
	snapshot := ChannelRoutingSnapshot{Preparing: routesPreparing.Load()}
	if policy := processRoutes.Load(); policy != nil {
		snapshot.Installed = true
		snapshot.Routes = len(policy.keys)
		snapshot.LaneMode = policy.laneMode
	}
	return snapshot
}

// requireRoutePreparationScope 业务作用：避免事务回滚后留下进程路由生效的半完成状态，拒绝不具备独立准备资格的context。
// 参数说明：
// - ctx：控制平面原调用context。
// 返回：独立且尚未取消时nil；已有SQL作用域拒绝并撤销其提交资格，不取得新池或执行SQL。
func requireRoutePreparationScope(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalid
	}
	return natx.RequireIndependentContext(ctx)
}

// frozenChannelRoutes 业务作用：首次组件准备固定默认空声明，之后只复用原进程策略，禁止旧global组件运行时开启lane。
// 参数说明：
// - ctx：原独立准备预算。
// 返回：当前固定策略；尚未安装时按相同有界准备流程冻结global默认，失败不开放组件。
func frozenChannelRoutes(ctx context.Context) (*channelPolicy, error) {
	if err := requireRoutePreparationScope(ctx); err != nil {
		return nil, err
	}
	if policy := processRoutes.Load(); policy != nil {
		return policy, nil
	}
	return prepareChannelRoutes(ctx, nil)
}

// prepareChannelRoutes 业务作用：串行准备有界候选并原子固定完整声明，日志不持控制锁且不提前释放准备位。
// 参数说明：
// - ctx：原准备期限。
// - routes：首次安装或同内容重放的完整输入。
// 返回：原固定策略；新声明冲突不替换现有策略，不在内部排队或启动后台任务。
func prepareChannelRoutes(ctx context.Context, routes map[string]string) (policy *channelPolicy, err error) {
	err = naoutbox_core.ErrInterrupted
	accepted := false
	defer func() {
		if accepted {
			defer routesPreparing.Store(false)
		}
		observeChannelRouting(err)
	}()
	if err := requireRoutePreparationScope(ctx); err != nil {
		return nil, err
	}
	if !routesPreparing.CompareAndSwap(false, true) {
		return nil, ErrRoutesBusy
	}
	accepted = true
	candidate, err := naoutbox_core.NewChannelRoutes(ctx, routes)
	if err != nil {
		if err == naoutbox_core.ErrInvalid {
			return nil, ErrInvalid
		}
		return nil, err
	}
	err = naoutbox_core.ErrInterrupted
	if existing := processRoutes.Load(); existing != nil {
		if !existing.routes.Equal(candidate) {
			return nil, ErrRoutesFrozen
		}
		return existing, nil
	}
	keys := make([]string, 0, len(routes))
	laneMode := false
	for aggregateType, channel := range routes {
		keys = append(keys, strings.Clone(aggregateType))
		laneMode = laneMode || channel != naoutbox_core.DefaultChannel
	}
	sort.Strings(keys)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	policy = &channelPolicy{
		routes:   *candidate,
		keys:     keys,
		laneMode: laneMode,
	}
	// 完整私有内容准备好后才发布；之后即使日志异常，也不能退回旧路由把同一聚合拆入两个lane。
	processRoutes.Store(policy)
	outboxLogger.Info("PostgreSQL outbox channel routes installed", "operation", "channel_routes_installed", "routes", len(keys), "lane_mode", laneMode)
	return policy, nil
}

// observeChannelRouting 业务作用：以固定四类来源观察声明拒绝与后续有效重放，不按aggregate type或lane建立状态。
// 参数说明：
// - cause：原配置裁决，只按固定分类检查，不展开错误。
// 返回：非法ERROR、繁忙/冻结/取消WARN、恢复INFO；不记录映射、SQL或原错误。
func observeChannelRouting(cause error) {
	if cause == nil {
		for i := range routeFaults {
			if event := routeFaults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL channel route preparation recovered", "operation", "channel_routing_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		return
	}
	category := 0
	switch cause {
	case ErrRoutesBusy:
		category = 1
	case ErrRoutesFrozen:
		category = 2
	case context.Canceled, context.DeadlineExceeded:
		category = 3
	}
	if event := routeFaults[category].Failure(); event.Emit {
		if category == 0 {
			outboxLogger.Error("PostgreSQL channel route declaration declined", "operation", "channel_routing_reject", "category", category, "suppressed", event.Suppressed)
		} else {
			outboxLogger.Warn("PostgreSQL channel route preparation declined", "operation", "channel_routing_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
