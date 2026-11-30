package naweb

import (
	"cmp"
	"slices"
)

type routeInterceptors [InterceptorPlaintext + 1][]plannedInterceptor

// effective 按静态事实计算一条路由最终执行的拦截器。
//
// 业务作用：选择器每条路由只运行一次，端点绑定直接纳入；排序完整以前禁止发布任何业务入口。
// 参数说明:
//   - route：已规范的原方法、模板、认证和密码声明。
//   - endpoint：此端点显式授权的拦截器。
//
// 返回：按实际入站顺序分阶段的固定计划；选择、边界或依赖失败时无可用计划。
func (plan *InterceptorPlan) effective(route InterceptorRoute, endpoint []InterceptorBinding) (routeInterceptors, error) {
	var stages routeInterceptors
	if len(endpoint) > MaxRouteInterceptors || plan != nil && plan.bindings == nil {
		return stages, ErrInterceptorPlan
	}
	var candidates []plannedInterceptor
	if plan != nil {
		for _, binding := range plan.bindings {
			if !binding.applies(route.Path) {
				continue
			}
			selected, err := selectInterceptorRoute(binding.binding.declaration.Select, route)
			if err != nil {
				return stages, err
			}
			if selected {
				candidates = append(candidates, binding)
				if len(candidates) > MaxRouteInterceptors-len(endpoint) {
					return stages, ErrInterceptorPlan
				}
			}
		}
	}
	for order, binding := range endpoint {
		if binding.declaration == nil {
			return stages, ErrInterceptorPlan
		}
		candidates = append(candidates, plannedInterceptor{
			binding: binding,
			scope:   InterceptorEndpointScope,
			order:   order,
		})
	}
	unique := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		id := candidate.binding.declaration.ID
		if _, found := unique[id]; found {
			// 同一路由的重复授权始终拒绝，不能在公开路由过滤时静默吞掉。
			return stages, ErrInterceptorPlan
		}
		unique[id] = struct{}{}
	}
	if route.Authentication < AuthOptional {
		for _, candidate := range candidates {
			if candidate.scope == InterceptorEndpointScope && candidate.binding.declaration.Stage == InterceptorAuth {
				// 没有静态身份合同的路由不得显式进入身份阶段。
				return stages, ErrInterceptorPlan
			}
		}
		candidates = slices.DeleteFunc(candidates, func(candidate plannedInterceptor) bool {
			return candidate.binding.declaration.Stage == InterceptorAuth
		})
	}
	return orderInterceptors(candidates)
}

// orderInterceptors 保持范围套层并执行同阶段同范围的拓扑顺序。
//
// 业务作用：允许宿主调整相同权限层内的顺序，循环或跨层依赖不能改变身份与解密边界。
// 参数说明:
//   - candidates：同一路由已筛选且 ID 唯一的绑定。
//
// 返回：所有候选进入唯一阶段并固定入站顺序，否则返回固定错误及空计划。
func orderInterceptors(candidates []plannedInterceptor) (routeInterceptors, error) {
	var stages routeInterceptors
	if len(candidates) == 0 {
		return stages, nil
	}
	slices.SortFunc(candidates, compareInterceptors)
	indices := make(map[string]int, len(candidates))
	for index, candidate := range candidates {
		indices[candidate.binding.declaration.ID] = index
	}
	outgoing := make([]uint64, len(candidates))
	indegree := make([]int, len(candidates))
	for index, current := range candidates {
		declaration := current.binding.declaration
		for _, directions := range []struct {
			ids    []string
			before bool
		}{
			{ids: declaration.Before, before: true},
			{ids: declaration.After, before: false},
		} {
			for _, id := range directions.ids {
				target, found := indices[id]
				if !found {
					return routeInterceptors{}, ErrInterceptorPlan
				}
				other := candidates[target]
				if current.scope != other.scope || current.prefix != other.prefix || declaration.Stage != other.binding.declaration.Stage {
					return routeInterceptors{}, ErrInterceptorPlan
				}
				from, to := index, target
				if !directions.before {
					from, to = target, index
				}
				bit := uint64(1) << to
				if outgoing[from]&bit == 0 {
					outgoing[from] |= bit
					indegree[to]++
				}
			}
		}
	}
	for range candidates {
		ready := slices.Index(indegree, 0)
		if ready < 0 {
			return routeInterceptors{}, ErrInterceptorPlan
		}
		indegree[ready] = -1
		selected := candidates[ready]
		stage := selected.binding.declaration.Stage
		stages[stage] = append(stages[stage], selected)
		for target := range candidates {
			if outgoing[ready]&(uint64(1)<<target) != 0 {
				indegree[target]--
			}
		}
	}
	return stages, nil
}

// compareInterceptors 固定两个可执行绑定的默认入站先后。
//
// 业务作用：阶段在最外，默认全局先于外层路径、内层路径及端点，业务顺序仅在同范围内生效。
// 参数说明:
//   - left：比较的一条静态绑定。
//   - right：比较的另一条静态绑定。
//
// 返回：用于稳定装配的负值、零或正值。
func compareInterceptors(left, right plannedInterceptor) int {
	a, b := left.binding.declaration, right.binding.declaration
	for _, priority := range [...]int{
		cmp.Compare(a.Stage, b.Stage),
		cmp.Compare(left.scope, right.scope),
		cmp.Compare(left.depth, right.depth),
		cmp.Compare(left.prefix, right.prefix),
		cmp.Compare(a.Order, b.Order),
	} {
		if priority != 0 {
			return priority
		}
	}
	return cmp.Compare(left.order, right.order)
}
