package napp

import (
	"context"
	"errors"
	"maps"
	"slices"

	"nasa/cacheable"
)

const groupedCachesConfigPath = "grouped_caches"

// ErrGroupedCachePlan 表示命名分组缓存的声明或来源不符合当前应用合同。
var ErrGroupedCachePlan = errors.New("napp: invalid named grouped cache plan")

// GroupedCachesPlan 固定本应用启用的分组缓存、Redis 绑定、字段期限与直接失效关系。
type GroupedCachesPlan struct {
	declaration any
	specs       []groupedCacheSpec
	exists      bool
}

type groupedCacheSpec struct {
	name   string
	source string
	ttl    uint64
	refs   map[string][]string
}

// GroupedCachesPlan 业务作用：为同一启动配置建立确定的分组缓存计划。
// 参数说明：
// - ctx：复制原配置和验证所有启用项的期限。
// 返回：固定名称有序的计划，缺省或全部停用返回空计划，无效结构或启用项拒绝整体。
func (s *ConfigSnapshot) GroupedCachesPlan(ctx context.Context) (*GroupedCachesPlan, error) {
	if ctx == nil {
		return nil, ErrGroupedCachePlan
	}
	declaration, exists, err := s.Lookup(ctx, groupedCachesConfigPath)
	if err != nil {
		return nil, err
	}
	specs := make([]groupedCacheSpec, 0)
	if exists {
		fields, ok := declaration.(map[string]any)
		if !ok || len(fields) > 64 {
			return nil, ErrGroupedCachePlan
		}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			spec, enabled, err := parseGroupedCacheSpec(name, fields[name])
			if err != nil {
				return nil, err
			}
			if enabled {
				specs = append(specs, spec)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &GroupedCachesPlan{
		declaration: declaration,
		specs:       specs,
		exists:      exists,
	}, nil
}

// parseGroupedCacheSpec 业务作用：固定来源、期限和直接失效关系，避免动态配置改变已发布缓存的身份。
// 参数说明：
// - name：原配置的精确资源名称。
// - declaration：对应配置节点，停用时仍检查声明结构。
// 返回：启用项完整合同和启用状态。类型、未知字段或启用参数越界时拒绝。
func parseGroupedCacheSpec(name string, declaration any) (groupedCacheSpec, bool, error) {
	fields, ok := declaration.(map[string]any)
	if !ok {
		return groupedCacheSpec{}, false, ErrGroupedCachePlan
	}
	spec := groupedCacheSpec{
		name:   name,
		source: "default",
		ttl:    86_400,
	}
	var enabled bool
	for key, value := range fields {
		switch key {
		case "enabled":
			enabled, ok = value.(bool)
		case "redis_ref":
			var source *string
			source, ok = optionalConfigString(value)
			if source != nil {
				spec.source = *source
			}
		case "backstop_ttl_secs":
			if value != nil {
				spec.ttl, ok = configUnsigned(value)
			}
		case "clear_refs":
			spec.refs, ok = parseGroupedCacheRefs(value)
		default:
			ok = false
		}
		if !ok {
			return groupedCacheSpec{}, false, ErrGroupedCachePlan
		}
	}
	if enabled && (!validNamedStoreName(name) || !validNamedStoreSource(spec.source) ||
		spec.ttl > uint64(cacheable.MaxGroupedCacheTTLSecs) || !validGroupedCacheRefs(spec.refs)) {
		return groupedCacheSpec{}, false, ErrGroupedCachePlan
	}
	return spec, enabled, nil
}

// parseGroupedCacheRefs 业务作用：按原 Redis 键内容保留来源与直接失效目标，拒绝隐式转换为其它键。
// 参数说明：
// - value：固定失效关系的配置节点。
// 返回：组名对应目标字节串的独立表。缺少对象形状、目标列表或文字值时拒绝。
func parseGroupedCacheRefs(value any) (map[string][]string, bool) {
	entries, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	result := make(map[string][]string, len(entries))
	for source, targets := range entries {
		list, ok := targets.([]any)
		if !ok {
			return nil, false
		}
		targets := make([]string, len(list))
		for index, item := range list {
			target, ok := item.(string)
			if !ok {
				return nil, false
			}
			targets[index] = target
		}
		result[source] = targets
	}
	return result, true
}

// validGroupedCacheRefs 业务作用：限制启动计划的失效扇出和每个 Redis 目标键字节数。
// 参数说明：
// - refs：固定计划的全部直接失效关系。
// 返回：最多 128 个源组，每源最多 128 个目标，每个键最多 512 字节时为真。
func validGroupedCacheRefs(refs map[string][]string) bool {
	if len(refs) > 128 {
		return false
	}
	for source, targets := range refs {
		if len(source) > 512 || len(targets) > 128 {
			return false
		}
		for _, target := range targets {
			if len(target) > 512 {
				return false
			}
		}
	}
	return true
}

// Names 业务作用：列出当前启动计划实际启用的缓存。
// 参数说明: 无。
// 返回：独立且按原名称排序的列表。
func (p *GroupedCachesPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
