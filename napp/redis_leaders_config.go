package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"
)

const redisLeadersConfigPath = "redis_leaders"

// ErrRedisLeadersPlan 表示命名 Redis 竞选计划的配置或来源无效。
var ErrRedisLeadersPlan = errors.New("napp: invalid Redis leader plan")

// RedisLeadersPlan 固定启动时的命名竞选及其共享来源。
type RedisLeadersPlan struct {
	declaration any
	specs       []redisLeaderSpec
	exists      bool
}

type redisLeaderSpec struct {
	name   string
	source string
	key    string
	period time.Duration
}

// RedisLeadersPlan 业务作用：按固定启动配置验证并冻结全部启用的命名 Redis 竞选。
// 参数说明：
// - ctx：复制声明和验证各项的共同启动预算。
// 返回：按名称排序的完整计划。语法、目录容量或任一启用参数无效时拒绝。
func (s *ConfigSnapshot) RedisLeadersPlan(ctx context.Context) (*RedisLeadersPlan, error) {
	if ctx == nil {
		return nil, ErrRedisLeadersPlan
	}
	node, exists, err := s.Lookup(ctx, redisLeadersConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &RedisLeadersPlan{
		declaration: node,
		exists:      exists,
		specs:       make([]redisLeaderSpec, 0),
	}
	if !exists {
		return plan, nil
	}
	fields, ok := node.(map[string]any)
	if !ok || len(fields) > 64 {
		return nil, ErrRedisLeadersPlan
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRedisLeaderSpec(name, fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			plan.specs = append(plan.specs, spec)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return plan, nil
}

// parseRedisLeaderSpec 业务作用：冻结同一竞选组的原键、周期和 Redis 归属。
// 参数说明：
// - name：本应用的准确竞选名称。
// - node：原声明对象，停用仍检查字段形状。
// 返回：固定目标，默认周期一秒，默认来源为 default。启用时验证原身份与整数时间。
func parseRedisLeaderSpec(name string, node any) (redisLeaderSpec, bool, error) {
	fields, ok := node.(map[string]any)
	if !ok {
		return redisLeaderSpec{}, false, ErrRedisLeadersPlan
	}
	key, ok := fields["key"].(string)
	if !ok {
		return redisLeaderSpec{}, false, ErrRedisLeadersPlan
	}
	spec := redisLeaderSpec{
		name:   name,
		source: "default",
		key:    key,
	}
	var enabled bool
	period := uint64(1000)
	for field, value := range fields {
		switch field {
		case "key":
		case "enabled":
			enabled, ok = value.(bool)
		case "redis_ref":
			var source *string
			source, ok = optionalConfigString(value)
			if source != nil {
				spec.source = *source
			}
		case "period_ms":
			if value != nil {
				period, ok = configUnsigned(value)
			}
		default:
			ok = false
		}
		if !ok {
			return redisLeaderSpec{}, false, ErrRedisLeadersPlan
		}
	}
	if !enabled {
		return redisLeaderSpec{}, false, nil
	}
	if !validNamedStoreName(name) || !validNamedStoreSource(spec.source) || key == "" || len(key) > 512 ||
		period < 1 || period > 60_000 {
		return redisLeaderSpec{}, false, ErrRedisLeadersPlan
	}
	spec.period = time.Duration(period) * time.Millisecond
	return spec, true, nil
}

// Names 业务作用：列出本计划启用的确切竞选名称供业务绑定。
// 参数说明: 无。
// 返回：与计划独立的排序名称列表。
func (p *RedisLeadersPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
