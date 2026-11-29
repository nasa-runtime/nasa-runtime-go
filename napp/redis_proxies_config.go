package napp

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"nasa/nadis"
)

// ErrRedisProxiesPlan 表示命名 Proxy 的固定分组、处理器或容量无效。
var ErrRedisProxiesPlan = errors.New("napp: invalid Redis Proxy plan")

// RedisProxiesPlan 固定同一启动快照中的共享组竞争、回收和死信配置。
type RedisProxiesPlan struct {
	declaration  any
	exists       bool
	specs        []redisProxySpec
	streamGroups []redisGroupDeclaration
}

type redisProxySpec struct {
	name     string
	group    redisGroupDeclaration
	config   nadis.ProxyConfig
	offset   nadis.ProxyStartOffset
	critical bool
}

// RedisProxiesPlan 业务作用：按确切名称读取共享组声明，并保留同快照中普通 Stream 的消费域。
// 参数说明：
// - ctx：读取配置与校验每个命名计划的预算。
// 返回：能用于 Service 的固定声明。形态、容量、回收或分组无效时拒绝。
func (s *ConfigSnapshot) RedisProxiesPlan(ctx context.Context) (*RedisProxiesPlan, error) {
	if ctx == nil {
		return nil, ErrRedisProxiesPlan
	}
	node, exists, err := s.Lookup(ctx, redisProxiesConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &RedisProxiesPlan{
		declaration: node,
		exists:      exists,
		specs:       make([]redisProxySpec, 0),
	}
	if !exists {
		return plan, nil
	}
	fields, ok := node.(map[string]any)
	if !ok {
		return nil, ErrRedisProxiesPlan
	}
	count, err := redisDerivedDeclarationCount(ctx, s, redisProxiesConfigPath, len(fields))
	if errors.Is(err, ErrRedisPipelinesPlan) || count > 64 {
		return nil, ErrRedisProxiesPlan
	}
	if err != nil {
		return nil, err
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRedisProxySpec(name, fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			plan.specs = append(plan.specs, spec)
		}
	}
	if len(plan.specs) != 0 {
		streams, err := s.RedisStreamsPlan(ctx)
		if err != nil {
			return nil, err
		}
		for _, stream := range streams.specs {
			if stream.group.group != "" {
				plan.streamGroups = append(plan.streamGroups, stream.group)
			}
		}
	}
	return plan, ctx.Err()
}

// parseRedisProxySpec 业务作用：把确切共享流和组绑定到合法原 Redis 来源及已冻结策略。
// 参数说明：
// - name：启用 Proxy 的应用内名称。
// - node：单个配置对象，停用计划仍须匹配字段类型。
// 返回：启用计划含全部有界参数；停用计划没有消费责任；形态不符立即拒绝。
func parseRedisProxySpec(name string, node any) (redisProxySpec, bool, error) {
	fields, ok := node.(map[string]any)
	if !ok {
		return redisProxySpec{}, false, ErrRedisProxiesPlan
	}
	spec := redisProxySpec{
		name: name,
		group: redisGroupDeclaration{
			source: "default",
		},
		config: nadis.DefaultProxyConfig(),
		offset: nadis.ProxyStartNew,
	}
	var enabled bool
	if value, exists := fields["enabled"]; exists {
		enabled, ok = value.(bool)
		if !ok {
			return redisProxySpec{}, false, ErrRedisProxiesPlan
		}
	}
	for field, value := range fields {
		switch field {
		case "enabled":
		case "critical":
			spec.critical, ok = value.(bool)
		case "stream", "group", "redis_ref":
			var text *string
			text, ok = optionalConfigString(value)
			if text != nil {
				switch field {
				case "stream":
					spec.group.stream = *text
				case "group":
					spec.group.group = *text
				case "redis_ref":
					spec.group.source = *text
				}
			}
		case "config":
			spec.config, ok = parseRedisProxyConfig(value, enabled)
		case "start_offset":
			var offset string
			offset, ok = value.(string)
			spec.offset = nadis.ProxyStartOffset(offset)
			ok = ok && (spec.offset == nadis.ProxyStartNew || spec.offset == nadis.ProxyStartHistory)
		default:
			ok = false
		}
		if !ok {
			return redisProxySpec{}, false, ErrRedisProxiesPlan
		}
	}
	if !enabled {
		return redisProxySpec{}, false, nil
	}
	if !validNamedStoreName(name) || !validNamedStoreSource(spec.group.source) ||
		spec.config.Validate(spec.group.stream, spec.group.group, spec.offset) != nil {
		return redisProxySpec{}, false, ErrRedisProxiesPlan
	}
	return spec, true, nil
}

// parseRedisProxyConfig 业务作用：用固定 Proxy 配置语法准备实际并发、退避、重投与退出额度。
// 参数说明：
// - node：原 config 对象。
// - enabled：启用时还需限制实际资源容量和时间表示。
// 返回：已经补齐默认值的配置与字段合法性。显式 null 仅用于省略 max_stream_len。
func parseRedisProxyConfig(node any, enabled bool) (nadis.ProxyConfig, bool) {
	config := nadis.DefaultProxyConfig()
	fields, ok := node.(map[string]any)
	if !ok {
		return config, false
	}
	for key, raw := range fields {
		switch key {
		case "poison":
			value, ok := raw.(string)
			config.Poison = nadis.ProxyPoison(value)
			if !ok || config.Poison != nadis.ProxyPoisonDrop && config.Poison != nadis.ProxyPoisonDLQ {
				return config, false
			}
		case "requeue_unregistered":
			config.RequeueUnregistered, ok = raw.(bool)
			if !ok {
				return config, false
			}
		case "max_stream_len":
			if raw == nil {
				config.MaxStreamLen = nil
				continue
			}
			value, ok := configUnsigned(raw)
			if !ok {
				return config, false
			}
			config.MaxStreamLen = &value
		default:
			value, ok := configUnsigned(raw)
			if !ok || !applyRedisProxyLimit(&config, key, value, enabled) {
				return config, false
			}
		}
	}
	return config, true
}

// applyRedisProxyLimit 业务作用：把配置中的整数额度安全映射到 Go 类型，避免毫秒或重投计数溢出。
// 参数说明：
// - config：本次正在准备的固定配置。
// - key：已取得整数值的原字段名。
// - value：原非负整数。
// - enabled：为真时须具有真实可兑现的容量。
// 返回：已识别并保留可用边界时为真。
func applyRedisProxyLimit(config *nadis.ProxyConfig, key string, value uint64, enabled bool) bool {
	switch key {
	case "consumers":
		if enabled && value > 256 {
			return false
		}
		if enabled {
			config.Consumers = int(value)
		}
	case "batch_size":
		if enabled && value > 10000 {
			return false
		}
		if enabled {
			config.BatchSize = int(value)
		}
	case "max_redeliver":
		if value > math.MaxUint32 {
			return false
		}
		config.MaxRedeliver = uint32(value)
	case "poll_idle_ms", "reclaim_min_idle_ms", "handler_timeout_ms", "drain_deadline_ms":
		if !enabled {
			return true
		}
		if value > uint64((365*24*time.Hour)/time.Millisecond) {
			return false
		}
		duration := time.Duration(value) * time.Millisecond
		switch key {
		case "poll_idle_ms":
			config.PollIdle = duration
		case "reclaim_min_idle_ms":
			config.ReclaimMinIdle = duration
		case "handler_timeout_ms":
			config.HandlerTimeout = duration
		case "drain_deadline_ms":
			config.DrainDeadline = duration
		}
	default:
		return false
	}
	return true
}

// Names 业务作用：给宿主交付本计划启用的确切命名 Proxy。
// 参数说明：无。
// 返回：独立且有序的名称列表。
func (p *RedisProxiesPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
