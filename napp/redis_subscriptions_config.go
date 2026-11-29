package napp

import (
	"context"
	"errors"
	"maps"
	"slices"

	"nasa/nadis"
)

const redisSubscriptionsConfigPath = "redis_subscriptions"

var (
	ErrRedisSubscriptionsPlan  = errors.New("napp: invalid Redis subscription plan")
	ErrRedisSubscriptionHandle = errors.New("napp: Redis subscription handler failed")
)

// RedisSubscriptionHandler 依次处理一条已确认订阅的保留字节，返回前应完成原消息实际工作。
type RedisSubscriptionHandler func(context.Context, nadis.Message) error

// RedisSubscriptionsPlan 固定本 Service 的命名来源、确切频道和负载限制。
type RedisSubscriptionsPlan struct {
	declaration any
	specs       []redisSubscriptionSpec
	exists      bool
}

type redisSubscriptionSpec struct {
	name     string
	source   string
	options  nadis.ConfirmedSubscriptionOptions
	critical bool
}

// RedisSubscriptionsPlan 业务作用：冻结同代启用订阅，检查准备阶段才能发现的频道、负载和名称约束。
// 参数说明：
// - ctx：配置读取与验证全部启用名称的共同范围。
// 返回：按原名称排序的计划；超限、未知字段或错误形状拒绝。
func (s *ConfigSnapshot) RedisSubscriptionsPlan(ctx context.Context) (*RedisSubscriptionsPlan, error) {
	if ctx == nil {
		return nil, ErrRedisSubscriptionsPlan
	}
	node, exists, err := s.Lookup(ctx, redisSubscriptionsConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &RedisSubscriptionsPlan{
		declaration: node,
		exists:      exists,
		specs:       make([]redisSubscriptionSpec, 0),
	}
	if !exists {
		return plan, nil
	}
	fields, ok := node.(map[string]any)
	if !ok || len(fields) > 64 {
		return nil, ErrRedisSubscriptionsPlan
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRedisSubscriptionSpec(name, fields[name])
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

// parseRedisSubscriptionSpec 业务作用：固定本订阅访问的原 Redis 域、全部确切频道以及是否影响应用接流。
// 参数说明：
// - name：本 Service 的原订阅名称。
// - value：订阅声明对象。
// 返回：有效启用项及启用状态。停用项仍检查字段形状。
func parseRedisSubscriptionSpec(name string, value any) (redisSubscriptionSpec, bool, error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return redisSubscriptionSpec{}, false, ErrRedisSubscriptionsPlan
	}
	spec := redisSubscriptionSpec{
		name:   name,
		source: "default",
	}
	var enabled bool
	limit := uint64(1 << 20)
	for field, input := range fields {
		switch field {
		case "enabled":
			enabled, ok = input.(bool)
		case "critical":
			spec.critical, ok = input.(bool)
		case "redis_ref":
			var source *string
			source, ok = optionalConfigString(input)
			if source != nil {
				spec.source = *source
			}
		case "max_payload_bytes":
			if input != nil {
				limit, ok = configUnsigned(input)
			}
		case "channels":
			spec.options.Channels, ok = stringsForRedisSubscription(input)
		default:
			ok = false
		}
		if !ok {
			return redisSubscriptionSpec{}, false, ErrRedisSubscriptionsPlan
		}
	}
	if !enabled {
		return redisSubscriptionSpec{}, false, nil
	}
	channels := spec.options.Channels
	if !validNamedStoreName(name) || !validNamedStoreSource(spec.source) || limit < 1 || limit > 16<<20 ||
		len(channels) < 1 || len(channels) > 128 {
		return redisSubscriptionSpec{}, false, ErrRedisSubscriptionsPlan
	}
	seen := make(map[string]struct{}, len(channels))
	for _, channel := range channels {
		if _, exists := seen[channel]; exists || channel == "" || len(channel) > 512 {
			return redisSubscriptionSpec{}, false, ErrRedisSubscriptionsPlan
		}
		seen[channel] = struct{}{}
	}
	spec.options.MaxPayloadBytes = int(limit)
	return spec, true, nil
}

// stringsForRedisSubscription 业务作用：保留声明中的实际频道名称和顺序。
// 参数说明：
// - value：原配置列表。
// 返回：确切的独立字符串列表。形状错误不转换为其它频道。
func stringsForRedisSubscription(value any) ([]string, bool) {
	entries, ok := value.([]any)
	if !ok {
		return nil, false
	}
	channels := make([]string, len(entries))
	for index, entry := range entries {
		name, ok := entry.(string)
		if !ok {
			return nil, false
		}
		channels[index] = name
	}
	return channels, true
}

// Names 业务作用：交付本次启动应由宿主绑定处理器的准确名称。
// 参数说明: 无。
// 返回：按原名排序的独立列表。
func (p *RedisSubscriptionsPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
