package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"nasa/nadis"
)

const (
	redisStreamsConfigPath = "redis_streams"
	redisProxiesConfigPath = "redis_proxies"
)

// ErrRedisStreamsPlan 表示命名 Stream 的声明、处理器或来源无效。
var ErrRedisStreamsPlan = errors.New("napp: invalid Redis Stream plan")

// RedisStreamsPlan 固定应用命名 Stream 的读取方式、开始位置与确认策略。
type RedisStreamsPlan struct {
	declaration any
	exists      bool
	specs       []redisStreamSpec
	proxyGroups []redisGroupDeclaration
}

type redisStreamSpec struct {
	name     string
	group    redisGroupDeclaration
	config   nadis.StreamSubscribeConfig
	critical bool
}

type redisGroupDeclaration struct {
	source string
	stream string
	group  string
}

// RedisStreamsPlan 业务作用：从同一启动快照读取确切的普通 Stream 消费配置和占用相邻协议域的声明。
// 参数说明：
// - ctx：整个固定声明读取和验证预算。
// 返回：可冻结给 Service 的命名配置。形状、派生目录容量、消费身份或有限正文参数异常时拒绝。
func (s *ConfigSnapshot) RedisStreamsPlan(ctx context.Context) (*RedisStreamsPlan, error) {
	if ctx == nil {
		return nil, ErrRedisStreamsPlan
	}
	node, exists, err := s.Lookup(ctx, redisStreamsConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &RedisStreamsPlan{
		declaration: node,
		exists:      exists,
		specs:       make([]redisStreamSpec, 0),
	}
	if !exists {
		return plan, nil
	}
	fields, ok := node.(map[string]any)
	if !ok {
		return nil, ErrRedisStreamsPlan
	}
	count, err := redisDerivedDeclarationCount(ctx, s, redisStreamsConfigPath, len(fields))
	if errors.Is(err, ErrRedisPipelinesPlan) || count > 64 {
		return nil, ErrRedisStreamsPlan
	}
	if err != nil {
		return nil, err
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRedisStreamSpec(name, fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			plan.specs = append(plan.specs, spec)
		}
	}
	if len(plan.specs) != 0 {
		plan.proxyGroups, err = declaredRedisProxyGroups(ctx, s)
		if err != nil {
			return nil, err
		}
	}
	return plan, ctx.Err()
}

// parseRedisStreamSpec 业务作用：将单个启用声明固定到确切 Stream、读取和确认模式。
// 参数说明：
// - name：应用中的确切计划名称。
// - node：原声明，停用项仍须使用已知字段及合法形状。
// 返回：启用时交付有界配置，停用时不创建读取责任。
func parseRedisStreamSpec(name string, node any) (redisStreamSpec, bool, error) {
	fields, ok := node.(map[string]any)
	if !ok {
		return redisStreamSpec{}, false, ErrRedisStreamsPlan
	}
	spec := redisStreamSpec{
		name: name,
		group: redisGroupDeclaration{
			source: "default",
		},
		config: nadis.DefaultStreamSubscribeConfig(),
	}
	var enabled bool
	if raw, exists := fields["enabled"]; exists {
		enabled, ok = raw.(bool)
		if !ok {
			return redisStreamSpec{}, false, ErrRedisStreamsPlan
		}
	}
	for field, value := range fields {
		switch field {
		case "enabled":
		case "critical":
			spec.critical, ok = value.(bool)
		case "redis_ref", "stream":
			var text *string
			text, ok = optionalConfigString(value)
			if text != nil && field == "redis_ref" {
				spec.group.source = *text
			}
			if text != nil && field == "stream" {
				spec.group.stream = *text
			}
		case "config":
			spec.config, ok = parseRedisStreamConsumption(value, enabled)
		default:
			ok = false
		}
		if !ok {
			return redisStreamSpec{}, false, ErrRedisStreamsPlan
		}
	}
	if !enabled {
		return redisStreamSpec{}, false, nil
	}
	if !validNamedStoreName(name) || !validNamedStoreSource(spec.group.source) ||
		spec.config.HandlerTimeout == 0 || spec.config.Validate(spec.group.stream) != nil {
		return redisStreamSpec{}, false, ErrRedisStreamsPlan
	}
	spec.group.group = spec.config.Group
	return spec, true, nil
}

// parseRedisStreamConsumption 业务作用：读取普通 Stream 的固定消费参数，停用计划不创建时间或容量责任。
// 参数说明：
// - node：配置中可选的消费参数对象。
// - enabled：是否需要验证启用后能兑现的时间和数量上界。
// 返回：按照默认值补齐的消费配置；未知键、错误类型及启用时无效容量返回 false。
func parseRedisStreamConsumption(node any, enabled bool) (nadis.StreamSubscribeConfig, bool) {
	config := nadis.DefaultStreamSubscribeConfig()
	fields, ok := node.(map[string]any)
	if !ok {
		return config, false
	}
	const maxMillis = uint64((365 * 24 * time.Hour) / time.Millisecond)
	for key, value := range fields {
		switch key {
		case "mode":
			if !parseRedisStreamMode(value, &config, enabled) {
				return config, false
			}
		case "ack_policy":
			policy, ok := value.(string)
			if !ok || policy != string(nadis.StreamAckAuto) && policy != string(nadis.StreamAckOnSuccess) {
				return config, false
			}
			config.AckPolicy = nadis.StreamAckPolicy(policy)
		case "batch_size", "block_ms", "idle_sleep_ms", "handler_timeout_ms":
			v, ok := configUnsigned(value)
			if !ok {
				return config, false
			}
			if !enabled {
				continue
			}
			if key == "batch_size" {
				if v < 1 || v > 10000 {
					return config, false
				}
				config.BatchSize = int(v)
				continue
			}
			if v > maxMillis {
				return config, false
			}
			d := time.Duration(v) * time.Millisecond
			switch key {
			case "block_ms":
				config.Block = d
			case "idle_sleep_ms":
				config.IdleSleep = d
			case "handler_timeout_ms":
				config.HandlerTimeout = d
			}
		default:
			return config, false
		}
	}
	return config, true
}

// parseRedisStreamMode 业务作用：区分广播游标与消费组读取身份，避免把广播起点用于建组。
// 参数说明：
// - node：包含唯一 broadcast 或 group 变体的声明。
// - config：已持有默认值的目标配置。
// - enabled：是否必须提供实际消费组和消费者身份。
// 返回：识别完整变体时更新配置，格式未知或缺少身份字段时返回 false。
func parseRedisStreamMode(node any, config *nadis.StreamSubscribeConfig, enabled bool) bool {
	mode, ok := node.(map[string]any)
	if !ok || len(mode) != 1 {
		return false
	}
	if value, exists := mode["broadcast"]; exists {
		fields, ok := value.(map[string]any)
		if !ok {
			return false
		}
		switch start := fields["start"].(type) {
		case string:
			if start == "now" || start == "beginning" {
				config.BroadcastStart = nadis.StreamStart(start)
				return true
			}
		case map[string]any:
			if id, ok := start["after"].(string); ok && len(start) == 1 {
				config.BroadcastStart = nadis.StreamStartAfter
				config.AfterID = id
				return true
			}
		}
		return false
	}
	fields, ok := mode["group"].(map[string]any)
	if !ok {
		return false
	}
	group, goodGroup := fields["group"].(string)
	consumer, goodConsumer := fields["consumer"].(string)
	start, goodStart := fields["start"].(string)
	if !goodGroup || !goodConsumer || !goodStart || start != "new" && start != "history" ||
		enabled && (group == "" || consumer == "") {
		return false
	}
	config.Group = group
	config.Consumer = consumer
	config.GroupStart = nadis.StreamGroupStart(start)
	return true
}

// declaredRedisProxyGroups 业务作用：记录同一快照中启用的 Proxy 组身份，供实际来源解析后与普通 Stream 排除冲突。
// 参数说明：
// - ctx：读取原固定配置的期限。
// - snapshot：原启动配置。
// 返回：可用于确切来源匹配的 Proxy 声明，错误形状不能分配消费权限。
func declaredRedisProxyGroups(ctx context.Context, snapshot *ConfigSnapshot) ([]redisGroupDeclaration, error) {
	node, exists, err := snapshot.Lookup(ctx, redisProxiesConfigPath)
	if err != nil || !exists {
		return nil, err
	}
	fields, ok := node.(map[string]any)
	if !ok {
		return nil, ErrRedisStreamsPlan
	}
	var groups []redisGroupDeclaration
	for _, value := range fields {
		item, ok := value.(map[string]any)
		if !ok {
			return nil, ErrRedisStreamsPlan
		}
		raw, ok := item["enabled"]
		if !ok {
			continue
		}
		enabled, ok := raw.(bool)
		if !ok {
			return nil, ErrRedisStreamsPlan
		}
		if !enabled {
			continue
		}
		stream, streamOK := item["stream"].(string)
		group, groupOK := item["group"].(string)
		ref, refOK := optionalConfigString(item["redis_ref"])
		if !streamOK || stream == "" || !groupOK || group == "" || !refOK {
			return nil, ErrRedisStreamsPlan
		}
		source := "default"
		if ref != nil {
			source = *ref
		}
		groups = append(groups, redisGroupDeclaration{
			source: source,
			stream: stream,
			group:  group,
		})
	}
	return groups, nil
}

// Names 业务作用：交付本启动计划启用的确切 Stream 名称进行处理器绑定。
// 参数说明：无。
// 返回：不修改原计划的有序名称列表。
func (p *RedisStreamsPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
