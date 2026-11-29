package napp

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"

	"nasa/nadis"
)

const redisSnowflakesConfigPath = "redis.snowflake"

// ErrRedisSnowflakesPlan 表示命名生成器的配置、账本身份或来源声明无效。
var ErrRedisSnowflakesPlan = errors.New("napp: invalid managed Redis snowflake plan")

// RedisSnowflakesPlan 固定启用的生成器及其原非复用账本引用。
type RedisSnowflakesPlan struct {
	declaration any
	specs       []redisSnowflakeSpec
	exists      bool
}

type redisSnowflakeSpec struct {
	name      string
	source    string
	config    nadis.SnowflakeConfig
	namespace nadis.WorkerIDNamespace
}

// RedisSnowflakesPlan 业务作用：从应用启动代冻结启用的生成器和原非复用账本范围。
// 参数说明：
// - ctx：复制首启配置及验证命名计划的共同期限。
// 返回：按名称排序的完整计划；没有启用项时返回空计划，坏声明拒绝整体，解析时不领取编号。
func (s *ConfigSnapshot) RedisSnowflakesPlan(ctx context.Context) (*RedisSnowflakesPlan, error) {
	if ctx == nil {
		return nil, ErrRedisSnowflakesPlan
	}
	declaration, exists, err := s.Lookup(ctx, redisSnowflakesConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &RedisSnowflakesPlan{
		declaration: declaration,
		specs:       make([]redisSnowflakeSpec, 0),
		exists:      exists,
	}
	if !exists {
		return plan, nil
	}
	fields, ok := declaration.(map[string]any)
	if !ok || len(fields) > 64 {
		return nil, ErrRedisSnowflakesPlan
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRedisSnowflakeSpec(name, fields[name])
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

// parseRedisSnowflakeSpec 业务作用：按命名生成器声明选择唯一 Redis 来源和已初始化账本。
// 参数说明：
// - name：配置中的确切资源名称。
// - declaration：启用、原来源、位布局及已批准账本身份的声明对象。
// 返回：固定声明与启用状态；启用却缺少账本或来源不合法时拒绝，停用时仍校验所给字段的形状。
func parseRedisSnowflakeSpec(name string, declaration any) (redisSnowflakeSpec, bool, error) {
	fields, ok := declaration.(map[string]any)
	if !ok {
		return redisSnowflakeSpec{}, false, ErrRedisSnowflakesPlan
	}
	spec := redisSnowflakeSpec{
		name:   name,
		source: "primary",
		config: nadis.DefaultSnowflakeConfig(),
	}
	var enabled, hasNamespace bool
	for field, value := range fields {
		switch field {
		case "enabled":
			enabled, ok = value.(bool)
		case "redis_ref":
			spec.source, ok = value.(string)
		case "config":
			ok = parseSnowflakeLayout(value, &spec.config)
		case "namespace":
			if value != nil {
				spec.namespace, ok = parseSnowflakeNamespace(value)
				hasNamespace = ok
			}
		default:
			ok = false
		}
		if !ok {
			return redisSnowflakeSpec{}, false, ErrRedisSnowflakesPlan
		}
	}
	if enabled && (!hasNamespace || !validNamedStoreSource(name) || !validNamedStoreSource(spec.source)) {
		return redisSnowflakeSpec{}, false, ErrRedisSnowflakesPlan
	}
	if spec.source == "default" {
		// Rust 与 Go 的兼容默认别名共用 primary 权威，避免同一个默认声明误领另一个账本。
		spec.source = "primary"
	}
	return spec, enabled, nil
}

// parseSnowflakeLayout 业务作用：保留缺省纪元与位布局，只把精确整数和文字赋给声明的配置字段。
// 参数说明：
// - value：SnowflakeConfig 的固定配置对象。
// - config：已取得默认值的当前命名计划，未声明字段保持原默认。
// 返回：已声明字段类型均有效时为真；实际位布局和账本一致性由 nadis 在发送领取前复验。
func parseSnowflakeLayout(value any, config *nadis.SnowflakeConfig) bool {
	fields, ok := value.(map[string]any)
	if !ok {
		return false
	}
	for key, value := range fields {
		switch key {
		case "qualifier":
			config.Qualifier, ok = value.(string)
		case "key":
			config.Key, ok = value.(string)
		case "base_time":
			config.BaseTime, ok = configSnowflakeInt64(value)
		case "worker_id_bits", "seq_bits":
			bits, valid := configUnsigned(value)
			ok = valid && bits <= math.MaxUint32
			if key == "worker_id_bits" {
				config.WorkerIDBits = uint(bits)
			} else {
				config.SeqBits = uint(bits)
			}
		}
		if !ok {
			return false
		}
	}
	return true
}

// parseSnowflakeNamespace 业务作用：要求显式提供唯一账本身份及两端编号，防止缺字段隐式授予编号零。
// 参数说明：
// - value：管理方声明的账本身份对象。
// 返回：三项均存在且类型正确时交付原声明；多余字段或缺项拒绝，最终身份由 Redis 脚本确认。
func parseSnowflakeNamespace(value any) (nadis.WorkerIDNamespace, bool) {
	fields, ok := value.(map[string]any)
	if !ok || len(fields) != 3 {
		return nadis.WorkerIDNamespace{}, false
	}
	incarnation, identityOK := fields["incarnation"].(string)
	first, firstOK := configSnowflakeInt64(fields["first_worker_id"])
	last, lastOK := configSnowflakeInt64(fields["last_worker_id"])
	return nadis.WorkerIDNamespace{
		Incarnation:   incarnation,
		FirstWorkerID: first,
		LastWorkerID:  last,
	}, identityOK && firstOK && lastOK
}

// configSnowflakeInt64 业务作用：保留原配置整数，用于与 Redis 账本的精确纪元或编号边界比对。
// 参数说明：
// - value：原配置节点中的数字。
// 返回：能无损转换的有符号整数，否则返回 false。
func configSnowflakeInt64(value any) (int64, bool) {
	switch n := value.(type) {
	case int64:
		return n, true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	}
	return 0, false
}

// Names 业务作用：列出当前计划实际启用的生成器名称，供业务绑定同代资源。
// 参数说明: 无。
// 返回：独立排序列表，不触发 Redis 领取。
func (p *RedisSnowflakesPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
