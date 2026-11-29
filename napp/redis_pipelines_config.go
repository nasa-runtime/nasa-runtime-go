package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"nasa/nadis"
)

const redisPipelinesConfigPath = "redis_pipelines"

const redisPipelineQueueBudget = 256 << 20

// ErrRedisPipelinesPlan 表示命名微批声明、容量或固定来源无效。
var ErrRedisPipelinesPlan = errors.New("napp: invalid Redis pipeline plan")

// RedisPipelinesPlan 固定应用原配置中的命名 Redis 微批及队列参数预算。
type RedisPipelinesPlan struct {
	declaration any
	specs       []redisPipelineSpec
	exists      bool
}

type redisPipelineSpec struct {
	name     string
	source   string
	config   nadis.MicroBatchCfg
	critical bool
}

// RedisPipelinesPlan 业务作用：从启动配置中按确切名称冻结微批，并限制全部启用队列的参数预算。
// 参数说明：
// - ctx：复制启动声明与完成校验的共同期限。
// 返回：命名计划。形状、派生计划总数、命令限额或队列参数总预算无效时拒绝。
func (s *ConfigSnapshot) RedisPipelinesPlan(ctx context.Context) (*RedisPipelinesPlan, error) {
	if ctx == nil {
		return nil, ErrRedisPipelinesPlan
	}
	node, exists, err := s.Lookup(ctx, redisPipelinesConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &RedisPipelinesPlan{
		declaration: node,
		exists:      exists,
		specs:       make([]redisPipelineSpec, 0),
	}
	fields := map[string]any(nil)
	if exists {
		var ok bool
		fields, ok = node.(map[string]any)
		if !ok {
			return nil, ErrRedisPipelinesPlan
		}
	}
	count, err := redisDerivedDeclarationCount(ctx, s, redisPipelinesConfigPath, len(fields))
	if err != nil {
		return nil, err
	}
	if count > 64 {
		return nil, ErrRedisPipelinesPlan
	}
	var budget uint64
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRedisPipelineSpec(name, fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			// 单队列的最坏参数字节随额度一起冻结，禁止多个名称累加出无界接纳容量。
			budget += uint64(spec.config.QueueCapacity) * uint64(spec.config.MaxCommandBytes)
			if budget > redisPipelineQueueBudget {
				return nil, ErrRedisPipelinesPlan
			}
			plan.specs = append(plan.specs, spec)
		}
	}
	return plan, ctx.Err()
}

// redisDerivedDeclarationCount 业务作用：对共享 Redis 许可的命名出站与消费计划施加统一目录上限。
// 参数说明：
// - ctx：当前启动配置读取范围。
// - snapshot：启用计划应来自的同一配置快照。
// - selected：已经读出的固定声明段名称。
// - count：该段原始声明数，包含停用项。
// 返回：三类声明的总数，格式不正确或快照不可用时拒绝。
func redisDerivedDeclarationCount(ctx context.Context, snapshot *ConfigSnapshot, selected string, count int) (int, error) {
	total := count
	for _, path := range []string{redisStreamsConfigPath, redisProxiesConfigPath, redisPipelinesConfigPath} {
		if path == selected {
			continue
		}
		config, exists, err := snapshot.Lookup(ctx, path)
		if err != nil {
			return 0, err
		}
		if exists {
			fields, ok := config.(map[string]any)
			if !ok {
				return 0, ErrRedisPipelinesPlan
			}
			total += len(fields)
		}
	}
	return total, nil
}

// parseRedisPipelineSpec 业务作用：校验单个 Redis 微批所有权、窗口、条数与参数字节的固定边界。
// 参数说明：
// - name：业务获得的确切资源名称。
// - node：配置中的原声明，停用项也验证字段形状。
// 返回：启用时返回可启动的有限配置。停用项不占队列字节预算。
func parseRedisPipelineSpec(name string, node any) (redisPipelineSpec, bool, error) {
	fields, ok := node.(map[string]any)
	if !ok {
		return redisPipelineSpec{}, false, ErrRedisPipelinesPlan
	}
	spec := redisPipelineSpec{
		name:   name,
		source: "default",
	}
	var enabled bool
	numbers := map[string]uint64{
		"window_ms":         1,
		"max_batch":         1000,
		"queue_capacity":    4096,
		"max_command_bytes": 0,
		"max_batch_bytes":   0,
	}
	for field, value := range fields {
		switch field {
		case "enabled":
			enabled, ok = value.(bool)
		case "critical":
			spec.critical, ok = value.(bool)
		case "redis_ref":
			var source *string
			source, ok = optionalConfigString(value)
			if source != nil {
				spec.source = *source
			}
		default:
			_, ok = numbers[field]
			if ok && value != nil {
				numbers[field], ok = configUnsigned(value)
			}
		}
		if !ok {
			return redisPipelineSpec{}, false, ErrRedisPipelinesPlan
		}
	}
	if !enabled {
		return redisPipelineSpec{}, false, nil
	}
	if !validNamedStoreName(name) || !validNamedStoreSource(spec.source) ||
		numbers["window_ms"] > 60_000 || numbers["max_batch"] < 1 || numbers["max_batch"] > 65536 ||
		numbers["queue_capacity"] < 1 || numbers["queue_capacity"] > 65536 ||
		numbers["max_command_bytes"] < 1 || numbers["max_command_bytes"] > 16<<20 ||
		numbers["max_batch_bytes"] < 1 || numbers["max_batch_bytes"] > 64<<20 {
		return redisPipelineSpec{}, false, ErrRedisPipelinesPlan
	}
	spec.config = nadis.MicroBatchCfg{
		Window:          time.Duration(numbers["window_ms"]) * time.Millisecond,
		MaxBatch:        int(numbers["max_batch"]),
		QueueCapacity:   int(numbers["queue_capacity"]),
		MaxCommandBytes: int(numbers["max_command_bytes"]),
		MaxBatchBytes:   int(numbers["max_batch_bytes"]),
	}
	return spec, true, nil
}

// Names 业务作用：列出本代可绑定的确切微批名称。
// 参数说明：无。
// 返回：与计划存储独立的排序列表。
func (p *RedisPipelinesPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}
