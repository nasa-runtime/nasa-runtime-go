package napp

import (
	"context"
	"errors"

	core "nasa/namapper-core"
)

const mapperCacheConfigPath = "mapper_cache"

// MapperCacheInitializer 是依赖应用默认 L2 的初始化器使用的名称。
const MapperCacheInitializer = "mapper-cache"

var ErrMapperCachePlan = errors.New("napp: invalid managed Mapper cache plan")

// MapperCachePlan 固定应用默认 L2 的启用状态及原 Redis 来源。
type MapperCachePlan struct {
	declaration any
	source      string
	exists      bool
	enabled     bool
	parsed      bool
}

// MapperCachePlan 业务作用：从同一启动快照固定默认 L2 的配置，缺省时保留业务显式绑定。
// 参数说明：
// - ctx：读取原配置、校验声明及最终交付的共同预算。
// 返回：可冻结的启动计划；未知字段、错误类型或启用时无效的来源拒绝整体。
func (s *ConfigSnapshot) MapperCachePlan(ctx context.Context) (*MapperCachePlan, error) {
	if ctx == nil {
		return nil, ErrMapperCachePlan
	}
	declaration, exists, err := s.Lookup(ctx, mapperCacheConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &MapperCachePlan{
		declaration: declaration,
		source:      "default",
		exists:      exists,
	}
	if exists {
		fields, ok := declaration.(map[string]any)
		if !ok {
			return nil, ErrMapperCachePlan
		}
		for key, value := range fields {
			switch key {
			case "enabled":
				plan.enabled, ok = value.(bool)
			case "redis_ref":
				var source *string
				source, ok = optionalConfigString(value)
				if source != nil {
					plan.source = *source
				}
			default:
				ok = false
			}
			if !ok {
				return nil, ErrMapperCachePlan
			}
		}
	}
	if plan.enabled && !validNamedStoreSource(plan.source) {
		return nil, ErrMapperCachePlan
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan.parsed = true
	return plan, nil
}

// Initializer 业务作用：把应用默认 L2 的装配放入 Service 或 Batch 的业务启动屏障。
// 参数说明: 无。
// 返回：借用 redis 组件的一次性初始化器；无效计划拒绝。
func (p *MapperCachePlan) Initializer() (Initializer, error) {
	return p.InitializerWithRedisSource("redis")
}

// InitializerWithRedisSource 业务作用：用指定的原 RedisSources 装配默认 L2，保留同一应用的连接关闭顺序。
// 参数说明：
// - owner：原 RedisSources 组件的确切名称。
// 返回：可直接交给 Service 或 Batch 的初始化器。停用时不会取得连接或默认槽。
func (p *MapperCachePlan) InitializerWithRedisSource(owner string) (Initializer, error) {
	if p == nil || !p.parsed || !validNamedStoreSource(owner) {
		return Initializer{}, ErrMapperCachePlan
	}
	source, enabled := p.source, p.enabled
	return Initializer{
		Name: MapperCacheInitializer,
		Kind: OneShotInitializer,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if !enabled {
				return nil
			}
			return installApplicationMapperCache(ctx, scope, owner, source)
		},
	}, nil
}

// installApplicationMapperCache 业务作用：验证原 Redis 字段过期和清理能力，再安装当前应用的进程默认 L2。
// 参数说明：
// - ctx：Redis 探测及启动登记的共同期限。
// - scope：本次初始化器的原登记权限。
// - ownerName：原 RedisSources 所属组件。
// - sourceName：启动固定的逻辑 Redis 来源。
// 返回：实际字段过期探测、清理责任和默认槽均确认后成功；任何失败阻止工作负载启动。
func installApplicationMapperCache(ctx context.Context, scope *Scope, ownerName, sourceName string) error {
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	return sources.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != scope.directory.application {
			// 只接受由本应用排干链持有的 Redis，确保在途回填退出之前连接仍受保护。
			return ErrMapperCachePlan
		}
		_, source, found := owner.resolveSource(sourceName)
		if !found {
			return ErrRedisSource
		}
		// 先证实实际 Hash 字段过期和探针清除，防止未获能力的连接开始承接回填。
		if err := core.AssertRedisMapperHashFieldTTL(ctx, source.Client); err != nil {
			return err
		}
		cache, err := core.NewRedisMapperL2Cache(core.RedisMapperL2CacheConfig{
			Client:        source.Client,
			TTLPolicy:     core.RedisMapperFieldTTLOnly,
			MaxInFlight:   4096,
			MaxFlights:    4096,
			MaxKeyBytes:   core.MaxCacheHashKeyBytes,
			MaxValueBytes: core.MaxCacheCodecBytes,
		})
		if err != nil {
			return err
		}
		var installed *core.MapperCacheOwner
		// 先登记逆序撤销及排干责任，后续初始化失败或取消也不会遗留默认槽。
		if err := RegisterInitializerCleanup(scope, MapperCacheInitializer, func(shutdown context.Context) error {
			if installed == nil {
				return nil
			}
			return installed.Close(shutdown)
		}); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		installed, err = core.InstallDefaultMapperL2Cache(cache)
		return err
	})
}
