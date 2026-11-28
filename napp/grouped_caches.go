package napp

import (
	"context"
	"errors"
	"slices"

	"github.com/redis/go-redis/v9"
	"nasa/cacheable"
)

// GroupedCachesInitializer 是命名分组缓存的固定初始化器身份。
const GroupedCachesInitializer = "grouped-caches"

type groupedCacheBinding struct {
	cache   *cacheable.GroupedCache
	sources Handle[RedisSources]
	source  string
}

// ManagedGroupedCache 固定一个应用中的缓存和原 Redis 来源，提供仅限业务的接口。
type ManagedGroupedCache struct {
	handle Handle[groupedCacheBinding]
}

// Initializer 业务作用：将确切来源及字段过期准备交给应用的共同启动屏障。
// 参数说明: 无。
// 返回：默认借用 redis 组件的单次初始化器，适用于 Service 和 Batch。
func (p *GroupedCachesPlan) Initializer() (Initializer, error) {
	return p.InitializerWithRedisSource("redis")
}

// InitializerWithRedisSource 业务作用：从宿主指定的 Redis 来源组件装配和冻结缓存。
// 参数说明：
// - owner：原 RedisSources 所属组件的确切名称。
// 返回：全部启用项会在接流前登记的单次初始化器。缺失或非法计划返回错误。
func (p *GroupedCachesPlan) InitializerWithRedisSource(owner string) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) {
		return Initializer{}, ErrGroupedCachePlan
	}
	specs := slices.Clone(p.specs)
	return Initializer{
		Name: GroupedCachesInitializer,
		Kind: OneShotInitializer,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			sources, err := Lookup[RedisSources](scope, owner, RedisSourcesResource)
			if err != nil {
				return err
			}
			return sources.Use(ctx, func(resource RedisSources) error {
				redisOwner, ok := resource.(*redisSourcesOwner)
				if !ok || redisOwner == nil || redisOwner.application.Load() != scope.directory.application {
					// 只接受原应用实际管理的 Redis 连接，确保启动和业务复用同一来源及排干屏障。
					return ErrGroupedCachePlan
				}
				for _, spec := range specs {
					if err := spec.install(ctx, scope, sources, redisOwner); err != nil {
						return err
					}
				}
				return nil
			})
		},
	}, nil
}

// install 业务作用：验证固定命名来源的过期能力，安装直接关联并在同一启动阶段交付缓存。
// 参数说明：
// - ctx：实际 Redis 探测与登记共用的启动期限。
// - scope：本次缓存名称登记权限。
// - sources：应用持有的原 Redis 来源借用入口。
// - owner：本应用实际拥有连接和关闭责任的 Redis 来源。
// 返回：Redis 能力及原关联全部固定时成功；来源缺失、探测失败或登记拒绝将阻止应用接流。
func (spec groupedCacheSpec) install(ctx context.Context, scope *Scope, sources Handle[RedisSources], owner *redisSourcesOwner) error {
	name, source, found := owner.resolveSource(spec.source)
	if !found {
		return ErrRedisSource
	}
	// 确认实际字段过期后才开放入口，避免在正 TTL 配置下留下永久缓存。
	cache, err := cacheable.PrepareGroupedCache(ctx, source.Client, int64(spec.ttl))
	if err != nil {
		return err
	}
	for group, targets := range spec.refs {
		cache.RegisterClearRef(group, targets...)
	}
	return RegisterInitializerResource(scope, spec.name, groupedCacheBinding{
		cache:   cache,
		sources: sources,
		source:  name,
	})
}

// GroupedCache 业务作用：按确切名称取得原应用的分组缓存，不暴露 Redis 连接或可变失效关系。
// 参数说明：
// - name：启动时启用的命名缓存。
// 返回：原应用范围的业务句柄。启动前、名称缺失或停止后拒绝。
func (a *Application) GroupedCache(name string) (*ManagedGroupedCache, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[groupedCacheBinding](a, GroupedCachesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedGroupedCache{handle: handle}, nil
}

// LookupGroupedCache 业务作用：为声明依赖的下游初始化器绑定启动代的缓存句柄。
// 参数说明：
// - scope：当前阶段权限，需声明 GroupedCachesInitializer。
// - name：同一应用启用的准确缓存名。
// 返回：原缓存句柄。只能在应用开启后开始业务；阶段、名称、类型或依赖错误时拒绝。
func LookupGroupedCache(scope *Scope, name string) (*ManagedGroupedCache, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[groupedCacheBinding](scope, GroupedCachesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedGroupedCache{handle: handle}, nil
}

// GetOrLoad 业务作用：从指定 Redis Hash 字段复用缓存，缺失时执行既有合并回源与回填策略。
// 参数说明：
// - ctx：原回源和命令预算。
// - group：完整 Redis Hash 键。
// - field：组内准确字段。
// - loader：成功时交付待缓存的确切编码字节，回源必须同步完成；相同键的回源语义须一致。
// 返回：本次独占的缓存或回源字节。回源错误传播，Redis 缓存错误按底层缓存策略降级。
func (c *ManagedGroupedCache) GetOrLoad(ctx context.Context, group, field string, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	if loader == nil {
		return nil, ErrGroupedCachePlan
	}
	var data []byte
	err := c.use(ctx, func(cache *cacheable.GroupedCache) error {
		value, err := cache.GetOrLoad(ctx, group, field, loader)
		if err == nil {
			data = slices.Clone(value)
		}
		return err
	})
	return data, err
}

// InvalidateField 业务作用：只让原缓存中的指定字段失效，保留组内其它字段及关联组。
// 参数说明：
// - ctx：实际删除命令预算。
// - group：原 Redis Hash 键。
// - field：要删除的原字段。
// 返回：Redis 确认删除或字段缺席时成功。已经开始的 loader 仍可能随后回填。
func (c *ManagedGroupedCache) InvalidateField(ctx context.Context, group, field string) error {
	return c.use(ctx, func(cache *cacheable.GroupedCache) error {
		return cache.InvalidateField(ctx, group, field)
	})
}

// InvalidateGroup 业务作用：使原组及启动期声明的直接关联组失效。
// 参数说明：
// - ctx：实际删除命令预算。
// - group：原 Redis Hash 键及失效关系的来源。
// 返回：原 Redis 删除确认或错误，不递归传播关联，当前 loader 仍可回填。
func (c *ManagedGroupedCache) InvalidateGroup(ctx context.Context, group string) error {
	return c.use(ctx, func(cache *cacheable.GroupedCache) error {
		return cache.InvalidateGroup(ctx, group)
	})
}

// use 业务作用：在命名资源及原 Redis 来源共同许可期间运行完整缓存业务。
// 参数说明：
// - ctx：借用及后续缓存操作期限。
// - action：必须实际完成所有 I/O 和回源的同步业务回调。
// 返回：原结果。收回应用准入后拒绝新请求，已接管加载或命令完成前继续固定原 Redis 连接。
func (c *ManagedGroupedCache) use(ctx context.Context, action func(*cacheable.GroupedCache) error) error {
	if c == nil {
		return cacheable.ErrGroupedCacheClosed
	}
	err := c.handle.Use(ctx, func(binding groupedCacheBinding) error {
		return binding.sources.Use(ctx, func(sources RedisSources) error {
			// 通过原组件门禁登记实际借用，读取或回源仍在执行时 Redis 物理连接不得关闭。
			return sources.Use(ctx, binding.source, func(redis.Cmdable) error {
				return action(binding.cache)
			})
		})
	})
	if errors.Is(err, ErrClosed) {
		return cacheable.ErrGroupedCacheClosed
	}
	return err
}
