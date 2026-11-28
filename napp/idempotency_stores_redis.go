package napp

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	idempotency "nasa/naidempotency"
)

const (
	managedIdempotencyInFlightTTL  = 5 * time.Minute
	managedIdempotencyCompletedTTL = 24 * time.Hour
)

type idempotencyRedisScope struct {
	sources Handle[RedisSources]
	name    string
}

// prepareRedis 业务作用：用原应用的已验证 Redis 来源准备命名幂等存储，保留相同来源的真实退出责任。
// 参数说明：
// - ctx：原应用启动、来源复验及交付期限。
// - scope：当前初始化器对原组件的借用权限。
// - ownerName：登记 RedisSources 的确切组件。
// 返回：已核对原客户端与 PING 的存储。无效传输、来源缺失或探测失败时拒绝，不创建或关闭来源。
func (p idempotencyStoreSpec) prepareRedis(ctx context.Context, scope *Scope, ownerName string) (idempotencyStoreBinding, error) {
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return idempotencyStoreBinding{}, err
	}
	var result idempotencyStoreBinding
	err = sources.Use(ctx, func(value RedisSources) error {
		owner, ok := value.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != scope.directory.application {
			// 只有实际由该应用管理的原客户端，才同时具备物理来源和停机排干证据。
			return ErrIdempotencyStorePlan
		}
		name := p.source
		binding, found := owner.options.Sources[name]
		if !found && name == "default" {
			name = "primary"
			binding, found = owner.options.Sources[name]
		}
		if !found {
			return ErrRedisSource
		}
		config := idempotency.RedisConfig{
			InFlightTTL:      managedIdempotencyInFlightTTL,
			CompletedTTL:     managedIdempotencyCompletedTTL,
			MaxOperations:    defaultIdempotencyOperations,
			MaxResponseBytes: idempotency.MaxBodyBytes,
			AllowedHeaders:   managedIdempotencyHeaders[:],
		}
		switch client := binding.Client.(type) {
		case *redis.Client:
			config.Client = client
		case *redis.ClusterClient:
			config.ClusterClient = client
		default:
			return ErrIdempotencyStorePlan
		}
		store, err := idempotency.NewRedisIdempotencyStore(config)
		if err != nil {
			return err
		}
		if err := owner.probe(ctx, binding.Client); err != nil {
			return ErrRedisSourceReadiness
		}
		result = idempotencyStoreBinding{
			store: store,
			redis: &idempotencyRedisScope{
				sources: sources,
				name:    name,
			},
		}
		return nil
	})
	return result, err
}

// use 业务作用：按原名称占用实际 Redis 来源的受管责任，避免幂等调用还在执行时提前释放连接。
// 参数说明：
// - ctx：原幂等操作预算。
// - action：在来源门禁内已经登记的一次同步幂等操作。
// 返回：原操作结果，或在撤权、退役时不执行底层。
func (b *idempotencyRedisScope) use(ctx context.Context, action func() error) error {
	return b.sources.Use(ctx, func(sources RedisSources) error {
		return sources.Use(ctx, b.name, func(redis.Cmdable) error {
			return action()
		})
	})
}
