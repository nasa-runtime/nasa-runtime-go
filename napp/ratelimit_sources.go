package napp

import (
	"context"
	"strings"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
)

type redisRateLimitSource struct {
	sources Handle[RedisSources]
	owner   *redisSourcesOwner
	name    string
}

// LookupRedisRateLimitProvider 绑定原应用中明确命名的 Redis 配额来源。
//
// 业务作用：在应用准备期验证依赖和实际来源，跨副本配额不因模糊名称退回其它 Redis。
// 参数说明:
//   - ctx：原组件准备上下文。
//   - scope：声明了原 Redis 组件依赖的准备域。
//   - ownerName：提供 RedisSourcesResource 的原组件名。
//   - sourceName：原组件中已有的确切物理来源名。
//   - options：在该来源上固定的命名空间及故障政策。
//
// 返回：得到原应用借用的共享配额提供方；未声明依赖、来源缺失或配置非法时拒绝。
func LookupRedisRateLimitProvider(ctx context.Context, scope *Scope, ownerName, sourceName string, options RedisRateLimitOptions) (*RedisRateLimitProvider, error) {
	if ctx == nil || !validResourceName(ownerName) || !validResourceName(sourceName) {
		return nil, ErrRateLimitConfig
	}
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return nil, err
	}
	binding := redisRateLimitSource{
		sources: sources,
		name:    strings.Clone(sourceName),
	}
	err = sources.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok {
			return ErrRedisSource
		}
		if _, found := owner.options.Sources[binding.name]; !found {
			return ErrRedisSource
		}
		binding.owner = owner
		return nil
	})
	if err != nil {
		return nil, err
	}
	return newRedisRateLimitProvider(options, binding.eval)
}

// eval 从准备时选定的原应用和物理来源执行一次配额命令。
//
// 业务作用：将 SDK 调用真实退出纳入原来源排干，停止后禁止新配额，即使配置允许后端故障时放行。
// 参数说明:
//   - ctx：本次配额操作原期限。
//   - key：依据配额协议派生的原 Redis 键。
//   - millis：首次打开固定窗口时的正毫秒数。
//
// 返回：已借用来源的真实脚本结果，或先于传输的原应用门禁拒绝。
func (binding redisRateLimitSource) eval(ctx context.Context, key string, millis int64) (any, error) {
	var result any
	var backendErr error
	err := binding.sources.Use(ctx, func(resource RedisSources) error {
		if resource != binding.owner {
			return errRateLimitScope
		}
		return binding.owner.useClient(ctx, binding.name, func(client redis.UniversalClient) error {
			result, backendErr = nadis.EvalOnce(ctx, client, redisRateLimitScript, []string{key}, millis)
			return nil
		})
	})
	if err != nil {
		return nil, errRateLimitScope
	}
	return result, backendErr
}
