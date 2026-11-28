package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
)

const idempotencyStoresConfigPath = "idempotency_stores"

// ErrIdempotencyStorePlan 表示命名幂等存储的声明、来源或驱动不符合应用合同。
var ErrIdempotencyStorePlan = errors.New("napp: invalid named idempotency store plan")

// IdempotencyStoresPlan 固定启动时的命名持久幂等存储及其原来源。
type IdempotencyStoresPlan struct {
	specs       []idempotencyStoreSpec
	declaration any
	exists      bool
	webDefault  string
}

type idempotencyStoreSpec struct {
	name   string
	driver string
	source string
}

// IdempotencyStoresPlan 业务作用：从同一启动快照验证原命名持久幂等存储目录。
// 参数说明：
// - ctx：复制和核对全部启用项的预算。
// 返回：按名称排序的准备计划。缺失段表示空，结构或任一启用项非法时拒绝整批。
func (s *ConfigSnapshot) IdempotencyStoresPlan(ctx context.Context) (*IdempotencyStoresPlan, error) {
	if ctx == nil {
		return nil, ErrIdempotencyStorePlan
	}
	declaration, exists, err := s.Lookup(ctx, idempotencyStoresConfigPath)
	if err != nil {
		return nil, err
	}
	specs := make([]idempotencyStoreSpec, 0)
	var webDefault string
	if exists {
		fields, ok := declaration.(map[string]any)
		if !ok || len(fields) > 64 {
			return nil, ErrIdempotencyStorePlan
		}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			declaration, ok := parseNamedStoreFields(fields[name])
			if !ok {
				return nil, ErrIdempotencyStorePlan
			}
			if !declaration.enabled {
				continue
			}
			if !validNamedStoreName(name) || !validNamedStoreSource(declaration.source) ||
				declaration.driver != "mysql" && declaration.driver != "pgsql" && declaration.driver != "redis" {
				return nil, ErrIdempotencyStorePlan
			}
			if declaration.webDefault {
				if webDefault != "" {
					// 两个源不能共享同一默认入口，避免依赖名称顺序静默选择持久身份。
					return nil, ErrIdempotencyStorePlan
				}
				webDefault = name
			}
			specs = append(specs, idempotencyStoreSpec{
				name:   name,
				driver: declaration.driver,
				source: declaration.source,
			})
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &IdempotencyStoresPlan{
		specs:       specs,
		declaration: declaration,
		exists:      exists,
		webDefault:  webDefault,
	}, nil
}

// Names 业务作用：列出计划实际启用的命名幂等存储，便于宿主绑定指定业务域。
// 参数说明: 无。
// 返回：按名称排序的独立副本。
func (p *IdempotencyStoresPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}

// Initializer 业务作用：把原来源验证、持久合同准备和名称发布交给应用启动屏障。
// 参数说明: 无。
// 返回：可用于 Service 或有限 Batch 的固定初始化器；未准备或无效计划拒绝。
func (p *IdempotencyStoresPlan) Initializer() (Initializer, error) {
	return p.InitializerWithRedisSource("redis")
}

// InitializerWithRedisSource 业务作用：显式选择装配 Redis 幂等存储时借用的原组件。
// 参数说明：
// - owner：登记 RedisSources 的确切应用组件名称。
// 返回：固定初始化器。组件名称或计划非法时拒绝；SQL 存储继续按各自计划绑定。
func (p *IdempotencyStoresPlan) InitializerWithRedisSource(owner string) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) {
		return Initializer{}, ErrIdempotencyStorePlan
	}
	specs := slices.Clone(p.specs)
	webDefault := p.webDefault
	return Initializer{
		Name: IdempotencyStoresInitializer,
		Kind: OneShotInitializer,
		Initialize: func(ctx context.Context, scope *Scope) error {
			return installIdempotencyStores(ctx, scope, owner, specs, webDefault)
		},
	}, nil
}
