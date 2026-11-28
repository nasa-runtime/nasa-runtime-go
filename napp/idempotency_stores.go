package napp

import (
	"context"

	idempotency "nasa/naidempotency"
)

// IdempotencyStoresInitializer 是应用持久幂等资源的固定初始化器名称。
const IdempotencyStoresInitializer = "idempotency-stores"

const defaultIdempotencyOperations = 64

var managedIdempotencyHeaders = [...]string{
	"content-type",
	"location",
	"etag",
	"retry-after",
	"cache-control",
	"vary",
}

// ManagedIdempotencyStore 将原命名存储的调用限定在当前应用的实际生命周期内。
type ManagedIdempotencyStore struct {
	gate   *Gate
	handle Handle[idempotencyStoreBinding]
}

type idempotencyStoreBinding struct {
	store idempotency.IdempotencyStore
	redis *idempotencyRedisScope
}

// installIdempotencyStores 业务作用：在应用开放前为每个持久幂等名称完成原来源和模式验证。
// 参数说明：
// - ctx：原应用启动的取消和期限。
// - scope：当前资源登记与依赖读取权限。
// - redisOwner：登记固定 Redis 来源能力的组件。
// - plans：同一启动快照中的启用计划。
// - webDefault：可选的唯一 Web 默认存储名称，须在原应用具备受管授权路由时使用。
// 返回：所有名称准备成功才完成启动阶段，单项失败中止整组，实际连接仍由原组件负责。
func installIdempotencyStores(ctx context.Context, scope *Scope, redisOwner string, plans []idempotencyStoreSpec, webDefault string) error {
	web := scope.directory.preparedWebIdempotency()
	if webDefault != "" && web == nil {
		// 明确启用的 Web 保护不能降级为未设置默认，接流及后端写入前拒绝配置。
		return ErrIdempotencyWebUnavailable
	}
	for _, plan := range plans {
		var binding idempotencyStoreBinding
		var err error
		if plan.driver == "redis" {
			binding, err = plan.prepareRedis(ctx, scope, redisOwner)
		} else {
			binding.store, err = plan.prepareSQL(ctx, scope)
		}
		if err != nil {
			return err
		}
		if err := RegisterInitializerResource(scope, plan.name, binding); err != nil {
			return err
		}
	}
	if webDefault != "" {
		// 先让原存储进入可排干资源目录，再安装默认路由。两者都在应用准备阶段，失败不能开始接单。
		store, err := LookupIdempotencyStore(scope, webDefault)
		if err != nil {
			return err
		}
		return web.Install(store)
	}
	return nil
}

// prepareSQL 业务作用：按确切 SQL 来源和真实驱动准备持久幂等存储，启动时查验原协议表。
// 参数说明：
// - ctx：原应用启动预算。
// - scope：允许借用已经准备的原 SQL 组件。
// 返回：可登记的存储业务接口；缺来源、驱动不同、模式不匹配时拒绝，不隐式迁移或开启后台任务。
func (p idempotencyStoreSpec) prepareSQL(ctx context.Context, scope *Scope) (idempotency.IdempotencyStore, error) {
	handle, err := Lookup[SQLTransactions](scope, p.source, SQLTransactionsResource)
	if err != nil {
		return nil, err
	}
	source, err := BindSQLTransactions(ctx, handle)
	if err != nil {
		return nil, err
	}
	if source.Identity().Name != p.source {
		// 即使应用目录名称匹配，实际事务域不同也会导致幂等占位被写入其它来源。
		return nil, ErrIdempotencyStorePlan
	}
	switch p.driver {
	case "mysql":
		return idempotency.NewMySQLIdempotencyStore(ctx, idempotency.MySQLConfig{
			Source:           source,
			MaxOperations:    defaultIdempotencyOperations,
			MaxResponseBytes: idempotency.MaxBodyBytes,
			AllowedHeaders:   managedIdempotencyHeaders[:],
		})
	case "pgsql":
		return idempotency.NewPostgreSQLIdempotencyStore(ctx, idempotency.PostgreSQLConfig{
			Source:           source,
			MaxOperations:    defaultIdempotencyOperations,
			MaxResponseBytes: idempotency.MaxBodyBytes,
			AllowedHeaders:   managedIdempotencyHeaders[:],
		})
	default:
		return nil, ErrIdempotencyStorePlan
	}
}

// IdempotencyStore 业务作用：从已开放的原应用按确切业务名称选择持久幂等存储。
// 参数说明：
// - name：启动时实际启用的存储名称。
// 返回：固定名称和应用资源门禁的业务句柄，缺失或已停应用拒绝。
func (a *Application) IdempotencyStore(name string) (*ManagedIdempotencyStore, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[idempotencyStoreBinding](a, IdempotencyStoresInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedIdempotencyStore{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupIdempotencyStore 业务作用：为声明幂等依赖的初始化器固定当前应用内真实存储权限。
// 参数说明：
// - scope：本初始化阶段，必须明确依赖 IdempotencyStoresInitializer。
// - name：启动时实际启用的原名称。
// 返回：可在应用开放后使用的业务句柄，依赖或名称不匹配时拒绝。
func LookupIdempotencyStore(scope *Scope, name string) (*ManagedIdempotencyStore, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[idempotencyStoreBinding](scope, IdempotencyStoresInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedIdempotencyStore{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// Begin 业务作用：在应用的真实调用责任内原子取得首次执行资格或观察既有占位。
// 参数说明：
// - ctx：原存储期限，可包含同源事务。
// - key：租户、主体、业务路由和客户端键的组合。
// - fingerprint：独立冻结的请求等价类。
// - lease：本次未使用过的执行令牌。
// 返回：原协议裁决。错误或零裁决都不授予新的业务执行资格。
func (s *ManagedIdempotencyStore) Begin(ctx context.Context, key idempotency.IdempotencyKey,
	fingerprint idempotency.RequestFingerprint, lease idempotency.ExecutionLease) (idempotency.IdempotencyOutcome, error) {
	var result idempotency.IdempotencyOutcome
	err := s.useStore(ctx, func(store idempotency.IdempotencyStore) error {
		var err error
		result, err = store.Begin(ctx, key, fingerprint, lease)
		return err
	})
	return result, err
}

// Complete 业务作用：只有原指纹及租约仍有权时保存已确认的业务结果。
// 参数说明：
// - ctx：原存储期限，可包含同源事务。
// - key：原命名空间。
// - fingerprint：取得本次执行资格的原请求指纹。
// - lease：持有原占位的执行令牌。
// - response：业务明确允许持久重放的有界响应。
// 返回：确认完成时为 true，未持有时为 false。错误不证明业务尚未执行或记录尚未写入。
func (s *ManagedIdempotencyStore) Complete(ctx context.Context, key idempotency.IdempotencyKey,
	fingerprint idempotency.RequestFingerprint, lease idempotency.ExecutionLease, response idempotency.StoredResponse) (bool, error) {
	var result bool
	err := s.useStore(ctx, func(store idempotency.IdempotencyStore) error {
		var err error
		result, err = store.Complete(ctx, key, fingerprint, lease, response)
		return err
	})
	return result, err
}

// Abort 业务作用：确认业务不会迟到执行后，只移除当前调用仍拥有的在途占位。
// 参数说明：
// - ctx：原存储期限，可包含同源事务。
// - key：待释放占位的原命名空间。
// - fingerprint：原请求指纹。
// - lease：当前持有者的执行令牌。
// 返回：原占位确已删除时为 true，已完成、失权或不存在时为 false。关闭或未确认时不自动重试。
func (s *ManagedIdempotencyStore) Abort(ctx context.Context, key idempotency.IdempotencyKey,
	fingerprint idempotency.RequestFingerprint, lease idempotency.ExecutionLease) (bool, error) {
	var result bool
	err := s.useStore(ctx, func(store idempotency.IdempotencyStore) error {
		var err error
		result, err = store.Abort(ctx, key, fingerprint, lease)
		return err
	})
	return result, err
}

// useStore 业务作用：把业务操作、真实后端及同步诊断全部纳入原命名资源排干责任。
// 参数说明：
// - ctx：原调用预算。
// - action：同步执行一次原存储操作。
// 返回：原后端结果；应用启动前、撤权后或资源退役时不调用底层。
func (s *ManagedIdempotencyStore) useStore(ctx context.Context, action func(idempotency.IdempotencyStore) error) error {
	if s == nil || s.gate == nil {
		return ErrClosed
	}
	return s.handle.Use(ctx, func(binding idempotencyStoreBinding) error {
		// 先登记真实资源使用，再在原应用门禁内允许新操作，已接纳请求仍持有清理责任。
		if err := s.gate.Admit(func() error {
			return nil
		}); err != nil {
			return err
		}
		if binding.redis != nil {
			return binding.redis.use(ctx, func() error {
				return action(binding.store)
			})
		}
		return action(binding.store)
	})
}

var _ idempotency.IdempotencyStore = (*ManagedIdempotencyStore)(nil)
