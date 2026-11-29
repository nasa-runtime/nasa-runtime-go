package napp

import (
	"context"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
)

// RedisSnowflakesInitializer 是应用命名 Snowflake 生成器的初始化器身份。
const RedisSnowflakesInitializer = "redis-snowflakes"

const redisSnowflakeAllocationTimeout = 5 * time.Second

// ManagedRedisSnowflake 是固定于当前应用和原编号的业务发号句柄。
type ManagedRedisSnowflake struct {
	gate   *Gate
	handle Handle[*nadis.ManagedSnowflake]
}

// Initializer 业务作用：在 Service 或 Batch 的业务启动屏障装配现有账本上的生成器。
// 参数说明: 无。
// 返回：借用 redis 组件的一次性初始化器，停用计划不访问来源。
func (p *RedisSnowflakesPlan) Initializer() (Initializer, error) {
	return p.InitializerWithRedisSource("redis")
}

// InitializerWithRedisSource 业务作用：按启动冻结的计划领取编号，由本应用持有全部本地发号责任。
// 参数说明：
// - owner：提供已经准备的 RedisSources 的原应用组件名称。
// 返回：来源名称及计划合法时交付初始化器；实际领取须在原应用准备阶段完成。
func (p *RedisSnowflakesPlan) InitializerWithRedisSource(owner string) (Initializer, error) {
	if p == nil || p.specs == nil || !validNamedStoreSource(owner) {
		return Initializer{}, ErrRedisSnowflakesPlan
	}
	specs := slices.Clone(p.specs)
	return Initializer{
		Name: RedisSnowflakesInitializer,
		Kind: OneShotInitializer,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			return installRedisSnowflakes(ctx, scope, owner, specs)
		},
	}, nil
}

// installRedisSnowflakes 业务作用：从本应用拥有的准确 Redis 账本永久取得编号，部分失败时撤销已经建立的本地发号入口。
// 参数说明：
// - ctx：原启动预算，单次领取最多五秒。
// - scope：当前应用唯一初始化器的资源和清理登记权限。
// - ownerName：RedisSources 的原组件名。
// - specs：按名称冻结的启用项。
// 返回：所有启用资源已登记时成功；来源或领取错误阻断启动，已取得或结果未知的编号仍由原账本保留。
func installRedisSnowflakes(ctx context.Context, scope *Scope, ownerName string, specs []redisSnowflakeSpec) error {
	sources, err := Lookup[RedisSources](scope, ownerName, RedisSourcesResource)
	if err != nil {
		return err
	}
	generators := make([]*nadis.ManagedSnowflake, 0, len(specs))
	// 先取得关闭责任再发送领取，后序失败时关闭本地句柄，禁止归还永久消耗的编号。
	if err := RegisterInitializerCleanup(scope, RedisSnowflakesInitializer, func(context.Context) error {
		for _, generator := range generators {
			generator.Close()
		}
		return nil
	}); err != nil {
		return err
	}
	return sources.Use(ctx, func(resource RedisSources) error {
		owner, ok := resource.(*redisSourcesOwner)
		if !ok || owner == nil || owner.application.Load() != scope.directory.application {
			// 只使用本应用实际准备的来源，禁止将同名代理当作权威账本。
			return ErrRedisSnowflakesPlan
		}
		for _, spec := range specs {
			if err := ctx.Err(); err != nil {
				return err
			}
			generator, err := spec.allocate(ctx, owner)
			if err != nil {
				return err
			}
			// 原编号确认后先移交撤销责任，发布失败也不会留下能在本轮生命周期之外发号的入口。
			generators = append(generators, generator)
			if err := RegisterInitializerResource(scope, spec.name, generator); err != nil {
				return err
			}
		}
		return nil
	})
}

// allocate 业务作用：从原来源发出一次经账本身份、范围和重试边界验证的领取请求。
// 参数说明：
// - ctx：应用启动的实际取消和期限。
// - owner：持有原客户端的 RedisSources 组件。
// 返回：已确认编号对应的本地生成器；缺失来源、账本拒绝、未知结果或客户端不满足命令边界时失败。
func (s redisSnowflakeSpec) allocate(ctx context.Context, owner *redisSourcesOwner) (*nadis.ManagedSnowflake, error) {
	_, source, found := owner.resolveSource(s.source)
	if !found && s.source == "primary" {
		_, source, found = owner.resolveSource("default")
	}
	if !found {
		return nil, ErrRedisSource
	}
	client, ok := source.Client.(*redis.Client)
	if !ok {
		// 现有账本协议依赖具备一次写入边界的单节点客户端，不能换用会自动跨节点重试的来源。
		return nil, nadis.ErrWorkerNamespaceClient
	}
	allocation, cancel := context.WithTimeout(ctx, redisSnowflakeAllocationTimeout)
	defer cancel()
	// 运行期只允许按原账本身份领取，缺失时由底层拒绝，永远不调用管理初始化。
	return s.namespace.AllocateManaged(allocation, client, s.config, nadis.DefaultSnowflakeLimits())
}

// RedisSnowflake 业务作用：按确切名称取得本应用当前已开放的生成器。
// 参数说明：
// - name：启动代实际启用的生成器名称。
// 返回：封装原发号能力和应用准入的句柄；未接流、已经停止或名称缺失时拒绝。
func (a *Application) RedisSnowflake(name string) (*ManagedRedisSnowflake, error) {
	if !validNamedStoreSource(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[*nadis.ManagedSnowflake](a, RedisSnowflakesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisSnowflake{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupRedisSnowflake 业务作用：将同一应用的原发号能力绑定到声明依赖的 Service 或 Batch 初始化器。
// 参数说明：
// - scope：允许访问该初始化器资源的原应用阶段。
// - name：启动计划的确切资源名称。
// 返回：固定同代句柄，只有业务开放后才能生成 ID，缺少依赖或资源时返回原错误。
func LookupRedisSnowflake(scope *Scope, name string) (*ManagedRedisSnowflake, error) {
	if !validNamedStoreSource(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[*nadis.ManagedSnowflake](scope, RedisSnowflakesInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedRedisSnowflake{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// Generate 业务作用：使用原应用已确认且永久消耗的 workerId 生成一个本地 ID。
// 参数说明：
// - ctx：取得本次原应用发号资格的取消范围。
// 返回：单个 ID 或准入、时间及布局错误，不访问 Redis。
func (s *ManagedRedisSnowflake) Generate(ctx context.Context) (int64, error) {
	var id int64
	err := s.use(ctx, func(generator *nadis.ManagedSnowflake) error {
		var err error
		id, err = generator.Generate()
		return err
	})
	return id, err
}

// GenerateN 业务作用：在原应用准入内从同一生成器取得一批不重复的本地 ID。
// 参数说明：
// - ctx：取得当前发号资格的取消范围。
// - count：本批期望数量，受原生成器固定容量约束。
// 返回：完整 ID 批次或原错误，不交付部分批次，不访问 Redis。
func (s *ManagedRedisSnowflake) GenerateN(ctx context.Context, count int) ([]int64, error) {
	var ids []int64
	err := s.use(ctx, func(generator *nadis.ManagedSnowflake) error {
		var err error
		ids, err = generator.GenerateN(count)
		return err
	})
	return ids, err
}

// WorkerID 业务作用：读取当前句柄历史上已永久消耗的编号，可在应用关闭后用于观测。
// 参数说明: 无。
// 返回：本代原编号，空句柄返回 -1；该值不表示仍能发号或编号可以重新分配。
func (s *ManagedRedisSnowflake) WorkerID() int64 {
	if s == nil || s.handle.value == nil {
		return -1
	}
	return s.handle.value.WorkerID()
}

// use 业务作用：让发号同步占用原应用的资源借用，停机等待已经取得资格的发号实际结束。
// 参数说明：
// - ctx：当前原应用借用预算。
// - action：使用原生成器完成本次发号的同步正文。
// 返回：原结果；应用尚未开放或已撤销准入时拒绝进入正文。
func (s *ManagedRedisSnowflake) use(ctx context.Context, action func(*nadis.ManagedSnowflake) error) error {
	if s == nil || s.gate == nil || !s.gate.Ready() {
		return ErrClosed
	}
	return s.handle.Use(ctx, func(generator *nadis.ManagedSnowflake) error {
		if !s.gate.Ready() {
			// 获得资源后再次确认业务准入，避免启动阶段或与停止竞争的旧句柄越过门禁。
			return ErrClosed
		}
		return action(generator)
	})
}
