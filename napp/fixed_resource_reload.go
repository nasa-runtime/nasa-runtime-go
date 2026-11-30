package napp

import (
	"context"
	"crypto/sha256"
	"sort"
	"unicode/utf8"

	"nasa/naml"
)

type fixedResourceReloadGuard struct {
	path        string
	fields      []string
	declaration any
	exists      bool
	materials   []fixedResourceCredential
	digest      func(context.Context, *ConfigSnapshot, string) ([sha256.Size]byte, bool, error)
	unavailable error
}

type fixedResourceCredential struct {
	id     string
	digest [sha256.Size]byte
}

// freezeFileRequestStartupResources 业务作用：在首轮请求准备前提取已有资源的固定比较门禁，避免将原快照所有权交给重载器。
// 参数说明：
// - ctx：原配置与材料证据的共同准备期限。
// - resources：实际使用的每种启动资源计划。
// 返回：全部计划同时通过的独立门禁；任一计划失败时不接纳请求候选。
func freezeFileRequestStartupResources(ctx context.Context, resources FileConfigRequestStartupResources) ([]*fixedResourceReloadGuard, error) {
	var guards []*fixedResourceReloadGuard
	if resources.SocketClients != nil {
		guard, err := freezeSocketClientsReload(ctx, resources.SocketClients)
		if err != nil {
			return nil, err
		}
		guards = append(guards, guard)
	}
	if resources.SchemaRegistries != nil {
		guard, err := freezeSchemaRegistriesReload(ctx, resources.SchemaRegistries)
		if err != nil {
			return nil, err
		}
		guards = append(guards, guard)
	}
	if plan := resources.RESTClients; plan != nil {
		if plan.specs == nil {
			return nil, ErrRESTClientPlan
		}
		// REST 客户端、provider 引用及默认归属共用启动代次，整段保持才可能继续发布请求配置。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        restClientsConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.AuditSinks; plan != nil {
		if plan.specs == nil {
			return nil, ErrAuditSinkPlan
		}
		// 已登记的审计写入始终加入原 SQL 来源，后续文件不能把同名能力悄悄改绑到其它事务域。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        auditSinksConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.IdempotencyStores; plan != nil {
		if plan.specs == nil {
			return nil, ErrIdempotencyStorePlan
		}
		// 保持与实际占位及响应记录共用的来源，避免同名资源在文件热更时改变幂等命名空间。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        idempotencyStoresConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.ObjectStores; plan != nil {
		if plan.snapshot == nil || plan.specs == nil {
			return nil, ErrObjectStorePlan
		}
		guard, err := freezeFixedResourceReload(ctx, plan.snapshot, objectStoresConfigPath,
			plan.SecretIDs(), objectStoreCredentialDigest, ErrObjectStoreSecret)
		if err != nil {
			return nil, err
		}
		guards = append(guards, guard)
	}
	if plan := resources.GroupedCaches; plan != nil {
		if plan.specs == nil {
			return nil, ErrGroupedCachePlan
		}
		// 原缓存及其借用来源在启动时已固定，候选不能把既有名称换成另一 Redis 域或失效集。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        groupedCachesConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.MapperCache; plan != nil {
		if !plan.parsed {
			return nil, ErrMapperCachePlan
		}
		// 已建立的查询及失效命令固定原缓存代次，文件候选需保留默认来源与启用状态。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        mapperCacheConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.Hystrix; plan != nil {
		if plan.commands == nil {
			return nil, ErrHystrixPlan
		}
		// 保留本代全局命令和路由配置，换代必须经过当前业务与观察退出。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        hystrixConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.HTTPGovernance; plan != nil {
		if plan.declaration == nil {
			return nil, ErrHTTPGovernancePlan
		}
		// 只冻结当前治理实际消费的字段，避免发布比原应用入口更宽的来源或接流权威。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        serverConfigPath,
			fields:      httpGovernanceFields,
			declaration: plan.declaration,
			exists:      len(plan.declaration) != 0,
		})
	}
	if plan := resources.HTTPServer; plan != nil {
		if plan.declaration == nil {
			return nil, ErrHTTPServerPlan
		}
		// 监听停用状态、实际绑定和运输边界必须保持同一代，候选不能替换现役套接字的权威。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        serverConfigPath,
			fields:      httpServerFields,
			declaration: plan.declaration,
			exists:      len(plan.declaration) != 0,
		})
	}
	if plan := resources.DiscoveryEligibility; plan != nil {
		if !plan.parsed {
			return nil, ErrDiscoveryEligibility
		}
		// 原发现连接、发布目标和资格开关共用同一启动代，配置换代不能另行切换注册权威。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        discoveryConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.RedisLeaders; plan != nil {
		if plan.specs == nil {
			return nil, ErrRedisLeadersPlan
		}
		// 按启动代冻结原选举领域与实际 Redis，避免旧任务任期仍有效时改写同名权威。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        redisLeadersConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.RedisSubscriptions; plan != nil {
		if plan.specs == nil {
			return nil, ErrRedisSubscriptionsPlan
		}
		// 订阅频道与业务处理器已在当前启动期配对，不能在旧连接仍活跃时由候选换域。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        redisSubscriptionsConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.RedisPipelines; plan != nil {
		if plan.specs == nil {
			return nil, ErrRedisPipelinesPlan
		}
		// 原队列的来源和接纳容量与当前任务绑定，文件候选不能改变已接管命令的 Redis 域。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        redisPipelinesConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.RedisStreams; plan != nil {
		if plan.specs == nil {
			return nil, ErrRedisStreamsPlan
		}
		// 原消费者身份、事件目录和 PEL 归属固定到启用阶段，不能让候选配置改写同代读取责任。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        redisStreamsConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.RedisProxies; plan != nil {
		if plan.specs == nil {
			return nil, ErrRedisProxiesPlan
		}
		// 原发布、回收和死信依赖当前固定组，文件候选不能交给不同来源或策略。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        redisProxiesConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.RedisSnowflakes; plan != nil {
		if plan.specs == nil {
			return nil, ErrRedisSnowflakesPlan
		}
		// 编号、位布局和账本范围一旦取得即固定，文件候选不能在当前发号代次内切换权威。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        redisSnowflakesConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	if plan := resources.Telemetry; plan != nil {
		if plan.snapshot == nil {
			return nil, ErrTelemetryPlan
		}
		// 出口、采样与统一身份同代固定，文件候选不能把现役统计发布成另一宿主归属。
		guards = append(guards,
			&fixedResourceReloadGuard{
				path:        telemetryConfigPath,
				declaration: plan.declaration,
				exists:      plan.exists,
			},
			&fixedResourceReloadGuard{
				path:        MetricsIdentityConfigPath,
				declaration: plan.identity,
				exists:      plan.identityExists,
			},
		)
	}
	if plan := resources.Scheduling; plan != nil {
		if plan.period <= 0 {
			return nil, ErrSchedulingPlan
		}
		// 原调度代继续持有真实租约，来源观察不得同时发布另一个选主配置。
		guards = append(guards, &fixedResourceReloadGuard{
			path:        schedulingConfigPath,
			declaration: plan.declaration,
			exists:      plan.exists,
		})
	}
	return guards, nil
}

// freezeSocketClientsReload 业务作用：固定启动时的整段出站定义和实际使用凭据的本地比较证据，不延长原材料的所有权。
// 参数说明：
// - ctx：复制启动段、计算凭据摘要与最终交付的共同期限。
// - plan：原启动快照已经校验的出站定义与同代材料权限。
// 返回：独立的比较门禁；本代材料不可读、缺失或非法时拒绝，完成后不保留原凭据副本。
func freezeSocketClientsReload(ctx context.Context, plan *SocketClientsPlan) (*fixedResourceReloadGuard, error) {
	if plan.snapshot == nil {
		return nil, ErrSocketClientPlan
	}
	return freezeFixedResourceReload(ctx, plan.snapshot, socketClientsConfigPath, plan.SecretIDs(), socketClientCredentialDigest, ErrSocketClientSecret)
}

// freezeSchemaRegistriesReload 业务作用：为已经固定的 Registry 目录保护实际认证和 TLS 材料，并清除临时材料副本。
// 参数说明：
// - ctx：完整启动材料证明的期限。
// - plan：原应用实际装配的命名 Registry 计划。
// 返回：只持有结构及相等性证据的冻结门禁，材料不可用时拒绝创建。
func freezeSchemaRegistriesReload(ctx context.Context, plan *SchemaRegistriesPlan) (*fixedResourceReloadGuard, error) {
	if plan.snapshot == nil {
		return nil, ErrSchemaRegistryPlan
	}
	return freezeFixedResourceReload(ctx, plan.snapshot, schemaRegistriesConfigPath, plan.SecretIDs(), schemaRegistryCredentialDigest, ErrSchemaRegistrySecret)
}

// freezeFixedResourceReload 业务作用：冻结需要重启才会更换的资源声明及已授权材料证据，保留独立的比较策略。
// 参数说明：
// - ctx：节点复制和全部材料证据的共同时限。
// - snapshot：实际使用的启动代次。
// - path：必须与原配置完整匹配的固定资源根。
// - ids：此根真正使用的认证或 TLS 材料。
// - digest：只为内部判断是否相同而读取原材料。
// - unavailable：用于拒绝丢失或不可读取材料的稳定错误。
// 返回：不借用原快照的独立门禁；初始材料缺失时不授予后续发布权。
func freezeFixedResourceReload(ctx context.Context, snapshot *ConfigSnapshot, path string, ids []string,
	digest func(context.Context, *ConfigSnapshot, string) ([sha256.Size]byte, bool, error), unavailable error) (*fixedResourceReloadGuard, error) {
	node, exists, err := snapshot.Lookup(ctx, path)
	if err != nil {
		return nil, err
	}
	guard := &fixedResourceReloadGuard{
		path:        path,
		declaration: node,
		exists:      exists,
		digest:      digest,
		unavailable: unavailable,
	}
	for _, id := range ids {
		evidence, found, err := digest(ctx, snapshot, id)
		if err != nil {
			return nil, err
		}
		if !found {
			// 缺失凭据不能成为允许后续与匿名连接比较的启动基线。
			return nil, unavailable
		}
		guard.materials = append(guard.materials, fixedResourceCredential{
			id:     id,
			digest: evidence,
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return guard, nil
}

// checkSecretDeclarations 业务作用：拒绝候选移除固定资源仍在使用的材料声明，避免将失去实际材料的用途发布到应用。
// 参数说明：
// - ctx：逐项比较声明的共同期限。
// - declarations：当前候选完整验证、按身份排序的材料声明。
// 返回：任一活动身份缺失时要求重启；拒绝发生在尝试读取候选材料前。
func (g *fixedResourceReloadGuard) checkSecretDeclarations(ctx context.Context, declarations *SecretDeclarations) error {
	for _, original := range g.materials {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := sort.Search(len(declarations.specs), func(i int) bool {
			return declarations.specs[i].options.ID >= original.id
		})
		if index == len(declarations.specs) || declarations.specs[index].options.ID != original.id {
			return ErrConfigReloadRestartRequired
		}
	}
	return nil
}

// checkDeclaration 业务作用：在候选可以读取外部材料前复验整段固定配置，禁止晚到定义扩大同一个运行 owner。
// 参数说明：
// - ctx：节点复制与结构比较共用的取消。
// - candidate：当前来源已经验证结构的完整配置树。
// 返回：定义、存在性或类型改变时整帧要求重启；无变化时仍须复验实际凭据。
func (g *fixedResourceReloadGuard) checkDeclaration(ctx context.Context, candidate *naml.Resolution) error {
	node, exists, err := candidate.Lookup(ctx, g.path)
	if err != nil {
		return err
	}
	if len(g.fields) != 0 {
		mapping, valid := node.(map[string]any)
		if exists && !valid {
			// 原启动段按对象核对。替换成标量不能被观察为字段缺席并继续发布。
			return ErrConfigReloadRestartRequired
		}
		selected := selectStartupConfigFields(mapping, g.fields)
		node, exists = selected, len(selected) != 0
	}
	if exists != g.exists {
		return ErrConfigReloadRestartRequired
	}
	same, err := sameConfigAuthority(ctx, g.declaration, node)
	if err != nil {
		return err
	}
	if !same {
		// 固定资源继续持有启动定义，不能对请求视图发布它从未取得的期望配置。
		return ErrConfigReloadRestartRequired
	}
	return nil
}

// selectStartupConfigFields 选择实际由启动负责的字段。
//
// 业务作用：配置比较保留固定输入的缺席与显式值，允许其它业务字段保有自身发布权。
// 参数说明:
//   - declaration：已经独立读取的原段对象。
//   - fields：部署阶段要冻结的固定字段名。
//
// 返回：单独的上层对象，内部值来自本次原独立读取。
func selectStartupConfigFields(declaration map[string]any, fields []string) map[string]any {
	selected := make(map[string]any, len(fields))
	for _, name := range fields {
		if entry, exists := declaration[name]; exists {
			selected[name] = entry
		}
	}
	return selected
}

// checkMaterials 业务作用：证明候选实际解析的材料仍与运行资源持有的启动事实一致。
// 参数说明：
// - ctx：逐项核查的共同期限。
// - candidate：已经解析并绑定当前待发布代次的候选。
// 返回：任一活动材料消失或变化都要求重启；其它用途的材料不参与此判断。
func (g *fixedResourceReloadGuard) checkMaterials(ctx context.Context, candidate *ConfigSnapshot) error {
	for _, original := range g.materials {
		digest, found, err := g.digest(ctx, candidate, original.id)
		if err != nil {
			if err == g.unavailable {
				return ErrConfigReloadRestartRequired
			}
			return err
		}
		if !found || digest != original.digest {
			// 后续连接继续持有启动材料，新请求不能被发布成不同材料的混合代次。
			return ErrConfigReloadRestartRequired
		}
	}
	return ctx.Err()
}

// schemaRegistryCredentialDigest 业务作用：暂借启动 Registry 材料建立本地比较证据，结束时清除实际字节。
// 参数说明：
// - ctx：复制和比较的共同期限。
// - snapshot：绑定 Registry 材料的指定代次。
// - id：本名称已经明确授权的材料。
// 返回：独立摘要及存在性；无法读取原材料时拒绝，不输出正文或路径。
func schemaRegistryCredentialDigest(ctx context.Context, snapshot *ConfigSnapshot, id string) ([sha256.Size]byte, bool, error) {
	material, err := copyRegistrySecret(ctx, snapshot, id, maxSchemaRegistryMaterial)
	if err != nil {
		return [sha256.Size]byte{}, false, err
	}
	defer clear(material)
	return sha256.Sum256(material), true, nil
}

// objectStoreCredentialDigest 业务作用：冻结命名对象已实际使用的启动材料比较证据，及时清除原副本。
// 参数说明：
// - ctx：同一次材料读取与比较的原预算。
// - snapshot：有权读取原材料的固定代次。
// - id：已经声明启用的对象认证材料身份。
// 返回：独立摘要、存在性或固定材料错误，不保留永久正文。
func objectStoreCredentialDigest(ctx context.Context, snapshot *ConfigSnapshot, id string) ([sha256.Size]byte, bool, error) {
	material, err := copyObjectCredential(ctx, snapshot, id, 8192)
	if err != nil {
		return [sha256.Size]byte{}, false, err
	}
	defer clear(material)
	return sha256.Sum256(material), true, nil
}

// socketClientCredentialDigest 业务作用：在私有校验中短暂读取同代凭据，并在计算比较证据后清除原字节。
// 参数说明：
// - ctx：读取及交付前的取消和期限。
// - snapshot：当前确切的材料快照。
// - id：启用连接已经授权使用的确切身份。
// 返回：只供本实例判断相等的摘要、存在性与固定错误；临时正文不会进入日志或错误。
func socketClientCredentialDigest(ctx context.Context, snapshot *ConfigSnapshot, id string) ([sha256.Size]byte, bool, error) {
	material, found, err := snapshot.CopySecret(ctx, id)
	defer clear(material)
	if canceled := ctx.Err(); canceled != nil {
		return [sha256.Size]byte{}, false, canceled
	}
	if err != nil || len(material) > maxSocketClientToken || !utf8.Valid(material) {
		return [sha256.Size]byte{}, false, ErrSocketClientSecret
	}
	if !found {
		return [sha256.Size]byte{}, false, nil
	}
	return sha256.Sum256(material), true, nil
}
