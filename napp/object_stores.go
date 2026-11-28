package napp

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"nasa/naobject"
	"nasa/nasecret"
)

// ObjectStoresInitializer 是本应用命名对象存储的固定初始化器名称。
const ObjectStoresInitializer = "object-stores"

type applicationObjectStore struct {
	store    *naobject.S3ObjectStore
	health   ReadinessContributor
	critical bool
}

type managedObjectStore struct {
	gate   *Gate
	handle Handle[applicationObjectStore]
}

// Initializer 业务作用：让 Service 在同一启动计划中准备全部对象资源及其持续就绪证据。
// 参数说明: 无。
// 返回：供原 Service 使用的初始化器；如果启用 HEAD bucket，则移交对应受监督探测。
func (p *ObjectStoresPlan) Initializer() (Initializer, error) {
	return p.initializer(true)
}

// BatchInitializer 业务作用：为有限 Batch 准备确切对象存储，并在要求 HEAD bucket 时完成首次检查。
// 参数说明: 无。
// 返回：适用于 Batch 的 OneShot 声明，退出时回收实际资源，未安装常驻探测任务。
func (p *ObjectStoresPlan) BatchInitializer() (Initializer, error) {
	return p.initializer(false)
}

// initializer 业务作用：冻结本启动适配器和同代材料来源，保留各次应用的独立连接池。
// 参数说明：
// - monitor：Service 中登记就绪证据及必要的周期探测，有限 Batch 使用一次性生命周期。
// 返回：可复用的启动声明，无效计划或作用域拒绝。
func (p *ObjectStoresPlan) initializer(monitor bool) (Initializer, error) {
	if p == nil || p.snapshot == nil || p.specs == nil {
		return Initializer{}, ErrObjectStorePlan
	}
	snapshot := *p.snapshot
	specs := slices.Clone(p.specs)
	kind := OneShotInitializer
	if monitor && len(specs) != 0 {
		kind = HostedInitializer
	}
	return Initializer{
		Name: ObjectStoresInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if len(specs) == 0 {
				return nil
			}
			stores := make([]*naobject.S3ObjectStore, 0, len(specs))
			for index, spec := range specs {
				store, err := spec.install(ctx, scope, &snapshot, index, monitor)
				if err != nil {
					return err
				}
				stores = append(stores, store)
			}
			return publishObjectStoreMetrics(ctx, scope, stores)
		},
	}, nil
}

// install 业务作用：先接管连接池清理，完成启动探测与就绪登记，再交付确切同代资源。
// 参数说明：
// - ctx：启动的共同期限。
// - scope：原应用阶段、准备及任务登记权限。
// - snapshot：带有原认证材料的固定快照。
// - index：固定计划中的序号，用于分配合法且唯一的清理动作名称。
// - monitor：是否登记持续就绪责任。
// 返回：已经登记且保有所有权的确切对象池，供应用汇总指标。准备故障中止应用启动并沿原退役链清理。
func (s objectStoreSpec) install(ctx context.Context, scope *Scope, snapshot *ConfigSnapshot, index int, monitor bool) (*naobject.S3ObjectStore, error) {
	store, err := s.open(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	name := "object-store:" + s.name
	// 在任何 HEAD 请求或登记失败之前转移实际清理责任，部分启动也必须擦除私有材料。
	if err := RegisterInitializerCleanup(scope, "object-pool-"+strconv.Itoa(index), store.Close); err != nil {
		_ = store.Close(context.Background())
		return nil, err
	}
	if s.headBucket {
		if err := store.HealthCheck(ctx); err != nil {
			return nil, err
		}
	}
	runtime := applicationObjectStore{
		store:    store,
		critical: s.critical,
	}
	if monitor {
		runtime.health, err = s.registerHealth(scope, name, runtime)
		if err != nil {
			return nil, err
		}
	}
	if err := RegisterInitializerResource(scope, s.name, runtime); err != nil {
		return nil, err
	}
	return store, nil
}

// registerHealth 业务作用：为本代实际对象来源建立独立健康证据，并在 Service 开放后运行所需探测。
// 参数说明：
// - scope：当前受监督初始化器阶段。
// - name：本应用唯一的对象健康身份。
// - runtime：实际已经准备的原客户端。
// 返回：固定健康更新权；初始探测结果或非关键的按请求降级在接流前发布。
func (s objectStoreSpec) registerHealth(scope *Scope, name string, runtime applicationObjectStore) (ReadinessContributor, error) {
	policy := ReadinessPolicy{
		AffectsReady:      s.critical,
		FailureThreshold:  1,
		RecoveryThreshold: 1,
	}
	status, reason := DependencyDegraded, ReadinessDegraded
	if s.headBucket {
		policy.StaleAfter = 60 * time.Second
		status, reason = DependencyReady, ReadinessHealthy
	}
	health, err := registerInitializerReadiness(scope, name, validResourceName(name), policy)
	if err != nil {
		return ReadinessContributor{}, err
	}
	if err := health.Observe(status, reason); err != nil {
		return ReadinessContributor{}, err
	}
	if s.headBucket {
		runtime.health = health
		// 任务只在原应用接流后才运行，启动失败时不会残留访问对象端点的独立循环。
		if err := StageInitializerTask(scope, InitializerTask{
			Name: name,
			Role: BackgroundTask,
			Factory: func(context.Context) (func(context.Context) error, error) {
				return runtime.monitor, nil
			},
		}); err != nil {
			return ReadinessContributor{}, err
		}
	}
	return health, nil
}

// open 业务作用：把同一代原材料复制成明确的 S3 认证配置，随后清除暂时材料。
// 参数说明：
// - ctx：原启动和材料准备期限。
// - snapshot：本应用固定的配置及活动材料。
// 返回：已经绑定目标与验证材料的独立客户端，尚未发送请求。
func (s objectStoreSpec) open(ctx context.Context, snapshot *ConfigSnapshot) (*naobject.S3ObjectStore, error) {
	options := s.options
	for _, field := range []struct {
		id      string
		maximum int
		target  **nasecret.SecretBytes
	}{
		{
			id:      s.access,
			maximum: 128,
			target:  &options.Credentials.AccessKeyID,
		},
		{
			id:      s.secret,
			maximum: 4096,
			target:  &options.Credentials.SecretAccessKey,
		},
		{
			id:      s.token,
			maximum: 8192,
			target:  &options.Credentials.SessionToken,
		},
	} {
		if field.id == "" {
			continue
		}
		body, err := copyObjectCredential(ctx, snapshot, field.id, field.maximum)
		if err != nil {
			return nil, err
		}
		defer clear(body)
		material, err := nasecret.DecodeFragments(ctx, nasecret.DecodeOptions{
			ID:       field.id,
			MaxBytes: field.maximum,
		}, [][]byte{body})
		if err != nil {
			return nil, err
		}
		defer material.Destroy()
		*field.target = material
	}
	return naobject.NewS3ObjectStore(ctx, options)
}

// copyObjectCredential 业务作用：只借用本代已经授权的明确材料，拒绝缺失或超额输入。
// 参数说明：
// - ctx：本次实际复制预算。
// - snapshot：原同代配置。
// - id：确切材料身份。
// - maximum：当前用途允许的最大材料长度。
// 返回：需由调用者清除的有界独立副本，不读取环境或来源提供方。
func copyObjectCredential(ctx context.Context, snapshot *ConfigSnapshot, id string, maximum int) ([]byte, error) {
	body, found, err := snapshot.CopySecret(ctx, id)
	if err != nil || !found || len(body) == 0 || len(body) > maximum {
		clear(body)
		if canceled := ctx.Err(); canceled != nil {
			return nil, canceled
		}
		return nil, ErrObjectStoreSecret
	}
	return body, nil
}

// monitor 业务作用：独立刷新已经实际通过启动 HEAD 的对象端点证据。
// 参数说明：
// - ctx：原 Service 监督范围，停机优先停止探测。
// 返回：停止时正常退出，网络失败更新当前依赖而不阻塞其它名称。
func (o applicationObjectStore) monitor(ctx context.Context) error {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := o.store.HealthCheck(probe)
		cancel()
		o.observe(ctx, err)
	}
}

// observe 业务作用：只用实际远端或完整性证据改变业务就绪，关键来源失败立即撤销就绪。
// 参数说明：
// - ctx：原应用探测或业务上下文，已取消时不发布迟到健康事实。
// - err：本次对象操作的原结果。
// 返回：无返回值。缺失与条件冲突仍证明后端可用，本地输入拒绝不改变原证据。
func (o applicationObjectStore) observe(ctx context.Context, err error) {
	if o.health.registry == nil || ctx.Err() != nil {
		return
	}
	if err == nil || errors.Is(err, naobject.ErrObjectNotFound) || errors.Is(err, naobject.ErrObjectAlreadyExists) {
		_ = o.health.Observe(DependencyReady, ReadinessHealthy)
		return
	}
	var remote naobject.ObjectStatusError
	if !errors.As(err, &remote) && !errors.Is(err, naobject.ErrObjectTransport) &&
		!errors.Is(err, naobject.ErrObjectResponse) && !errors.Is(err, naobject.ErrObjectChecksum) &&
		!errors.Is(err, naobject.ErrObjectNoChecksum) {
		return
	}
	// 关键来源的明确失败收回应用接流证据，非关键来源只公布本次降级。
	if o.critical {
		_ = o.health.Observe(DependencyNotReady, ReadinessUnavailable)
	} else {
		_ = o.health.Observe(DependencyDegraded, ReadinessDegraded)
	}
}
