package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"nasa/nafka"
)

const (
	// SchemaRegistriesInitializer 是登记命名 Registry 的固定应用初始化器。
	SchemaRegistriesInitializer = "schema-registries"

	maxApplicationSchemaRegistries = 64
	maxSchemaRegistryMaterial      = 1 << 20
)

// ErrSchemaRegistryPlan 表示命名 Registry 的身份、容量或连接合同无效。
var ErrSchemaRegistryPlan = errors.New("napp: invalid schema registry plan")

type schemaRegistryDefinition struct {
	name string
	open func(context.Context) (*nafka.ConfluentSchemaRegistry, error)
}

type schemaRegistryOwner struct {
	plans   []schemaRegistryDefinition
	clients []*nafka.ConfluentSchemaRegistry
	gate    *Gate
	calls   sync.WaitGroup
	stop    sync.Once
	done    chan struct{}
	err     error
}

type managedSchemaRegistry struct {
	owner  *schemaRegistryOwner
	client *nafka.ConfluentSchemaRegistry
}

// NewSchemaRegistriesInitializer 业务作用：为应用冻结明确启用的 Registry 和独立 HTTP 责任，每个实际应用建立自己的客户端组。
// 参数说明：
// - registries：以确切名称区分的固定连接配置。使用 nafka.DefaultConfluentRegistryOptions 获取默认预算。
// 返回：可复用的初始化器。名称、数量或声明额度不符时拒绝。准备时验证客户端，成功前不会向 Registry 发送请求。
func NewSchemaRegistriesInitializer(registries map[string]nafka.ConfluentRegistryOptions) (Initializer, error) {
	if len(registries) > maxApplicationSchemaRegistries {
		return Initializer{}, ErrSchemaRegistryPlan
	}
	plans := make([]schemaRegistryDefinition, 0, len(registries))
	for _, name := range slices.Sorted(maps.Keys(registries)) {
		options := registries[name]
		if !validSchemaRegistryName(name) || options.RequestTimeout > 300*time.Second || options.CacheCapacity > 65536 {
			return Initializer{}, ErrSchemaRegistryPlan
		}
		if options.TLS != nil {
			if len(options.TLS.CAPEM) > maxSchemaRegistryMaterial || len(options.TLS.IdentityPEM) > maxSchemaRegistryMaterial {
				// 未通过材料大小限制时停止复制，避免在解析前接受无界的配置输入。
				return Initializer{}, ErrSchemaRegistryPlan
			}
			options.TLS = &nafka.SchemaRegistryTLS{
				CAPEM:       slices.Clone(options.TLS.CAPEM),
				IdentityPEM: slices.Clone(options.TLS.IdentityPEM),
			}
		}
		if options.UserAgent != nil {
			agent := *options.UserAgent
			options.UserAgent = &agent
		}
		plans = append(plans, schemaRegistryDefinition{
			name: name,
			open: func(context.Context) (*nafka.ConfluentSchemaRegistry, error) {
				return openSchemaRegistry(options)
			},
		})
	}
	return schemaRegistriesInitializer(plans), nil
}

// schemaRegistriesInitializer 业务作用：让直接声明和配置声明共用同一组生命周期登记与关闭责任。
// 参数说明：
// - plans：按名称排好顺序的固定计划，每一项可为独立应用准备自己的客户端。
// 返回：可供 Service 或有限 Batch 使用的初始化器。
func schemaRegistriesInitializer(plans []schemaRegistryDefinition) Initializer {
	return Initializer{
		Name: SchemaRegistriesInitializer,
		Kind: OneShotInitializer,
		Factory: func(context.Context, *Scope) (*InitializerInstance, error) {
			owner := &schemaRegistryOwner{
				plans: plans,
				done:  make(chan struct{}),
			}
			return &InitializerInstance{Initialize: owner.prepare}, nil
		},
	}
}

// openSchemaRegistry 业务作用：把已固定配置交给 Registry 校验，避免连接诊断展开地址或认证材料。
// 参数说明：
// - options：当前名称使用的实际 HTTP 和认证合同。
// 返回：独立客户端或固定的应用计划错误。
func openSchemaRegistry(options nafka.ConfluentRegistryOptions) (*nafka.ConfluentSchemaRegistry, error) {
	client, err := nafka.NewConfluentSchemaRegistry(options)
	if err != nil {
		return nil, ErrSchemaRegistryPlan
	}
	return client, nil
}

// prepare 业务作用：在开放应用前创建独立 Registry 并发布精确名称，每个 HTTP 池都有确定的回收责任。
// 参数说明：
// - ctx：原应用的启动上下文。
// - scope：本次 Registry 初始化的准备阶段。
// 返回：全部声明验证并登记后成功，失败时应用继续回收已创建的原客户端组。
func (o *schemaRegistryOwner) prepare(ctx context.Context, scope *Scope) error {
	if len(o.plans) == 0 {
		return nil
	}
	app := scope.directory.application
	o.gate = scope.gate
	// 先交付整组清理责任，随后任何配置错误、取消或登记失败都能归还已经创建的 HTTP 池。
	if err := RegisterInitializerCleanup(scope, "schema-http", o.close); err != nil {
		return err
	}
	for _, plan := range o.plans {
		if err := ctx.Err(); err != nil {
			// 启动资格结束后停止扩展客户端，已取得的池由准备时登记的同一责任回收。
			return err
		}
		client, err := plan.open(ctx)
		if err != nil {
			return err
		}
		o.clients = append(o.clients, client)
		if err := RegisterInitializerResource[nafka.SchemaRegistryClient](scope, plan.name, &managedSchemaRegistry{
			owner:  o,
			client: client,
		}); err != nil {
			return err
		}
	}
	if err := o.publishMetrics(ctx, scope.directory); err != nil {
		return err
	}
	// 客户端组已经冻结，应用一旦撤销业务资格即可同时归还全部 HTTP 接纳权限。
	go o.observeStopping(app.Stopping())
	return nil
}

// admit 业务作用：按原应用门禁接管一次 Registry 方法或读者采集的最小业务资格。
// 参数说明: 无。
// 返回：受理后调用者须归还计数；准备、停止或不具备准入时拒绝。
func (o *schemaRegistryOwner) admit() error {
	return o.gate.Admit(func() error {
		// 和应用关门共用门禁，先登记已经接纳的调用，关闭时才有完整的等待范围。
		o.calls.Add(1)
		return nil
	})
}

// observeStopping 业务作用：在应用门禁关闭时终止原 Registry 的新请求与等待。
// 参数说明：
// - stopping：唯一接管本组客户端的应用停止通知。
// 返回：无返回值；停止通知后完成同步撤权，旧 HTTP 由独立收尾过程持有。
func (o *schemaRegistryOwner) observeStopping(stopping <-chan struct{}) {
	<-stopping
	o.startDrain()
}

// startDrain 业务作用：让任一停止观察与启动回滚共用一次 Registry 撤权及物理排干。
// 参数说明: 无。
// 返回：无返回值；全部原 Registry 撤权后，单一过程继续等待已接管的 HTTP 和业务调用。
func (o *schemaRegistryOwner) startDrain() {
	o.stop.Do(func() {
		// 先同时关闭所有名称的底层准入，再等待物理请求，慢来源不能延迟其它来源关闭。
		for _, client := range o.clients {
			client.StopAdmission()
		}
		go o.drain()
	})
}

// drain 业务作用：继续持有原 HTTP 和应用业务调用，直到全部责任真实退出。
// 参数说明: 无。
// 返回：无返回值；结束后发布固定关闭结果，等待方超时不移交仍在执行的工作。
func (o *schemaRegistryOwner) drain() {
	var result error
	for _, client := range o.clients {
		result = errors.Join(result, client.Close(context.Background()))
	}
	o.calls.Wait()
	o.err = result
	close(o.done)
}

// close 业务作用：按原应用停机预算等待命名 Registry 的真实排干，供正常停机与部分准备回滚共享。
// 参数说明：
// - ctx：原应用固定的关闭等待范围。
// 返回：真实终态或当前等待错误。尽管等待结束，实际 HTTP 仍保留在原 owner。
func (o *schemaRegistryOwner) close(ctx context.Context) error {
	o.startDrain()
	select {
	case <-o.done:
		return o.err
	case <-ctx.Done():
		select {
		case <-o.done:
			return o.err
		default:
			return ctx.Err()
		}
	}
}

// SchemaRegistry 业务作用：通过现行应用门禁按确切名称取得已登记的查询与受控注册接口。
// 参数说明：
// - name：已登记的 Registry 身份，最多 128 个 UTF-8 字节。
// 返回：固定在原应用的业务接口。准备、停止、缺失或身份非法时拒绝，不临时连接或回退到其它名称。
func (a *Application) SchemaRegistry(name string) (nafka.SchemaRegistryClient, error) {
	if a == nil || a.gate == nil || a.directory == nil || !validSchemaRegistryName(name) {
		return nil, ErrResourceInvalid
	}
	var registry nafka.SchemaRegistryClient
	err := a.gate.Admit(func() error {
		key := resourceKey{
			owner: SchemaRegistriesInitializer,
			name:  name,
		}
		a.directory.mu.Lock()
		entry, found := a.directory.initializers[key]
		a.directory.mu.Unlock()
		if !found {
			return ErrResourceMissing
		}
		value, ok := entry.value.(resourceValue[nafka.SchemaRegistryClient])
		if !ok {
			return ErrResourceType
		}
		registry = value.value
		return nil
	})
	return registry, err
}

// validSchemaRegistryName 业务作用：保持配置声明、依赖查找和应用接口使用同一命名合同。
// 参数说明：
// - name：待登记或读取的 Registry 名称。
// 返回：有效有限资源名称且不超过 128 字节时为真。
func validSchemaRegistryName(name string) bool {
	return len(name) <= 128 && validResourceName(name)
}
