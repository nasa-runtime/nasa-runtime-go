package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

const (
	// RESTClientsInitializer 为此应用内的名称保留独立的出站客户端目录。
	RESTClientsInitializer = "rest-clients"

	maxApplicationRESTClients = 64
	maxRESTClientNames        = 128
	maxRESTTimeout            = 300 * time.Second
)

// ErrRESTClientPlan 表示出站客户端的名称、预算、发现模式或实际配置无效。
var ErrRESTClientPlan = errors.New("napp: invalid REST client plan")

// RESTClientOptions 配置一个具名出站客户端自己的 HTTP 容量、标准池和可选发现来源。
type RESTClientOptions struct {
	HTTP      httpclient.Config
	Transport httpclient.TransportConfig
	Discovery httpclient.Discovery
}

// RESTClientBinding 保留同代受管客户端的私有业务句柄和应用准入。
type RESTClientBinding struct {
	client httpclient.Client
}

type applicationRESTDefinition struct {
	name          string
	globalDefault bool
	open          func(context.Context, *Scope) (applicationRESTConnection, error)
}

type applicationRESTConnection struct {
	client    *httpclient.Client
	discovery *nadisc.Connection
}

type applicationRESTOwner struct {
	plans          []applicationRESTDefinition
	connections    []applicationRESTConnection
	defaultRuntime *restDefaultRuntime
}

// DefaultRESTClientOptions 业务作用：提供与独立 REST 运行态对应的有界连接与调用初值。
// 参数说明: 无。
// 返回：10 秒总预算、2 秒连接预算及标准池，不持有网络资源。
func DefaultRESTClientOptions() RESTClientOptions {
	return RESTClientOptions{
		HTTP:      httpclient.DefaultConfig(),
		Transport: httpclient.DefaultTransportConfig(),
	}
}

// NewRESTClientsInitializer 业务作用：冻结明确启用的 REST 客户端名称和直接发现输入，每个应用独占其实例池。
// 参数说明：
// - clients：按确切名称选择的出站配置。空 Discovery 使用普通远程 HTTP；显式提供时按其证据选路。
// 返回：可复用的 Service 或有限 Batch 初始化器。配置拒绝时不拨号，不接管借用的发现资源。
func NewRESTClientsInitializer(clients map[string]RESTClientOptions) (Initializer, error) {
	if len(clients) > maxApplicationRESTClients {
		return Initializer{}, ErrRESTClientPlan
	}
	plans := make([]applicationRESTDefinition, 0, len(clients))
	for _, name := range slices.Sorted(maps.Keys(clients)) {
		options := clients[name]
		if !validRESTClientName(name) || options.HTTP.Timeout < 1 || options.HTTP.Timeout > maxRESTTimeout ||
			options.Transport.ConnectTimeout < 1 || options.Transport.ConnectTimeout > maxRESTTimeout {
			return Initializer{}, ErrRESTClientPlan
		}
		plans = append(plans, applicationRESTDefinition{
			name: name,
			open: func(context.Context, *Scope) (applicationRESTConnection, error) {
				client, err := openRESTClient(options)
				return applicationRESTConnection{client: client}, err
			},
		})
	}
	return restClientsInitializer(plans), nil
}

// restClientsInitializer 业务作用：将同一声明复用于独立 Service 或 Batch，每个初始化实例单独接管物理连接。
// 参数说明：
// - plans：固定按名称排序的有限启动计划。
// 返回：独立初始化工厂，构造描述本身不会发起请求。
func restClientsInitializer(plans []applicationRESTDefinition) Initializer {
	return Initializer{
		Name: RESTClientsInitializer,
		Kind: OneShotInitializer,
		Factory: func(context.Context, *Scope) (*InitializerInstance, error) {
			owner := &applicationRESTOwner{plans: plans}
			return &InitializerInstance{Initialize: owner.prepare}, nil
		},
	}
}

// openRESTClient 业务作用：按该名称自己的来源创建独立池，禁止选定发现后回退到其它发现来源。
// 参数说明：
// - options：固定的 HTTP 额度、实际传输配置和可选发现能力。
// 返回：未拨号的独立客户端；池设置或发现无效时返回固定错误。
func openRESTClient(options RESTClientOptions) (*httpclient.Client, error) {
	var client *httpclient.Client
	var err error
	if options.Discovery == nil {
		client, err = httpclient.NewOwnedClient(options.HTTP, options.Transport)
	} else {
		client, err = httpclient.NewOwnedDiscoveryClient(options.HTTP, options.Transport, options.Discovery)
	}
	if err != nil {
		return nil, ErrRESTClientPlan
	}
	return client, nil
}

// prepare 业务作用：在同一应用内准备全部命名 REST，仅发布受应用保护的业务句柄。
// 参数说明：
// - ctx：共同启动预算。
// - scope：当前初始化器的登记和直接依赖权限。
// 返回：整组名称准备后成功；部分失败时连接池仍由本阶段已经登记的清理链接管。
func (o *applicationRESTOwner) prepare(ctx context.Context, scope *Scope) error {
	if len(o.plans) == 0 {
		return nil
	}
	// 创建可失败的客户端前登记独占清理，部分成功时仍能回收原池。
	if err := RegisterInitializerCleanup(scope, "rest-http", o.close); err != nil {
		return err
	}
	app, gate := scope.directory.application, scope.gate
	for _, plan := range o.plans {
		if err := ctx.Err(); err != nil {
			return err
		}
		connection, err := plan.open(ctx, scope)
		if err != nil {
			return err
		}
		o.connections = append(o.connections, connection)
		business, err := connection.client.BorrowWithAdmission(func(context.Context) error {
			return gate.Admit(func() error {
				return nil
			})
		})
		if err != nil {
			return err
		}
		binding := RESTClientBinding{client: *business}
		if err := RegisterInitializerResource(scope, plan.name, binding); err != nil {
			return err
		}
		if plan.globalDefault {
			o.defaultRuntime = &restDefaultRuntime{
				application: app,
				binding:     binding,
			}
		}
	}
	if o.defaultRuntime != nil {
		// 全部池的关闭责任已登记，随后才能取得共享默认位置，失败时由同代回滚释放。
		if err := o.defaultRuntime.install(ctx); err != nil {
			return err
		}
	}
	// 只有冻结池列表后才观察原应用停止，未开放的句柄无法越过应用 Gate。
	go o.stopOnApplication(app.Stopping())
	return nil
}

// stopOnApplication 业务作用：响应原应用撤销资格，及时停止每个已登记的实际 HTTP 池。
// 参数说明：
// - stopping：本代应用共用的固定停止通知。
// 返回：无返回值；已接纳的请求仍持有原资源直到真实退出。
func (o *applicationRESTOwner) stopOnApplication(stopping <-chan struct{}) {
	<-stopping
	o.stopAdmission()
}

// stopAdmission 业务作用：在等待任一慢请求前统一撤销全部原池的调用资格。
// 参数说明: 无。
// 返回：无返回值；各客户端继续独立持有已经接纳的真实请求。
func (o *applicationRESTOwner) stopAdmission() {
	if o.defaultRuntime != nil {
		// 先交还共享位置，为后继启动留出空间，原已接纳的调用继续由旧池排干。
		o.defaultRuntime.release()
	}
	for _, connection := range o.connections {
		connection.client.StopAdmission()
	}
}

// close 业务作用：归还原 HTTP 责任后再关闭本组独占的发现来源，供停机与部分准备回滚共用。
// 参数说明：
// - ctx：原应用的固定停机预算。
// 返回：HTTP 和原发现实际退出后成功；仍有活动 HTTP 时保留发现来源。
func (o *applicationRESTOwner) close(ctx context.Context) error {
	// 先撤销整组底层准入，排干慢客户端时也不延迟其它池的退出。
	o.stopAdmission()
	var err error
	allClosed := true
	for _, connection := range o.connections {
		if failure := connection.client.Close(ctx); failure != nil {
			err = errors.Join(err, failure)
			allClosed = allClosed && connection.client.Snapshot().Closed
		}
	}
	if !allClosed {
		// 超时只是结束等待，已受理请求仍可能持有原候选和观察需求，不能提前释放其来源。
		return err
	}
	for _, connection := range o.connections {
		if connection.discovery != nil {
			err = errors.Join(err, connection.discovery.Close(ctx))
		}
	}
	return err
}

// RESTClient 业务作用：在应用开放后按确切名称取得使用原连接池的出站调用能力。
// 参数说明：
// - name：待使用的原 REST 名称。
// 返回：独立业务句柄。未知名称、启动、停止时拒绝，不搜索其它应用或任何默认路径。
func (a *Application) RESTClient(name string) (*httpclient.Client, error) {
	if !validRESTClientName(name) {
		return nil, ErrResourceInvalid
	}
	binding, err := lookupReadyInitializerResource[RESTClientBinding](a, RESTClientsInitializer, name)
	if err != nil {
		return nil, err
	}
	return binding.Client(), nil
}

// Client 业务作用：提供共享相同池、但无法重赋目录或取得物理关闭权的业务句柄。
// 参数说明: 无。
// 返回：独立副本；每次调用均复验原应用的准入。
func (b RESTClientBinding) Client() *httpclient.Client {
	client := b.client
	return &client
}

// validRESTClientName 业务作用：约束出站名称的目录空间并保持精确匹配。
// 参数说明：
// - name：原配置或业务请求的名称。
// 返回：合法有限资源名称且至多 128 字节时为真。
func validRESTClientName(name string) bool {
	return len(name) <= maxRESTClientNames && validResourceName(name)
}
