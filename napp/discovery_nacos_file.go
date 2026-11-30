package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
	"nasa/nanacos"
)

// ErrNacosDiscovery 表示原文件无法建立可用的具名 Nacos 发现权威。
var ErrNacosDiscovery = errors.New("napp: invalid managed Nacos discovery connection")

// NacosDiscoveryFilePlan 固定一个启动代中的只读 Nacos 连接、服务别名和观察时效。
type NacosDiscoveryFilePlan struct {
	connection NacosHTTPRegistrationFilePlan
	services   map[string]nanacos.ServiceBinding
	options    nadisc.ConnectionOptions
	required   bool
}

// NacosDiscoveryConnection 业务作用：按精确 qualifier 选择同代 Nacos 只读连接，冻结服务别名及观察规则。
// 参数说明：
// - qualifier：同一启动文件 connections 目录内的明确连接名。
// 返回：无网络副作用的连接计划；未声明连接、错配后端或无效观察配置拒绝。
func (plan *DiscoveryEligibilityPlan) NacosDiscoveryConnection(qualifier string) (*NacosDiscoveryFilePlan, error) {
	if plan == nil || plan.options == nil || !validDiscoveryEligibilityName(qualifier) {
		return nil, ErrNacosDiscovery
	}
	fields, _ := plan.declaration.(map[string]any)
	connections, _ := fields["connections"].(map[string]any)
	connection, _ := connections[qualifier].(map[string]any)
	if connection["provider"] != "nacos" || connection["consul"] != nil || connection["kubernetes"] != nil ||
		connection["static"] != nil || connection["dns"] != nil {
		return nil, ErrNacosDiscovery
	}
	backend, _ := connection["nacos"].(map[string]any)
	services, _ := backend["services"].(map[string]any)
	if len(services) == 0 || len(services) > 1024 {
		return nil, ErrNacosDiscovery
	}
	file := &NacosDiscoveryFilePlan{
		connection: NacosHTTPRegistrationFilePlan{qualifier: qualifier},
		services:   make(map[string]nanacos.ServiceBinding, len(services)),
	}
	if !file.connection.readNacosBackend(backend) || !file.readObservation(connection) {
		return nil, ErrNacosDiscovery
	}
	for alias, untyped := range services {
		binding, ok := untyped.(map[string]any)
		if !ok {
			return nil, ErrNacosDiscovery
		}
		scope, ok := readNacosServiceBinding(binding)
		if !ok {
			return nil, ErrNacosDiscovery
		}
		file.services[alias] = scope
	}
	registrations, _ := fields["registrations"].(map[string]any)
	for _, untyped := range registrations {
		registration, _ := untyped.(map[string]any)
		target, _ := discoveryRegistrationQualifier(registration)
		if target != qualifier {
			continue
		}
		// 同一连接承担必需发布时，读取验证仍是启动条件，不能由可选连接设置撤销。
		required, ok := readNacosStartupRequired(registration)
		if !ok {
			return nil, ErrNacosDiscovery
		}
		file.required = file.required || required
	}
	return file, nil
}

// readNacosServiceBinding 业务作用：只交付当前别名声明的原服务和单集群或全集群范围。
// 参数说明：
// - binding：原服务别名的独立 Nacos 声明。
// 返回：名称和范围可冻结时为 true；多值及未定义字段拒绝。
func readNacosServiceBinding(binding map[string]any) (nanacos.ServiceBinding, bool) {
	var scope nanacos.ServiceBinding
	for key, raw := range binding {
		value, ok := raw.(string)
		switch key {
		case "name":
			if !ok || value == "" {
				return nanacos.ServiceBinding{}, false
			}
			scope.Name = value
		case "cluster":
			if raw == nil {
				continue
			}
			if !ok || value == "" || strings.Contains(value, ",") {
				return nanacos.ServiceBinding{}, false
			}
			scope.Cluster = value
		default:
			return nanacos.ServiceBinding{}, false
		}
	}
	return scope, scope.Name != ""
}

// readNacosStartupRequired 业务作用：为连接或依赖该连接的发布目标冻结首轮确认责任。
// 参数说明：
// - fields：原连接或单一注册目标。
// 返回：显式布尔要求或默认必需。声明的无效类型拒绝。
func readNacosStartupRequired(fields map[string]any) (bool, bool) {
	raw, exists := fields["startup_required"]
	if !exists {
		return true, true
	}
	required, ok := raw.(bool)
	return required, ok
}

// readObservation 业务作用：让请求耗时、轮询和退避共同遵守同一冻结的发现证据时效。
// 参数说明：
// - connection：当前只读来源的原连接声明。
// 返回：能在同一预算确认新证据时为 true。过期、错型或会使轮询跳过有效期的声明拒绝。
func (file *NacosDiscoveryFilePlan) readObservation(connection map[string]any) bool {
	var valid bool
	file.required, valid = readNacosStartupRequired(connection)
	if !valid {
		return false
	}
	options := &file.options
	for _, duration := range []struct {
		key      string
		target   *time.Duration
		fallback time.Duration
	}{
		{
			key:      "request_timeout_ms",
			target:   &options.RequestTimeout,
			fallback: 3 * time.Second,
		},
		{
			key:      "poll_interval_ms",
			target:   &options.PollInterval,
			fallback: 5 * time.Second,
		},
		{
			key:      "idle_timeout_ms",
			target:   &options.IdleTimeout,
			fallback: 30 * time.Second,
		},
	} {
		*duration.target, valid = discoveryRegistrationDuration(connection, duration.key, duration.fallback)
		if !valid {
			return false
		}
	}
	file.connection.source.Timeout = options.RequestTimeout
	options.Snapshot.MaxAge = 15 * time.Second
	options.Snapshot.MaxInstances = nanacos.DefaultManagedInstances
	options.InitialBackoff = time.Second
	options.MaxBackoff = 30 * time.Second
	if raw, exists := connection["snapshot"]; exists {
		fields, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		for key, value := range fields {
			switch key {
			case "max_age_ms":
				options.Snapshot.MaxAge, valid = discoveryRegistrationDuration(fields, key, 0)
			case "stale_if_error_ms":
				number, ok := configUnsigned(value)
				valid = ok && number <= uint64(24*time.Hour/time.Millisecond)
				if valid {
					options.Snapshot.StaleIfError = time.Duration(number) * time.Millisecond
				}
			default:
				return false
			}
			if !valid {
				return false
			}
		}
	}
	if raw, exists := connection["retry"]; exists {
		fields, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		for key := range fields {
			switch key {
			case "initial_backoff_ms":
				options.InitialBackoff, valid = discoveryRegistrationDuration(fields, key, 0)
			case "max_backoff_ms":
				options.MaxBackoff, valid = discoveryRegistrationDuration(fields, key, 0)
			default:
				return false
			}
			if !valid {
				return false
			}
		}
	}
	return options.Snapshot.MaxAge > options.PollInterval+options.RequestTimeout &&
		options.Snapshot.StaleIfError <= options.Snapshot.MaxAge && options.InitialBackoff <= options.MaxBackoff
}

// NewTransport 业务作用：构造当前只读 Nacos 权威使用的独占 HTTP 或私有 TLS 池。
// 参数说明：
// - config：宿主提供的实际 HTTP 调用容量。
// - transport：独立连接、握手与空闲预算。
// 返回：可交给 Open 的真实池，宿主在连接退出后负责关闭。
func (file *NacosDiscoveryFilePlan) NewTransport(config httpclient.Config, transport httpclient.TransportConfig) (*httpclient.Client, error) {
	if file == nil {
		return nil, ErrNacosDiscovery
	}
	return file.connection.NewTransport(config, transport)
}

// Open 业务作用：将同代命名客户端、范围和时效交付共享只读观察，在必需时先核验每个原别名的实际访问权。
// 参数说明：
// - ctx：本次打开及真实必需查询的原期限。
// - transport：负责固定控制面连接和信任的宿主客户端。
// 返回：可以借给 HTTP 及 gRPC 客户端使用的同一具名连接。必需范围在截止前无法核验时不发布，连接由调用方关闭。
func (file *NacosDiscoveryFilePlan) Open(ctx context.Context, transport *httpclient.Client) (*nadisc.Connection, error) {
	if file == nil || ctx == nil {
		return nil, ErrNacosDiscovery
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client, err := file.connection.NewClient(transport)
	if err != nil {
		return nil, errors.Join(ErrNacosDiscovery, err)
	}
	provider, err := nanacos.NewScopedProvider(client, file.services)
	if err != nil {
		return nil, errors.Join(ErrNacosDiscovery, err)
	}
	options := file.options
	options.MaxServices = len(file.services)
	options.MaxConcurrentQueries = min(options.MaxServices, 4)
	connection, err := nadisc.NewConnection(file.connection.qualifier, provider, options)
	if err != nil {
		return nil, errors.Join(ErrNacosDiscovery, err)
	}
	if file.required {
		if err := file.confirmRequired(ctx, provider); err != nil {
			// 构造后尚未交付观察槽，失败时撤回这个连接，不发布已经通过的部分别名。
			_ = connection.Close(context.Background())
			return nil, errors.Join(ErrNacosDiscovery, err)
		}
	}
	if err := ctx.Err(); err != nil {
		_ = connection.Close(context.Background())
		return nil, err
	}
	return connection, nil
}

// confirmRequired 业务作用：在有限首轮启动预算内验证完整别名目录，暂时故障按原退避重新检查整组。
// 参数说明：
// - ctx：宿主本次打开连接的取消及截止时间，未给出截止时间时限制为三十秒。
// - provider：当前文件实际提供的 Nacos 只读权威。
// 返回：每个别名都在同一轮收到完整应答时成功。截止后保留最后一次证据错误及期限分类。
func (file *NacosDiscoveryFilePlan) confirmRequired(ctx context.Context, provider *nanacos.Provider) error {
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	aliases := slices.Sorted(maps.Keys(file.services))
	delay := file.options.InitialBackoff
	timer := time.NewTimer(delay)
	timer.Stop()
	defer timer.Stop()
	for {
		var failure error
		for _, alias := range aliases {
			if _, failure = provider.Observe(ctx, alias); failure != nil {
				break
			}
		}
		if failure == nil {
			return ctx.Err()
		}
		// 部分验证成功不能发布，休眠到原退避时间后从第一项重新取得确权。
		timer.Reset(delay)
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), failure)
		case <-timer.C:
		}
		delay = min(delay*2, file.options.MaxBackoff)
	}
}
