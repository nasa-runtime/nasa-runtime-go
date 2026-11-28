package napp

import (
	"context"
	"maps"
	"slices"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

const restClientsConfigPath = "rest_clients"

// RESTClientsPlan 持有从同一配置快照验证的启用 REST 客户端定义。
type RESTClientsPlan struct {
	specs       []restClientSpec
	declaration any
	exists      bool
}

// RESTClientsRegistration 固定本地 DNS 解析器和自定义发现的确切资源身份。
type RESTClientsRegistration struct {
	DNSResolver     nadisc.DNSResolver
	CustomProviders map[string]RESTDiscoveryResource
}

// RESTDiscoveryResource 指向原应用组件登记的 nadisc.Provider，不移交发现源关闭权。
type RESTDiscoveryResource struct {
	Owner string
	Name  string
}

type restClientSpec struct {
	name          string
	provider      string
	providerRef   string
	globalDefault bool
	services      map[string][]restServiceEndpoint
	options       RESTClientOptions
}

type restServiceEndpoint struct {
	host string
	port uint16
}

// RESTClientsPlan 业务作用：把同一快照中的具名 REST 配置及其路由来源冻结为独立计划。
// 参数说明：
// - ctx：整组配置复制和验证的启动预算。
// 返回：启用项按名称排序的不可变计划；根缺失表示空计划，无效结构时整组拒绝。
func (s *ConfigSnapshot) RESTClientsPlan(ctx context.Context) (*RESTClientsPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		return nil, ErrConfigSnapshotInvalid
	}
	if ctx == nil {
		return nil, ErrRESTClientPlan
	}
	snapshot := *s
	value, exists, err := snapshot.Lookup(ctx, restClientsConfigPath)
	if err != nil {
		return nil, err
	}
	specs := make([]restClientSpec, 0)
	if exists {
		specs, err = parseRESTClientsConfig(ctx, value)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &RESTClientsPlan{
		specs:       specs,
		declaration: value,
		exists:      exists,
	}, nil
}

// Names 业务作用：交付计划中实际启用的业务身份，便于宿主选择指定客户端。
// 参数说明: 无。
// 返回：按名称排序的新副本。
func (p *RESTClientsPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}

// Initializer 业务作用：用同一个冻结计划和明确 DNS 来源装配应用出站运行态。
// 参数说明：
// - registration：可选 DNS 解析器及 custom 引用对应的确切资源归属。
// 返回：可用于独立 Service 和有限 Batch 的初始化器，不在声明阶段拨号。
func (p *RESTClientsPlan) Initializer(registration RESTClientsRegistration) (Initializer, error) {
	if p == nil || p.specs == nil || len(registration.CustomProviders) > maxApplicationRESTClients ||
		registration.DNSResolver != nil && nilResourceValue(registration.DNSResolver) {
		return Initializer{}, ErrRESTClientPlan
	}
	resolver := registration.DNSResolver
	plans := make([]applicationRESTDefinition, 0, len(p.specs))
	for _, spec := range p.specs {
		var custom RESTDiscoveryResource
		if spec.provider == "custom" {
			custom = registration.CustomProviders[spec.providerRef]
			if !validResourceName(custom.Owner) || !validResourceName(custom.Name) {
				// 自定义引用必须绑定一个已授权的组件和资源，不能按相似名称猜测来源。
				return Initializer{}, ErrRESTClientPlan
			}
		}
		plans = append(plans, applicationRESTDefinition{
			name:          spec.name,
			globalDefault: spec.globalDefault,
			open: func(ctx context.Context, scope *Scope) (applicationRESTConnection, error) {
				return spec.open(ctx, scope, resolver, custom)
			},
		})
	}
	return restClientsInitializer(plans), nil
}

// parseRESTClientsConfig 业务作用：识别冻结的 REST 名称和启用规则，保证整个目录可以作为单次应用准备。
// 参数说明：
// - ctx：同批声明处理的共同取消范围。
// - value：配置中 rest_clients 的原节点。
// 返回：全部有效的启用项，未知字段或任一结构错误拒绝，不向外部发现或 HTTP 请求。
func parseRESTClientsConfig(ctx context.Context, value any) ([]restClientSpec, error) {
	fields, ok := value.(map[string]any)
	if !ok || len(fields) > maxApplicationRESTClients {
		return nil, ErrRESTClientPlan
	}
	result := make([]restClientSpec, 0, len(fields))
	var hasDefault bool
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spec, enabled, err := parseRESTClientConfig(ctx, fields[name])
		if err != nil {
			return nil, err
		}
		if enabled {
			if !validRESTClientName(name) {
				return nil, ErrRESTClientPlan
			}
			if hasDefault && spec.globalDefault {
				// 在任何资源接管前拒绝歧义，不能按配置名称的排序静默改选进程默认出口。
				return nil, ErrRESTClientPlan
			}
			hasDefault = hasDefault || spec.globalDefault
			spec.name = name
			result = append(result, spec)
		}
	}
	return result, nil
}

// parseRESTClientConfig 业务作用：验证一个客户端的严格配置语义，独立选择普通 HTTP 或明确的发现能力。
// 参数说明：
// - ctx：解析服务和端点表的同一范围。
// - value：本名称下的原定义。
// 返回：启用项的完整计划或禁用状态；维护独立的总预算、连接预算和服务额度。
func parseRESTClientConfig(ctx context.Context, value any) (restClientSpec, bool, error) {
	fields, ok := value.(map[string]any)
	if !ok {
		return restClientSpec{}, false, ErrRESTClientPlan
	}
	options := DefaultRESTClientOptions()
	spec := restClientSpec{provider: "external"}
	var enabled, hasReference bool
	flags := map[string]*bool{
		"enabled":        &enabled,
		"global_default": &spec.globalDefault,
	}
	timeout := uint64(options.HTTP.Timeout / time.Millisecond)
	connect := uint64(options.Transport.ConnectTimeout / time.Millisecond)
	capacity := uint64(options.HTTP.MaxServices)
	numbers := map[string]*uint64{
		"timeout_ms":         &timeout,
		"connect_timeout_ms": &connect,
		"max_services":       &capacity,
	}
	for name, raw := range fields {
		switch {
		case flags[name] != nil:
			flag, ok := raw.(bool)
			if !ok {
				return restClientSpec{}, false, ErrRESTClientPlan
			}
			*flags[name] = flag
		case numbers[name] != nil:
			if raw != nil {
				number, ok := configUnsigned(raw)
				if !ok {
					return restClientSpec{}, false, ErrRESTClientPlan
				}
				*numbers[name] = number
			}
		case name == "provider":
			if raw != nil {
				var ok bool
				spec.provider, ok = raw.(string)
				if !ok {
					return restClientSpec{}, false, ErrRESTClientPlan
				}
			}
		case name == "provider_ref":
			if raw != nil {
				var ok bool
				spec.providerRef, ok = raw.(string)
				if !ok {
					return restClientSpec{}, false, ErrRESTClientPlan
				}
				hasReference = true
			}
		case name == "services":
			var err error
			spec.services, err = parseRESTServiceTable(ctx, raw)
			if err != nil {
				return restClientSpec{}, false, err
			}
		default:
			return restClientSpec{}, false, ErrRESTClientPlan
		}
	}
	if !enabled {
		// 禁用项只参与类型校验，不分配命名池、发现来源或默认资格。
		return restClientSpec{}, false, nil
	}
	if timeout < 1 || timeout > 300000 || connect < 1 || connect > 300000 ||
		capacity < 1 || capacity > httpclient.MaxServices || uint64(len(spec.services)) > capacity {
		return restClientSpec{}, false, ErrRESTClientPlan
	}
	if hasReference != (spec.provider == "custom") {
		return restClientSpec{}, false, ErrRESTClientPlan
	}
	switch spec.provider {
	case "external":
		if len(spec.services) != 0 {
			return restClientSpec{}, false, ErrRESTClientPlan
		}
	case "static", "dns":
		if err := spec.validateServices(); err != nil {
			return restClientSpec{}, false, err
		}
	case "custom":
		if len(spec.services) != 0 || !validRESTClientName(spec.providerRef) {
			return restClientSpec{}, false, ErrRESTClientPlan
		}
	default:
		return restClientSpec{}, false, ErrRESTClientPlan
	}
	options.HTTP.Timeout = time.Duration(timeout) * time.Millisecond
	options.Transport.ConnectTimeout = time.Duration(connect) * time.Millisecond
	options.HTTP.MaxServices = int(capacity)
	spec.options = options
	return spec, true, nil
}

// parseRESTServiceTable 业务作用：将原配置解析为有限的服务及独立主机和端口字段，保留精确端点身份。
// 参数说明：
// - ctx：此服务表的实际配置解析期限。
// - value：原 services 映射。
// 返回：具有完整结构的服务表，未知字段、空节点或非法数字类型直接拒绝。
func parseRESTServiceTable(ctx context.Context, value any) (map[string][]restServiceEndpoint, error) {
	fields, ok := value.(map[string]any)
	if !ok || len(fields) > httpclient.MaxServices {
		return nil, ErrRESTClientPlan
	}
	result := make(map[string][]restServiceEndpoint, len(fields))
	for name, list := range fields {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries, ok := list.([]any)
		if !ok {
			return nil, ErrRESTClientPlan
		}
		endpoints := make([]restServiceEndpoint, 0, len(entries))
		for _, entry := range entries {
			endpoint, ok := entry.(map[string]any)
			if !ok || len(endpoint) != 2 {
				return nil, ErrRESTClientPlan
			}
			host, hostOK := endpoint["host"].(string)
			port, portOK := configUnsigned(endpoint["port"])
			if !hostOK || !portOK || port > 65535 {
				return nil, ErrRESTClientPlan
			}
			endpoints = append(endpoints, restServiceEndpoint{
				host: host,
				port: uint16(port),
			})
		}
		result[name] = endpoints
	}
	return result, nil
}
