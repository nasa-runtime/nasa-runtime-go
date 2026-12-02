package napp

import (
	"context"
	"maps"
	"net"
	"slices"
	"strconv"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
	consul "nasa/nadisc-consul"
	kubernetes "nasa/nadisc-kubernetes"
	"nasa/nanacos"
)

type discoveryStaticInstance struct {
	IP          string            `json:"ip"`
	Port        uint16            `json:"port"`
	Weight      *float64          `json:"weight"`
	Healthy     *bool             `json:"healthy"`
	Enabled     *bool             `json:"enabled"`
	Ephemeral   *bool             `json:"ephemeral"`
	ClusterName *string           `json:"cluster_name"`
	Metadata    map[string]string `json:"metadata"`
}

type discoveryConsulConfig struct {
	APIAddr          string            `json:"api_addr"`
	AgentAddr        *string           `json:"agent_addr"`
	Datacenter       string            `json:"datacenter"`
	Token            string            `json:"token"`
	Anonymous        bool              `json:"allow_anonymous"`
	CAPEM            *string           `json:"ca_pem"`
	Services         map[string]string `json:"services"`
	RequestTimeoutMS uint64            `json:"request_timeout_ms"`
	BlockingWaitMS   uint64            `json:"blocking_wait_ms"`
	MaxResponseBytes int               `json:"max_response_bytes"`
	MaxInstances     int               `json:"max_instances"`
}

type discoveryConsulBinding struct {
	catalog   *consul.Provider
	openAgent func(context.Context) (*consul.Agent, error)
}

type discoveryKubernetesConfig struct {
	Auth struct {
		Mode      string `json:"mode"`
		Path      string `json:"path"`
		Context   string `json:"context"`
		MountPath string `json:"mount_path"`
	} `json:"auth"`
	Namespaces []string `json:"namespaces"`
	Services   map[string]struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		PortName  string `json:"port_name"`
		Family    string `json:"address_family"`
	} `json:"services"`
	RequestTimeoutMS uint64 `json:"request_timeout_ms"`
	WatchTimeoutMS   uint64 `json:"watch_timeout_ms"`
	MaxResponseBytes int    `json:"max_response_bytes"`
	MaxInstances     int    `json:"max_instances"`
	PageSize         int    `json:"page_size"`
}

// openConnection 业务作用：从同代目录构造恰好一个后端，为应用保存其应负责的关闭动作。
// 参数说明：
// - ctx：准备证书、凭据与传输池的期限。
// - name：当前遍历的确定连接名。
// 返回：共享 owner 的来源声明、已取得的独占资源清理动作，以及实际准备错误。
func (runtime *DiscoveryRuntime) openConnection(ctx context.Context, name string) (spec nadisc.ConnectionSpec, closeProvider func(context.Context) error, err error) {
	plan := runtime.plan
	entry, _ := plan.connections[name].(map[string]any)
	provider, _ := entry["provider"].(string)
	var options NacosDiscoveryFilePlan
	if !options.readObservation(entry) {
		return spec, nil, ErrDiscoveryRuntime
	}
	for key, value := range entry {
		switch key {
		case "provider", "startup_required", "request_timeout_ms", "poll_interval_ms", "idle_timeout_ms", "snapshot", "retry", "rest":
		case "static", "dns", "nacos", "consul", "kubernetes":
			if value != nil && key != provider {
				return spec, nil, ErrDiscoveryRuntime
			}
		default:
			return spec, nil, ErrDiscoveryRuntime
		}
	}
	spec = nadisc.ConnectionSpec{
		Name:     name,
		Options:  options.options,
		Required: options.required || plan.required[name],
	}
	spec.Options.Snapshot.MaxInstances = 0
	switch provider {
	case "static", "dns":
		spec.Provider, spec.Services, err = localRuntimeDiscovery(provider, entry[provider])
	case "nacos":
		file, failure := plan.eligibility.NacosDiscoveryConnection(name)
		if failure != nil {
			return spec, nil, failure
		}
		spec.Options.Snapshot.MaxInstances = file.options.Snapshot.MaxInstances
		spec.Services = slices.Sorted(maps.Keys(file.services))
		config := httpclient.DefaultConfig()
		config.Timeout = spec.Options.RequestTimeout
		transport, failure := file.NewTransport(config, httpclient.DefaultTransportConfig())
		if failure != nil {
			return spec, nil, failure
		}
		closeProvider = transport.Close
		client, failure := file.connection.NewClient(transport)
		if failure != nil {
			return spec, closeProvider, failure
		}
		spec.Provider, err = nanacos.NewScopedProvider(client, file.services)
	case "consul":
		binding := &discoveryConsulBinding{}
		spec.Provider, spec.Services, closeProvider, err = consulRuntimeDiscovery(entry[provider], binding)
		runtime.consul[name] = binding
	case "kubernetes":
		spec.Provider, spec.Services, closeProvider, err = kubernetesRuntimeDiscovery(ctx, entry[provider])
	default:
		err = ErrDiscoveryRuntime
	}
	return spec, closeProvider, err
}

// localRuntimeDiscovery 业务作用：将静态实例或受限 DNS 映射绑定到单个发现权威。
// 参数说明：
// - provider：已选定的 static 或 dns。
// - raw：该后端的同代配置对象。
// 返回：实际提供者及已声明的启动检查范围，原始实例不跨连接合并。
func localRuntimeDiscovery(provider string, raw any) (nadisc.Provider, []string, error) {
	if provider == "dns" {
		var cfg struct {
			Services map[string]nadisc.DNSTarget `json:"services"`
		}
		if !decodeDiscoveryRuntimeSection(raw, &cfg) {
			return nil, nil, ErrDiscoveryRuntime
		}
		source, err := nadisc.NewDNSProvider(nil, cfg.Services)
		return source, slices.Sorted(maps.Keys(cfg.Services)), err
	}
	var cfg struct {
		Services map[string][]discoveryStaticInstance `json:"services"`
	}
	if !decodeDiscoveryRuntimeSection(raw, &cfg) || cfg.Services == nil {
		return nil, nil, ErrDiscoveryRuntime
	}
	services := make(map[string][]nadisc.Instance, len(cfg.Services))
	for name, rows := range cfg.Services {
		instances := make([]nadisc.Instance, 0, len(rows))
		for _, row := range rows {
			host, valid := nadisc.CanonicalHost(row.IP)
			if !valid {
				return nil, nil, ErrDiscoveryRuntime
			}
			weight := 1.0
			if row.Weight != nil {
				weight = *row.Weight
			}
			instances = append(instances, nadisc.Instance{
				ID:       net.JoinHostPort(host, strconv.Itoa(int(row.Port))),
				Host:     host,
				Port:     row.Port,
				Healthy:  row.Healthy == nil || *row.Healthy,
				Enabled:  row.Enabled == nil || *row.Enabled,
				Weight:   weight,
				Metadata: row.Metadata,
			})
		}
		services[name] = instances
	}
	source, err := nadisc.NewStaticProvider(services)
	return source, slices.Sorted(maps.Keys(services)), err
}

// consulRuntimeDiscovery 业务作用：给固定数据中心创建独占查询和长监听传输，保持凭据与端点同代。
// 参数说明：
// - raw：当前 consul 后端配置。
// - binding：交给同代注册使用的原目录和写入端点。
// 返回：已装配短查询和 blocking query 的 provider、必需别名及实际连接池关闭责任。
func consulRuntimeDiscovery(raw any, binding *discoveryConsulBinding) (nadisc.Provider, []string, func(context.Context) error, error) {
	cfg := discoveryConsulConfig{
		RequestTimeoutMS: 3000,
		BlockingWaitMS:   10000,
		MaxResponseBytes: 4 << 20,
	}
	if !decodeDiscoveryRuntimeSection(raw, &cfg) || (cfg.Token != "") == cfg.Anonymous {
		return nil, nil, nil, ErrDiscoveryRuntime
	}
	query, validQuery := grpcMilliseconds(cfg.RequestTimeoutMS)
	watch, validWatch := grpcMilliseconds(cfg.BlockingWaitMS)
	if !validQuery || !validWatch || query < time.Millisecond || query > time.Hour ||
		watch < time.Millisecond || watch > 5*time.Minute || cfg.MaxResponseBytes < 1 {
		return nil, nil, nil, ErrDiscoveryRuntime
	}
	config := httpclient.DefaultConfig()
	config.Timeout = query + 2*watch
	config.MaxResponseBytes = cfg.MaxResponseBytes
	var client *httpclient.Client
	var err error
	if cfg.CAPEM == nil {
		client, err = httpclient.NewOwnedClient(config, httpclient.DefaultTransportConfig())
	} else {
		roots, valid := readNacosCA(*cfg.CAPEM)
		if !valid {
			return nil, nil, nil, ErrDiscoveryRuntime
		}
		client, err = httpclient.NewOwnedTLSClient(config, httpclient.DefaultTransportConfig(), roots, nil)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	options := consul.Options{
		Endpoint:         cfg.APIAddr,
		Datacenter:       cfg.Datacenter,
		Services:         cfg.Services,
		AllowAnonymous:   cfg.Anonymous,
		Timeout:          query,
		BlockingWait:     watch,
		MaxResponseBytes: cfg.MaxResponseBytes,
		MaxInstances:     cfg.MaxInstances,
	}
	if cfg.Token != "" {
		options.Token = func(context.Context) (string, error) {
			return cfg.Token, nil
		}
	}
	source, err := consul.New(client, options)
	if err == nil && cfg.AgentAddr != nil {
		binding.catalog = source
		// 写入和一致回查使用同一代凭据及信任根，agent 身份在需要注册时才向真实端点取得。
		binding.openAgent = func(ctx context.Context) (*consul.Agent, error) {
			return consul.NewAgent(ctx, client, consul.AgentOptions{
				Endpoint:       *cfg.AgentAddr,
				Datacenter:     cfg.Datacenter,
				Token:          options.Token,
				AllowAnonymous: cfg.Anonymous,
				Timeout:        query,
			})
		}
	}
	return source, slices.Sorted(maps.Keys(cfg.Services)), client.Close, err
}

// kubernetesRuntimeDiscovery 业务作用：只允许显式 kubeconfig 或集群内的固定凭据源读取 Service 和 EndpointSlice。
// 参数说明：
// - ctx：实际认证文件的读取期限。
// - raw：当前 kubernetes 后端配置。
// 返回：独占的双监听 provider、启动检查范围及其传输回收责任。
func kubernetesRuntimeDiscovery(ctx context.Context, raw any) (nadisc.Provider, []string, func(context.Context) error, error) {
	cfg := discoveryKubernetesConfig{
		RequestTimeoutMS: 3000,
		WatchTimeoutMS:   30000,
	}
	if !decodeDiscoveryRuntimeSection(raw, &cfg) {
		return nil, nil, nil, ErrDiscoveryRuntime
	}
	query, validQuery := grpcMilliseconds(cfg.RequestTimeoutMS)
	watch, validWatch := grpcMilliseconds(cfg.WatchTimeoutMS)
	if !validQuery || !validWatch || query == 0 || watch == 0 {
		return nil, nil, nil, ErrDiscoveryRuntime
	}
	services := make(map[string]kubernetes.ServiceBinding, len(cfg.Services))
	for alias, input := range cfg.Services {
		binding := kubernetes.ServiceBinding{
			Namespace: input.Namespace,
			Name:      input.Name,
			PortName:  input.PortName,
		}
		switch input.Family {
		case "", "both":
			binding.Family = kubernetes.Both
		case "ipv4":
			binding.Family = kubernetes.IPv4
		case "ipv6":
			binding.Family = kubernetes.IPv6
		default:
			return nil, nil, nil, ErrDiscoveryRuntime
		}
		services[alias] = binding
	}
	options := kubernetes.Options{
		Namespaces:       cfg.Namespaces,
		Services:         services,
		Timeout:          query,
		WatchTimeout:     watch,
		MaxResponseBytes: cfg.MaxResponseBytes,
		MaxInstances:     cfg.MaxInstances,
		PageSize:         cfg.PageSize,
	}
	var source *kubernetes.Provider
	var err error
	switch cfg.Auth.Mode {
	case "in_cluster":
		if cfg.Auth.Path != "" || cfg.Auth.Context != "" {
			return nil, nil, nil, ErrDiscoveryRuntime
		}
		source, err = kubernetes.NewInCluster(ctx, cfg.Auth.MountPath, options)
	case "kubeconfig":
		if cfg.Auth.MountPath != "" {
			return nil, nil, nil, ErrDiscoveryRuntime
		}
		source, err = kubernetes.NewFromKubeconfig(ctx, cfg.Auth.Path, cfg.Auth.Context, options)
	default:
		err = ErrDiscoveryRuntime
	}
	if err != nil {
		return nil, nil, nil, err
	}
	return source, slices.Sorted(maps.Keys(services)), source.Close, nil
}
