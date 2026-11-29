package main

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"strings"
	"time"

	metrics "nasa/nametrics-core"
	platform "nasa/nametrics-platform"
	"nasa/naml"
	"nasa/napp"
)

var errConfiguration = errors.New("invalid platform configuration")

type observabilityConfig struct {
	Enabled      bool           `naml:"enabled,optional"`
	Identity     identityConfig `naml:"identity,optional"`
	Provisioning provisioning   `naml:"provisioning,optional"`
	Prometheus   map[string]any `naml:"prometheus,optional"`
	Collectors   map[string]any `naml:"collectors,optional"`
}

type identityConfig struct {
	Service     string  `naml:"service_name,optional"`
	Environment string  `naml:"environment,optional"`
	Cluster     string  `naml:"cluster,optional"`
	Instance    string  `naml:"instance_id,optional"`
	Region      *string `naml:"region"`
	Zone        *string `naml:"zone"`
	Version     *string `naml:"service_version"`
}

type provisioning struct {
	Mode      *string          `naml:"mode"`
	Required  bool             `naml:"required,optional"`
	Interval  *uint64          `naml:"reconcile_interval_ms"`
	Timeout   *uint64          `naml:"request_timeout_ms"`
	Lease     *uint64          `naml:"lease_duration_ms"`
	Bindings  platformBindings `naml:"bindings,optional"`
	Discovery discoveryConfig  `naml:"prometheus,optional"`
	Grafana   grafanaConfig    `naml:"grafana,optional"`
}

type platformBindings struct {
	GrafanaEndpoint   *string `naml:"grafana_endpoint"`
	GrafanaToken      *string `naml:"grafana_token_secret"`
	PrometheusURL     *string `naml:"prometheus_url"`
	DockerDNS         *string `naml:"docker_dns"`
	PrometheusConfig  *string `naml:"prometheus_config"`
	PrometheusReload  *string `naml:"prometheus_reload_url"`
	ScrapeTokenFile   *string `naml:"scrape_token_file"`
	ScrapeTokenSecret *string `naml:"scrape_token_secret"`
	KubernetesAPI     *string `naml:"kubernetes_api"`
	KubernetesToken   *string `naml:"kubernetes_token_file"`
	KubernetesCA      *string `naml:"kubernetes_ca_file"`
	Namespace         *string `naml:"namespace"`
	OwnerLock         *string `naml:"owner_lock_file"`
}

type discoveryConfig struct {
	Mode     *platform.DiscoveryMode `naml:"discovery"`
	Job      string                  `naml:"job_name,optional"`
	Scheme   *string                 `naml:"scheme"`
	Interval *uint64                 `naml:"scrape_interval_ms"`
	Timeout  *uint64                 `naml:"scrape_timeout_ms"`
}

type grafanaConfig struct {
	Endpoint     *string          `naml:"endpoint"`
	Token        *string          `naml:"api_token"`
	Organization *uint32          `naml:"organization_id"`
	Folder       string           `naml:"folder,optional"`
	Datasource   datasourceConfig `naml:"datasource,optional"`
	Dashboards   dashboardConfig  `naml:"dashboards,optional"`
	Alerts       alertConfig      `naml:"alert_rules,optional"`
}

type datasourceConfig struct {
	Mode *platform.DatasourceMode `naml:"mode"`
	UID  string                   `naml:"uid,optional"`
	URL  *string                  `naml:"prometheus_url"`
}

type dashboardConfig struct {
	Interfaces    *bool `naml:"interfaces"`
	Mapper        *bool `naml:"mapper"`
	Datasource    *bool `naml:"datasource"`
	Notifications *bool `naml:"notifications"`
}

// platformConfig 业务作用：从应用实际配置冻结当前独立控制器的资源与业务出口合同。
// 参数说明：
// - ctx：静态配置读取及校验预算。
// - source：已按应用优先级装配的配置候选，仅消费观测控制面及相关出口元数据。
// 返回：配置与同代出口计划；非法配置或保留未求值的有效控制面字段时拒绝。
func platformConfig(ctx context.Context, source *naml.Resolution) (observabilityConfig, *napp.ConfigSnapshot, error) {
	var config observabilityConfig
	snapshot, err := napp.NewConfigSnapshot(1, source)
	if err != nil {
		return config, nil, errConfiguration
	}
	value, found, err := source.Lookup(ctx, "grafana.observability")
	if err != nil {
		return config, nil, errConfiguration
	}
	if _, err := snapshot.MetricsScrape(ctx); err != nil {
		return config, nil, errConfiguration
	}
	if !found {
		return config, snapshot, nil
	}
	binder, err := naml.NewBinder(naml.BindOptions{})
	if err != nil {
		return config, nil, errConfiguration
	}
	if _, err := binder.Bind(ctx, value, &config); err != nil {
		return config, nil, errConfiguration
	}
	if config.Enabled && configured(config.Provisioning.Mode, "disabled") == "platform" {
		// 平台资源归属不绑定业务进程的实例主键，有效控制面其余引用必须已经解析。
		node := value.(map[string]any)
		if identity, ok := node["identity"].(map[string]any); ok {
			delete(identity, "instance_id")
		}
		if !resolvedControlValue(node) {
			return config, nil, errConfiguration
		}
	}
	if _, _, _, err := config.Provisioning.budgets(); err != nil {
		return config, nil, err
	}
	return config, snapshot, nil
}

// budgets 业务作用：在接触平台材料前确定能覆盖调和与请求的持有期限。
// 参数说明: 无。
// 返回：合法调和、请求和租约预算，超出范围或租约余量不足时拒绝。
func (p provisioning) budgets() (time.Duration, time.Duration, time.Duration, error) {
	interval := milliseconds(p.Interval, 30*time.Second)
	timeout := milliseconds(p.Timeout, 3*time.Second)
	lease := milliseconds(p.Lease, 120*time.Second)
	if interval < 5*time.Second || interval > 5*time.Minute || timeout < 100*time.Millisecond || timeout > 30*time.Second ||
		lease < max(3*interval, 2*timeout) || lease > time.Hour {
		return 0, 0, 0, errConfiguration
	}
	return interval, timeout, lease, nil
}

// deploymentScope 业务作用：优先使用有效应用名确定平台归属，并固定仅控制器使用的实例身份。
// 参数说明：
// - ctx：查询应用名称的预算。
// - source：本轮已合并的应用配置快照。
// - env：启动时固定的环境来源，仅用作缺失服务名称的后备。
// 返回：经过校验的原部署归属；缺失部署身份或名称类型非法时拒绝。
func (i identityConfig) deploymentScope(ctx context.Context, source *naml.Resolution, env *naml.Environment) (*platform.Scope, error) {
	application := i.Service
	if application == "" {
		name, found, err := source.Lookup(ctx, "application.name")
		if err != nil {
			return nil, errConfiguration
		}
		if found {
			var ok bool
			application, ok = name.(string)
			if !ok {
				return nil, errConfiguration
			}
		} else {
			application, _, _ = env.Lookup("NAFANA_SERVICE_NAME")
		}
	}
	identity, err := metrics.NewIdentity(metrics.IdentityConfig{
		ServiceName:    application,
		Environment:    i.Environment,
		Cluster:        i.Cluster,
		InstanceID:     "platform-controller",
		Region:         i.Region,
		Zone:           i.Zone,
		ServiceVersion: i.Version,
	}, metrics.IdentityDefaults{})
	if err != nil {
		return nil, errConfiguration
	}
	return platform.NewScope(identity)
}

// discoveryPlan 业务作用：用同代出口的认证、路径、时间和端口构造逐实例采集资源。
// 参数说明：
// - ctx：读取配置快照的预算。
// - snapshot：已验证的应用出口和服务端字段。
// - scope：当前控制器已冻结的部署归属。
// - bindings：有效的平台发现和采集授权引用。
// 返回：唯一的主发现计划和主动推送间隔；动态端口、模式矛盾或授权引用缺失时拒绝。
func (p provisioning) discoveryPlan(ctx context.Context, snapshot *napp.ConfigSnapshot, scope *platform.Scope, bindings platformBindings) (*platform.DiscoveryPlan, time.Duration, error) {
	scrape, err := snapshot.MetricsScrape(ctx)
	if err != nil {
		return nil, 0, errConfiguration
	}
	remote, err := snapshot.MetricsRemoteWrite(ctx)
	if err != nil {
		return nil, 0, errConfiguration
	}
	endpoint, _ := scrape.Endpoint()
	scrapeOn, _ := scrape.Enabled()
	remoteOn, _ := remote.Enabled()
	remoteInterval := 10 * time.Second
	if remoteOn {
		schedule, err := remote.Schedule()
		if err != nil {
			return nil, 0, errConfiguration
		}
		remoteInterval = schedule.Interval
	}
	options := platform.DefaultDiscoveryOptions()
	options.Scope = scope
	switch {
	case scrapeOn && remoteOn:
		options.ExportMode = platform.ExportBoth
	case remoteOn:
		options.ExportMode = platform.ExportRemoteWrite
	}
	options.Mode = configured(p.Discovery.Mode, options.Mode)
	options.KubernetesBinding = bindings.KubernetesAPI != nil
	options.Path, options.ExporterTimeout, options.Bearer = endpoint.Path, endpoint.ReadTimeout, endpoint.Authentication
	options.Scheme = configured(p.Discovery.Scheme, options.Scheme)
	options.JobName = p.Discovery.Job
	options.Interval = milliseconds(p.Discovery.Interval, options.Interval)
	options.ScrapeTimeout = milliseconds(p.Discovery.Timeout, options.ScrapeTimeout)
	options.DockerDNS = configured(bindings.DockerDNS, "")
	options.Namespace = configured(bindings.Namespace, "")
	options.TokenFile = configured(bindings.ScrapeTokenFile, "")
	options.TokenSecret = configured(bindings.ScrapeTokenSecret, "")
	if scrapeOn && options.Mode != platform.DiscoveryRemote && endpoint.Listener == napp.MetricsListenerWeb {
		options.Port, options.Path, err = webDiscovery(ctx, snapshot, options.Path)
		if err != nil {
			return nil, 0, err
		}
	} else if endpoint.Bind != nil {
		address, _ := netip.ParseAddrPort(*endpoint.Bind)
		options.Port = address.Port()
	}
	plan, err := platform.NewDiscoveryPlan(options)
	return plan, remoteInterval, err
}

// webDiscovery 业务作用：把受管 Web 的实际固定端口和上下文前缀写入采集路径。
// 参数说明：
// - ctx：读取来源快照的预算。
// - snapshot：同代已验证的应用配置。
// - path：应用发布的相对指标路由。
// 返回：固定非零端口和完整路径；不接受临时端口或不完整前缀。
func webDiscovery(ctx context.Context, snapshot *napp.ConfigSnapshot, path string) (uint16, string, error) {
	var port uint16 = 8080
	if value, found, err := snapshot.Lookup(ctx, "server.port"); err != nil {
		return 0, "", errConfiguration
	} else if found {
		binder, _ := naml.NewBinder(naml.BindOptions{})
		if _, err := binder.Bind(ctx, value, &port); err != nil || port == 0 {
			return 0, "", errConfiguration
		}
	}
	if value, found, err := snapshot.Lookup(ctx, "server.context_path"); err != nil {
		return 0, "", errConfiguration
	} else if found {
		prefix, ok := value.(string)
		if !ok || prefix != "" && (!strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/")) {
			return 0, "", errConfiguration
		}
		path = prefix + path
	}
	return port, path, nil
}

// resolvedControlValue 业务作用：拒绝控制面消费边界内残留的配置引用。
// 参数说明：
// - value：即将交给控制面消费的原节点或叶值。
// 返回：全部节点已求值时为真，不在错误中展开原值。
func resolvedControlValue(value any) bool {
	switch value := value.(type) {
	case string:
		return !strings.Contains(value, "${")
	case map[string]any:
		for _, item := range value {
			if !resolvedControlValue(item) {
				return false
			}
		}
	case []any:
		for _, item := range value {
			if !resolvedControlValue(item) {
				return false
			}
		}
	}
	return true
}

// configured 业务作用：区分平台策略声明缺失和明确零值，保留管理员选择。
// 参数说明：
// - value：从有效配置读取的可选值。
// - fallback：只在该字段未声明时采用的默认值。
// 返回：原声明值或默认值。
func configured[T any](value *T, fallback T) T {
	if value == nil {
		return fallback
	}
	return *value
}

// milliseconds 业务作用：用原毫秒单位交付策略时限，避免溢出把超大配置解释成有效预算。
// 参数说明：
// - value：配置原值，缺失时保留默认时限。
// - fallback：平台默认时限。
// 返回：实际时限或可被后续门禁拒绝的负值。
func milliseconds(value *uint64, fallback time.Duration) time.Duration {
	if value == nil {
		return fallback
	}
	if *value > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return -1
	}
	return time.Duration(*value) * time.Millisecond
}
