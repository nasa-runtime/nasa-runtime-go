// Package main 从应用配置启动独立的观测平台调和进程。
package main

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"nasa/nabase/httpclient"
	platform "nasa/nametrics-platform"
	"nasa/naml"
	"nasa/napp"
)

const serviceAccountDirectory = "/var/run/secrets/kubernetes.io/serviceaccount/"

// main 业务作用：运行独立观测控制面，接收宿主关闭信号并排干真实资源写入。
// 参数说明: 无。
// 返回：正常取消或一次收敛以进程成功退出；配置和 required 调和失败以非零退出。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "nafana controller:", err)
		os.Exit(1)
	}
}

// run 业务作用：取得有效配置后裁决平台启停，只有开启时才授予控制面独立的连接和写入资源。
// 参数说明：
// - ctx：启动配置读取及独立控制器运行的生命周期。
// - arguments：主应用配置路径及可选的 --once。
// 返回：停用、正常停机或一次成功调和时成功，活动配置或必需调和失败时返回脱敏错误。
func run(ctx context.Context, arguments []string) error {
	if len(arguments) == 0 || len(arguments) > 2 || len(arguments) == 2 && arguments[1] != "--once" || arguments[0] == "" {
		return errors.New("usage: nafana-controller <application.yaml> [--once]")
	}
	env, err := naml.CaptureEnvironment()
	if err != nil {
		return errBootstrap
	}
	source, err := loadConfiguration(ctx, arguments[0], env)
	if err != nil {
		return err
	}
	config, snapshot, err := platformConfig(ctx, source)
	if err != nil {
		return err
	}
	// 启用判定晚于 profile、远端和环境覆盖，以最终配置决定是否解析材料或取得平台写入权。
	if !config.Enabled || configured(config.Provisioning.Mode, "disabled") == "disabled" {
		return nil
	}
	return config.reconcile(ctx, source, snapshot, env, len(arguments) == 2)
}

// reconcile 业务作用：为同一部署创建完整控制面生命周期并按顺序归还凭据、连接和权威。
// 参数说明：
// - ctx：一次或周期调和的生命周期。
// - source：已完成控制面配置和材料声明装配的原配置。
// - snapshot：与原配置同代的应用出口和受管 Web 字段。
// - env：启动时确定的独占平台 binding 环境。
// - once：是否执行一次调和并返回真实确认结果。
// 返回：已成功收敛、正常关停或策略拒绝；失败路径同样归还已获得的资源。
func (c observabilityConfig) reconcile(ctx context.Context, source *naml.Resolution, snapshot *napp.ConfigSnapshot, env *naml.Environment, once bool) (err error) {
	p := c.Provisioning
	interval, timeout, lease, err := p.budgets()
	if err != nil {
		return err
	}
	scope, err := c.Identity.deploymentScope(ctx, source, env)
	if err != nil {
		return err
	}
	bindings := p.Bindings.withEnvironment(env)
	if bindings.KubernetesAPI != nil {
		if err := bindings.withServiceAccount(ctx); err != nil {
			return err
		}
	}
	discovery, remoteInterval, err := p.discoveryPlan(ctx, snapshot, scope, bindings)
	if err != nil {
		return err
	}
	alert, err := platform.NewRulePlan(discovery, p.Grafana.Alerts.options(), remoteInterval)
	if err != nil {
		return err
	}
	dashboardOptions := platform.DefaultDashboardOptions()
	dashboardOptions.DatasourceMode = configured(p.Grafana.Datasource.Mode, dashboardOptions.DatasourceMode)
	dashboardOptions.DatasourceUID = p.Grafana.Datasource.UID
	dashboardOptions.Interfaces = configured(p.Grafana.Dashboards.Interfaces, dashboardOptions.Interfaces)
	dashboardOptions.Mapper = configured(p.Grafana.Dashboards.Mapper, dashboardOptions.Mapper)
	dashboardOptions.Datasource = configured(p.Grafana.Dashboards.Datasource, dashboardOptions.Datasource)
	dashboardOptions.Notifications = configured(p.Grafana.Dashboards.Notifications, dashboardOptions.Notifications)
	dashboard, err := platform.NewDashboardPlan(scope, dashboardOptions)
	if err != nil {
		return err
	}
	locator := configured(p.Grafana.Token, configured(bindings.GrafanaToken, ""))
	material, err := resolveGrafanaToken(ctx, source, env, locator)
	if err != nil {
		return err
	}
	defer material.Destroy()

	requests := httpclient.DefaultConfig()
	requests.Timeout = timeout
	grafanaClient, err := httpclient.NewOwnedClient(requests, httpclient.DefaultTransportConfig())
	if err != nil {
		return errConfiguration
	}
	defer func() {
		err = errors.Join(err, grafanaClient.Close(context.Background()))
	}()
	authority, closeAuthority, err := bindAuthority(ctx, bindings, scope, requests, platform.KubernetesOptions{
		ReconcileInterval: interval,
		RequestTimeout:    timeout,
		LeaseDuration:     lease,
	})
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, closeAuthority())
	}()

	grafana, err := platform.NewGrafanaReconciler(platform.GrafanaOptions{
		Authority:      authority,
		Client:         grafanaClient,
		Endpoint:       configured(p.Grafana.Endpoint, configured(bindings.GrafanaEndpoint, "")),
		OrganizationID: configured(p.Grafana.Organization, 1),
		Folder:         p.Grafana.Folder,
		DatasourceURL:  configured(p.Grafana.Datasource.URL, configured(bindings.PrometheusURL, "")),
		Dashboards:     dashboard,
		Alerts:         alert,
		Token:          material.Copy,
	})
	if err != nil {
		return err
	}
	options := platform.ControllerOptions{
		Authority:         authority,
		Discovery:         discovery,
		Grafana:           grafana,
		ReconcileInterval: interval,
		Required:          p.Required,
	}
	if mode, _ := discovery.Mode(); mode == platform.DiscoveryDockerDNS {
		options.Prometheus, err = platform.NewPrometheusPublisher(platform.PrometheusPublisherOptions{
			Discovery:  discovery,
			Authority:  authority,
			Client:     grafanaClient,
			ConfigFile: configured(bindings.PrometheusConfig, ""),
			ReloadURL:  configured(bindings.PrometheusReload, ""),
		})
		if err != nil {
			return err
		}
	}
	controller, err := platform.NewController(options)
	if err != nil {
		return err
	}
	if once {
		return controller.Reconcile(ctx)
	}
	return controller.Run(ctx)
}

// withEnvironment 业务作用：只用发布约定的环境 binding 补齐未声明的平台授权。
// 参数说明：
// - env：进程启动时冻结的环境来源。
// 返回：固定平台连接和材料引用；显式配置优先于同名环境值。
func (b platformBindings) withEnvironment(env *naml.Environment) platformBindings {
	for _, field := range []struct {
		value **string
		key   string
	}{
		{
			value: &b.GrafanaEndpoint,
			key:   "NAFANA_GRAFANA_ENDPOINT",
		},
		{
			value: &b.GrafanaToken,
			key:   "NAFANA_GRAFANA_TOKEN_SECRET",
		},
		{
			value: &b.PrometheusURL,
			key:   "NAFANA_PROMETHEUS_URL",
		},
		{
			value: &b.DockerDNS,
			key:   "NAFANA_DOCKER_DNS",
		},
		{
			value: &b.PrometheusConfig,
			key:   "NAFANA_PROMETHEUS_CONFIG",
		},
		{
			value: &b.PrometheusReload,
			key:   "NAFANA_PROMETHEUS_RELOAD_URL",
		},
		{
			value: &b.ScrapeTokenFile,
			key:   "NAFANA_SCRAPE_TOKEN_FILE",
		},
		{
			value: &b.ScrapeTokenSecret,
			key:   "NAFANA_SCRAPE_TOKEN_SECRET",
		},
		{
			value: &b.KubernetesAPI,
			key:   "NAFANA_KUBERNETES_API",
		},
		{
			value: &b.KubernetesToken,
			key:   "NAFANA_KUBERNETES_TOKEN_FILE",
		},
		{
			value: &b.KubernetesCA,
			key:   "NAFANA_KUBERNETES_CA_FILE",
		},
		{
			value: &b.Namespace,
			key:   "POD_NAMESPACE",
		},
		{
			value: &b.OwnerLock,
			key:   "NAFANA_OWNER_LOCK_FILE",
		},
	} {
		if *field.value == nil {
			if value, have, _ := env.Lookup(field.key); have {
				*field.value = &value
			}
		}
	}
	if b.KubernetesAPI == nil {
		if host, present, _ := env.Lookup("KUBERNETES_SERVICE_HOST"); present {
			port, present, _ := env.Lookup("KUBERNETES_SERVICE_PORT_HTTPS")
			if !present {
				port = "443"
			}
			address := "https://" + net.JoinHostPort(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), port)
			b.KubernetesAPI = &address
		}
	}
	return b
}

// withServiceAccount 业务作用：为已明确选用 Kubernetes API 的控制器补齐标准 ServiceAccount 投射位置。
// 参数说明：
// - ctx：命名空间文件读取与复验的预算。
// 返回：保留显式覆盖并补全 token、CA 与作用命名空间；没有合法命名空间来源时失败。
func (b *platformBindings) withServiceAccount(ctx context.Context) error {
	if b.KubernetesToken == nil {
		token := serviceAccountDirectory + "token"
		b.KubernetesToken = &token
	}
	if b.KubernetesCA == nil {
		ca := serviceAccountDirectory + "ca.crt"
		b.KubernetesCA = &ca
	}
	if b.Namespace == nil {
		value, err := mountedMaterial(ctx, serviceAccountDirectory+"namespace", 256)
		if err != nil {
			return err
		}
		defer clear(value)
		namespace := strings.TrimSpace(string(value))
		b.Namespace = &namespace
	}
	return nil
}

// bindAuthority 业务作用：取得共享文件 owner，或为固定 Kubernetes 命名空间冻结独立 lease 传输和信任。
// 参数说明：
// - ctx：获取控制材料和构造传输的原预算。
// - bindings：本部署已选择的平台权限、命名空间和材料位置。
// - scope：当前控制器唯一部署归属。
// - requests：控制面 HTTP 预算。
// - options：同一控制器的 Kubernetes 租约周期及单次预算。
// 返回：同一权威和负责真实排干的关闭回调；信任或材料无效时释放已创建资源。
func bindAuthority(ctx context.Context, bindings platformBindings, scope *platform.Scope, requests httpclient.Config, options platform.KubernetesOptions) (platform.Authority, func() error, error) {
	if bindings.KubernetesAPI == nil {
		// 非集群部署以同一文件 inode 取得排他权，平台动作在原句柄关闭前持续复验。
		authority, err := platform.OpenFileAuthority(scope, configured(bindings.OwnerLock, ""))
		if err != nil {
			return nil, nil, err
		}
		return authority, authority.Close, nil
	}
	certificate, err := mountedMaterial(ctx, configured(bindings.KubernetesCA, ""), 1<<20)
	if err != nil {
		return nil, nil, err
	}
	defer clear(certificate)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certificate) {
		return nil, nil, errCredential
	}
	tokenPath := configured(bindings.KubernetesToken, "")
	readToken := func(ctx context.Context) ([]byte, error) {
		return mountedMaterial(ctx, tokenPath, 4096)
	}
	token, err := readToken(ctx)
	defer clear(token)
	if err != nil || len(token) == 0 || invalidBearer(token) {
		return nil, nil, errCredential
	}
	// Kubernetes 私有 CA 与 ServiceAccount 只交给 Kubernetes 连接，Grafana 和 Prometheus 保留原有信任域。
	client, err := httpclient.NewOwnedTLSClient(requests, httpclient.DefaultTransportConfig(), roots, nil)
	if err != nil {
		return nil, nil, errCredential
	}
	options.Scope = scope
	options.Client = client
	options.Endpoint = configured(bindings.KubernetesAPI, "")
	options.Namespace = configured(bindings.Namespace, "")
	options.Token = readToken
	authority, err := platform.NewKubernetesAuthority(options)
	if err != nil {
		_ = client.Close(context.Background())
		return nil, nil, err
	}
	return authority, func() error {
		return errors.Join(authority.Close(), client.Close(context.Background()))
	}, nil
}
