package napp

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"nasa/nabase/httpclient"
	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
)

const (
	MetricsRemoteWriteResource   = "metrics_remote_write"
	MetricsScrapeAddressResource = "metrics_scrape_address"
)

// MetricsExporterOptions 指定同一配置代的管理出口及其唯一的原来源。
type MetricsExporterOptions struct {
	Name             string
	ReaderOwner      string
	ReaderResource   string
	Config           *ConfigSnapshot
	IdentityDefaults metrics.IdentityDefaults
	HTTP             metricHTTP.Config
}

// MetricsRemoteWriteStatus 提供受管推送出口的只读实际状态，不交付停止或配置信任权限。
type MetricsRemoteWriteStatus interface {
	// Snapshot 业务作用：观察已激活推送出口的排队和确认事实。
	// 参数说明: 无。
	// 返回：当前统计。原应用尚未激活或出口尚未交付时拒绝。
	Snapshot() (metricHTTP.RemoteWriteStats, error)
}

type metricsExporterOwner struct {
	options  MetricsExporterOptions
	prepared atomic.Bool
	gate     atomic.Pointer[Gate]
	run      atomic.Pointer[metricsExporterRun]
	handler  *metricHTTP.Handler
	reader   *metrics.Collector
	remote   *metricsRemoteWriteState
	writer   *metricHTTP.RemoteWriter
	client   *httpclient.Client
	listener net.Listener
	server   *http.Server
}

type metricsExporterRun struct {
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	exporter atomic.Pointer[metricHTTP.RemoteWriteExporter]
}

type metricsRemoteStatusView struct {
	owner *metricsExporterOwner
}

// DefaultMetricsExporterOptions 业务作用：为应用观测装配提供通用资源名和有限输出预算。
// 参数说明: 无。
// 返回：原指标资源名及默认抓取配置。宿主须显式提供配置、来源 owner 与必要身份缺省值。
func DefaultMetricsExporterOptions() MetricsExporterOptions {
	return MetricsExporterOptions{
		Name:           "metrics-exporter",
		ReaderResource: MetricsResource,
		HTTP:           metricHTTP.DefaultConfig(),
	}
}

// NewMetricsExporterComponent 业务作用：让应用统一持有抓取、推送、固定部署身份与同一采集来源的生命周期。
// 参数说明：
// - options：固定配置代、显式来源依赖、身份缺省值与不含 Reader 或手工认证的 HTTP 预算。
// 返回：待 Prepare 的组件。无效声明立即拒绝，此时不借用来源、绑定监听或读取凭据。
func NewMetricsExporterComponent(options MetricsExporterOptions) (Component, error) {
	if !validResourceName(options.Name) || !validResourceName(options.ReaderOwner) || !validResourceName(options.ReaderResource) ||
		options.Name == options.ReaderOwner || options.Config == nil || options.Config.version == 0 ||
		options.HTTP.Reader != nil || options.HTTP.AccessToken != nil {
		return Component{}, ErrMetricsScrapeConfigInvalid
	}
	frozen := *options.Config
	options.Config = &frozen
	owner := &metricsExporterOwner{options: options}
	return Component{
		Name:          options.Name,
		Dependencies:  []string{options.ReaderOwner},
		Prepare:       owner.prepare,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
		Close:         owner.close,
	}, nil
}

// prepare 业务作用：先冻结并校验同代计划、凭据和身份，再取得原采集及监听责任，供启动阶段审计。
// 参数说明：
// - ctx：同一应用的启动预算。
// - scope：本组件可登记的原应用范围，仅借用声明的来源 owner。
// 返回：启用的出口与可用资源已准备。停用无外部动作，部分取得的资源在应用原停机流程归还。
func (o *metricsExporterOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || !o.prepared.CompareAndSwap(false, true) {
		return ErrResourceInvalid
	}
	o.gate.Store(scope.gate)
	scrape, remote, err := prepareMetricsExportPlans(ctx, o.options.Config)
	if err != nil || !scrape.enabled && !remote.enabled {
		return err
	}
	config := o.options.HTTP
	if config.SnapshotLimits.MaxLabelBytes < 1 || config.SnapshotLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes {
		return metrics.ErrCapacity
	}
	identity, err := o.options.Config.MetricsIdentity(ctx, o.options.IdentityDefaults)
	if err != nil {
		return err
	}
	if scrape.enabled {
		config, err = (&MetricsScrapePlan{state: scrape}).HTTPConfig(ctx, config)
		if err != nil {
			return err
		}
	}
	if remote.enabled {
		remote.schedule.SnapshotLimits = config.SnapshotLimits
		if err := o.prepareRemote(ctx, scope, remote); err != nil {
			return err
		}
	}
	handle, err := Lookup[metrics.Reader](scope, o.options.ReaderOwner, o.options.ReaderResource)
	if err != nil {
		return err
	}
	reader := &metricsComponentReader{
		ctx:      ctx,
		handle:   handle,
		limits:   config.GroupLimits,
		identity: identity,
		process:  rand.Text(),
		gate:     scope.gate,
	}
	// 两个出口共享原读者和采集槽，推送周期不能突破抓取配置声明的最大实际采集数。
	o.reader, err = metrics.NewCollector(metrics.CollectorConfig{
		Readers:       []metrics.Reader{reader},
		GroupLimits:   config.GroupLimits,
		MaxConcurrent: scrape.endpoint.MaxConcurrentRequests,
	})
	if err != nil {
		return err
	}
	if scrape.enabled {
		config.Reader = o.reader
		return o.prepareScrape(ctx, scope, scrape, config)
	}
	return ctx.Err()
}

// prepareRemote 业务作用：固定独占传输、验证原代推送凭据并登记只读观察入口。
// 参数说明：
// - ctx：原准备阶段预算。
// - scope：本组件登记范围。
// - plan：已冻结的同代推送设置。
// 返回：未联网的发送能力和受管客户端。失败不触发尝试，已取得客户端留给原关闭流程。
func (o *metricsExporterOwner) prepareRemote(ctx context.Context, scope *Scope, plan *metricsRemoteWriteState) error {
	config, transport := httpclient.DefaultConfig(), httpclient.DefaultTransportConfig()
	config.Timeout = plan.timeout
	config.MaxInFlight = 1
	transport.ConnectTimeout = plan.timeout
	transport.TLSHandshakeTimeout = plan.timeout
	client, err := httpclient.NewOwnedClient(config, transport)
	if err != nil {
		return err
	}
	// 安全装配可能在凭据或资源登记阶段失败，先保留原客户端的关闭权。
	o.client = client
	writer, err := (&MetricsRemoteWritePlan{state: plan}).Writer(ctx, client)
	if err != nil {
		return err
	}
	o.writer, o.remote = writer, plan
	return Provide[MetricsRemoteWriteStatus](scope, MetricsRemoteWriteResource, metricsRemoteStatusView{owner: o})
}

// prepareScrape 业务作用：准备原抓取路由，按监听归属选择发布给 Web 宿主或绑定独立端口。
// 参数说明：
// - ctx：原启动期限，绑定仍受宿主取消影响。
// - scope：本组件可发布的原资源范围。
// - plan：原代的抓取路径和监听归属。
// - config：包含共享采集器和已验证抓取凭据的有限配置。
// 返回：处理器及对应资源已登记，专用监听只绑定、不接收 HTTP 请求，绑定失败拒绝启动。
func (o *metricsExporterOwner) prepareScrape(ctx context.Context, scope *Scope, plan *metricsScrapeState, config metricHTTP.Config) error {
	handler, err := metricHTTP.NewHandler(config)
	if err != nil {
		return err
	}
	o.handler = handler
	route := managedMetricsHTTPRoute{
		handler: handler,
		gate:    scope.gate,
	}
	if plan.endpoint.Listener == MetricsListenerWeb {
		return Provide[http.Handler](scope, MetricsHTTPResource, route)
	}
	address := "127.0.0.1:9464"
	if plan.endpoint.Bind != nil {
		address = *plan.endpoint.Bind
	} else if plan.platformBind {
		address = "0.0.0.0:9464"
	}
	// 在开放前占有原端口，绑定失败不能发布半可用出口或退回其它端口。
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address)
	if err != nil {
		return errors.Join(ErrMetricsScrapeConfigInvalid, err)
	}
	o.listener = listener
	o.server = &http.Server{
		Handler: dedicatedMetricsRoute{
			path:    plan.endpoint.Path,
			handler: route,
		},
		ReadHeaderTimeout: plan.endpoint.ReadTimeout,
		WriteTimeout:      plan.endpoint.ReadTimeout,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	return Provide(scope, MetricsScrapeAddressResource, listener.Addr().String())
}

// start 业务作用：启动前审计完整展开序列的容量，并保留等候原应用开放的运行责任。
// 参数说明：
// - ctx：应用当前启动期限，运行在独立可取消上下文中。
// 返回：容量不足时拒绝应用启动。成功仅登记等待者，采集和专用监听在共享 Gate 开放后启动。
func (o *metricsExporterOwner) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.writer != nil {
		catalog, err := o.reader.Catalog()
		if err != nil {
			return err
		}
		series, err := catalog.WorstCaseSeries()
		if err != nil {
			return err
		}
		if series > o.remote.limits.MaxSeries {
			// 完整展开的预留序列必须能进入一批，不能截断族后仍把出口标记为就绪。
			return metrics.ErrRemoteWriteCapacity
		}
	}
	if o.writer == nil && o.listener == nil {
		return nil
	}
	lifetime, cancel := context.WithCancel(context.WithoutCancel(ctx))
	run := &metricsExporterRun{
		ctx:    lifetime,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	o.run.Store(run)
	go o.runAfterActivation(run, o.gate.Load())
	return nil
}

// runAfterActivation 业务作用：等候同代业务准入后开放观测任务，隔离常驻运行与已结束的启动 context。
// 参数说明：
// - run：本应用拥有的独立退出责任。
// - gate：唯一共享准入和原开放通知。
// 返回：实际发送与独立监听循环均退出后，发布该运行责任的终态。
func (o *metricsExporterOwner) runAfterActivation(run *metricsExporterRun, gate *Gate) {
	defer close(run.done)
	select {
	case <-run.ctx.Done():
		return
	case <-gate.Activation():
	}
	if !gate.Ready() || run.ctx.Err() != nil {
		// 开放通知不能覆盖随后发生的保护或关停，失权后不建立新活动。
		return
	}
	var serverDone chan struct{}
	if o.server != nil {
		serverDone = make(chan struct{})
		go o.serveMetrics(serverDone)
	}
	if o.writer != nil {
		exporter, err := o.writer.Start(run.ctx, o.reader, o.remote.schedule)
		if err == nil {
			run.exporter.Store(exporter)
			_ = exporter.Wait(context.Background())
		} else if run.ctx.Err() == nil {
			applicationLogger.Warn("Metrics remote writer rejected activation", "operation", "metrics_remote_write_activation")
		}
	}
	if serverDone != nil {
		<-serverDone
	}
}

// serveMetrics 业务作用：运行独立抓取监听，在终态日志完成后归还监听循环责任。
// 参数说明：
// - done：原监听循环实际退出通知。
// 返回：监听终止时交付退出。运行期监听失效只记录固定诊断，不修改业务就绪。
func (o *metricsExporterOwner) serveMetrics(done chan<- struct{}) {
	defer close(done)
	if err := o.server.Serve(o.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		applicationLogger.Warn("Dedicated metrics listener exited", "operation", "metrics_dedicated_listener_exit")
	}
}

// stopping 业务作用：只允许原应用已保护时执行关闭回调，拒绝同一描述被其它应用清理。
// 参数说明: 无。
// 返回：原 Gate 已永久关闭时成功，未取得 Gate 时拒绝。
func (o *metricsExporterOwner) stopping() bool {
	gate := o.gate.Load()
	if gate == nil {
		return false
	}
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	return gate.closed
}

// stop 业务作用：同步撤销抓取与采集资格，触发推送出口按独立预算排干原队列。
// 参数说明: 无。
// 返回：不等待依赖或套接字，不产生新的资源关闭责任。
func (o *metricsExporterOwner) stop() {
	if !o.stopping() {
		return
	}
	if o.handler != nil {
		o.handler.StopAdmission()
	}
	if run := o.run.Load(); run != nil {
		run.cancel()
	}
}

// drain 业务作用：关闭专用连接的新增准入并验证抓取、推送和来源真实退出，保护运行依赖。
// 参数说明：
// - ctx：原应用固定停机预算，超时不释放仍在使用的依赖。
// 返回：所有已进入活动实际结束时成功，观察失败保留关闭责任。
func (o *metricsExporterOwner) drain(ctx context.Context) error {
	if !o.stopping() {
		return nil
	}
	if o.server != nil {
		if err := o.server.Shutdown(ctx); err != nil {
			return err
		}
	}
	if o.handler != nil {
		if err := o.handler.Wait(ctx); err != nil {
			return err
		}
	}
	if run := o.run.Load(); run != nil {
		select {
		case <-run.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// close 业务作用：在应用确认实际排干以后归还自己拥有的监听和发送连接，不关闭借用来源。
// 参数说明: 无。
// 返回：合并原关闭结果。已由 HTTP 服务关闭的监听保持成功。
func (o *metricsExporterOwner) close() error {
	if !o.stopping() {
		return nil
	}
	var err error
	if o.listener != nil {
		if closeErr := o.listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			err = closeErr
		}
	}
	if o.client != nil {
		err = errors.Join(err, o.client.Close(context.Background()))
	}
	return err
}

// Snapshot 业务作用：向本应用消费者交付实际推送统计，不暴露发送器或原凭据。
// 参数说明: 无。
// 返回：快照或出口尚未激活错误。
func (view metricsRemoteStatusView) Snapshot() (metricHTTP.RemoteWriteStats, error) {
	if run := view.owner.run.Load(); run != nil {
		if exporter := run.exporter.Load(); exporter != nil {
			return exporter.Snapshot()
		}
	}
	return metricHTTP.RemoteWriteStats{}, ErrNotReady
}

type dedicatedMetricsRoute struct {
	path    string
	handler managedMetricsHTTPRoute
}

// ServeHTTP 业务作用：为专用监听匹配确切抓取路径，沿原准入及认证再访问指标。
// 参数说明：
// - writer：专用服务器提供的原响应接口。
// - request：原网络请求，路径由 URL 保留的编码形式裁决。
// 返回：匹配时进入抓取处理，其它路径返回 404，不接触采集来源。
func (route dedicatedMetricsRoute) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.URL.EscapedPath() != route.path {
		http.NotFound(writer, request)
		return
	}
	route.handler.ServeHTTP(writer, request)
}
