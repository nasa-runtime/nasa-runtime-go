package napp

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"nasa/nabase/httpclient"
	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
)

const (
	MetricsRemoteWriteResource   = "metrics_remote_write"
	MetricsScrapeAddressResource = "metrics_scrape_address"
	MetricsSystemResource        = "metrics_system"
	MetricsInterfacesResource    = "metrics_interfaces"
	MetricsSQLResource           = "metrics_sql"
)

// MetricsExporterOptions 指定同一配置代的管理出口及其原来源。
type MetricsExporterOptions struct {
	Name           string
	ReaderOwner    string
	ReaderResource string
	// HTTPServerOwner 选择同一应用已接管的 HTTP 监听运输统计。
	HTTPServerOwner string
	// SQLSourceOwners 是借入观测的受管 SQL 或 SQLite 来源组件名，最多 64 个。
	SQLSourceOwners []string
	// SQLMapperOwners 是在准备期登记原 Mapper 指标的组件名，最多 64 个。
	SQLMapperOwners  []string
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
	options    MetricsExporterOptions
	prepared   atomic.Bool
	gate       atomic.Pointer[Gate]
	run        atomic.Pointer[metricsExporterRun]
	handler    atomic.Pointer[metricHTTP.Handler]
	readerPlan *metricsExporterReaderPlan
	scrape     *metricHTTP.Config
	webRoute   *metricsWebRoute
	reader     metrics.Reader
	rawReader  *metrics.Collector
	otlp       bool
	system     *metrics.ResourceCollector
	interfaces *applicationInterfaceMetrics
	sqlMetrics *metrics.Collector
	remote     *metricsRemoteWriteState
	writer     *metricHTTP.RemoteWriter
	client     *httpclient.Client
	listener   net.Listener
	server     *http.Server
}

type metricsExporterReaderPlan struct {
	scope       *Scope
	limits      metrics.GroupLimits
	concurrency int
	identity    *metrics.Identity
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

type managedSystemMetrics struct {
	metrics.Reader
}

// DefaultMetricsExporterOptions 业务作用：为应用观测装配提供通用资源名和有限输出预算。
// 参数说明: 无。
// 返回：原指标资源名及默认抓取配置。宿主须显式提供配置与适用的身份缺省值，可声明业务来源 owner。
func DefaultMetricsExporterOptions() MetricsExporterOptions {
	return MetricsExporterOptions{
		Name:           "metrics-exporter",
		ReaderResource: MetricsResource,
		HTTP:           metricHTTP.DefaultConfig(),
	}
}

// NewMetricsExporterComponent 业务作用：让应用统一持有抓取、推送、固定部署身份与同一采集来源的生命周期。
// 参数说明：
// - options：固定配置代、可选业务与命名 HTTP/SQL 观测来源、身份缺省值及不含 Reader 或手工认证的 HTTP 预算。
// 返回：待 Prepare 的组件。无效声明立即拒绝，此时不借用来源、绑定监听或读取凭据。
func NewMetricsExporterComponent(options MetricsExporterOptions) (Component, error) {
	if !validResourceName(options.Name) || options.ReaderOwner != "" && (!validResourceName(options.ReaderOwner) || !validResourceName(options.ReaderResource)) ||
		options.HTTPServerOwner != "" && (!validResourceName(options.HTTPServerOwner) || options.HTTPServerOwner == options.Name) ||
		options.Name == options.ReaderOwner || options.Config == nil || options.Config.version == 0 ||
		options.HTTP.Reader != nil || options.HTTP.AccessToken != nil || len(options.SQLSourceOwners) > maxSQLMetricSources || len(options.SQLMapperOwners) > maxSQLMetricSources {
		return Component{}, ErrMetricsScrapeConfigInvalid
	}
	frozen := *options.Config
	options.Config = &frozen
	options.SQLSourceOwners = slices.Clone(options.SQLSourceOwners)
	options.SQLMapperOwners = slices.Clone(options.SQLMapperOwners)
	var dependencies []string
	if options.ReaderOwner != "" {
		dependencies = []string{options.ReaderOwner}
	}
	if options.HTTPServerOwner != "" && options.HTTPServerOwner != options.ReaderOwner {
		dependencies = append(dependencies, options.HTTPServerOwner)
	}
	for _, names := range [][]string{options.SQLSourceOwners, options.SQLMapperOwners} {
		seen := make(map[string]struct{}, len(names))
		for _, name := range names {
			if !validResourceName(name) || name == options.Name {
				return Component{}, ErrSQLMetricsBinding
			}
			if _, duplicate := seen[name]; duplicate {
				return Component{}, ErrSQLMetricsBinding
			}
			seen[name] = struct{}{}
			if !slices.Contains(dependencies, name) {
				dependencies = append(dependencies, name)
			}
		}
	}
	owner := &metricsExporterOwner{options: options}
	return Component{
		Name:          options.Name,
		Dependencies:  dependencies,
		Prepare:       owner.prepare,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
		Close:         owner.close,
	}, nil
}

// prepare 业务作用：冻结同代出口计划、凭据和身份，保留原监听责任，等待全部初始化器发布实际指标来源。
// 参数说明：
// - ctx：同一应用的启动预算。
// - scope：本组件可登记的原应用范围，仅借用声明的来源 owner。
// 返回：分别准备启用的系统采样和外部出口。部分取得的资源在应用原停机流程归还。
func (o *metricsExporterOwner) prepare(ctx context.Context, scope *Scope) error {
	if ctx == nil || !validResourceScope(scope) || !o.prepared.CompareAndSwap(false, true) {
		return ErrResourceInvalid
	}
	o.gate.Store(scope.gate)
	scrape, remote, err := prepareMetricsExportPlans(ctx, o.options.Config)
	if err != nil {
		return err
	}
	if err := o.prepareSystemMetrics(ctx, scope); err != nil {
		return err
	}
	if err := o.prepareInterfaceMetrics(ctx, scope); err != nil {
		return err
	}
	if err := o.prepareSQLMetrics(ctx, scope, scrape.endpoint.MaxConcurrentRequests); err != nil {
		return err
	}
	o.readerPlan = &metricsExporterReaderPlan{
		scope:       scope,
		limits:      o.options.HTTP.GroupLimits,
		concurrency: scrape.endpoint.MaxConcurrentRequests,
	}
	if !scrape.enabled && !remote.enabled {
		return o.registerMetricExport(ctx, scope)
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
	o.readerPlan.identity = identity
	if scrape.enabled {
		if err := o.prepareScrape(ctx, scope, scrape, config); err != nil {
			return err
		}
	}
	return o.registerMetricExport(ctx, scope)
}

// registerMetricExport 业务作用：让本代遥测初始化器能选定已准备的应用采集目录。
// 参数说明：
// - ctx：原启动期限。
// - scope：当前出口所属的唯一应用范围。
// 返回：只向原应用登记成功。停止优先或准备预算已耗尽时不发布。
func (o *metricsExporterOwner) registerMetricExport(ctx context.Context, scope *Scope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	scope.gate.mu.RLock()
	defer scope.gate.mu.RUnlock()
	if scope.gate.closed {
		// 应用已停止准备时不再向初始化器交付新的指标采集来源。
		return ErrClosed
	}
	scope.directory.mu.Lock()
	scope.directory.metricExports = append(scope.directory.metricExports, o)
	scope.directory.mu.Unlock()
	return nil
}

// prepareSystemMetrics 业务作用：独立准备当前进程资源缓存，使业务组件可在关闭外送时继续观察本地指标。
// 参数说明：
// - ctx：原配置与登记期限。
// - scope：只允许在原应用 owner 内登记缓存视图。
// 返回：启用的缓存以只读 Reader 登记，关闭或未知时不启动采样或取得网络副作用。
func (o *metricsExporterOwner) prepareSystemMetrics(ctx context.Context, scope *Scope) error {
	config, err := o.options.Config.MetricsCollectors(ctx)
	if err != nil {
		return err
	}
	o.system, err = metrics.NewResourceCollector(config)
	if err != nil || o.system == nil {
		return err
	}
	return Provide[metrics.Reader](scope, MetricsSystemResource, managedSystemMetrics{Reader: o.system})
}

// prepareMetricReader 业务作用：把用户指标与内核缓存登记到同一固定目录和采集槽，供本代全部出口使用。
// 参数说明：
// - ctx：本次元数据借用和变换期限。
// - scope：固定应用和声明的业务来源依赖。
// - limits：整个合并目录及许可标签预算。
// - concurrency：全部出口合计允许的实际读取并发。
// 返回：同一受检 Reader。冲突、完整容量不足或来源不可用时拒绝准备。
func (o *metricsExporterOwner) prepareMetricReader(ctx context.Context, scope *Scope, limits metrics.GroupLimits, concurrency int) (*metrics.Collector, error) {
	health, err := newMetricsExporterHealth(o)
	if err != nil {
		return nil, err
	}
	readers := []metrics.Reader{health}
	var handles []Handle[metrics.Reader]
	if o.options.HTTPServerOwner != "" {
		handle, err := Lookup[metrics.Reader](scope, o.options.HTTPServerOwner, HTTPServerMetricsResource)
		if err != nil {
			return nil, err
		}
		// 捕获同一监听的本地只读源；即使停止业务，最后一批统计也无需再次借用套接字。
		if err := handle.Use(ctx, func(source metrics.Reader) error {
			readers = append(readers, source)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	alreadySelected := o.options.ReaderOwner == o.options.HTTPServerOwner && o.options.ReaderResource == HTTPServerMetricsResource
	if o.options.ReaderOwner != "" && !alreadySelected {
		handle, err := Lookup[metrics.Reader](scope, o.options.ReaderOwner, o.options.ReaderResource)
		if err != nil {
			return nil, err
		}
		handles = append(handles, handle)
	}
	if o.options.ReaderOwner != serviceNotificationsComponent || o.options.ReaderResource != NotificationMetricsResource {
		handle, err := lookupServiceNotificationMetricSource(scope)
		if err != nil {
			return nil, err
		}
		if handle.owner != nil {
			handles = append(handles, handle)
		}
	}
	for _, handle := range handles {
		if native, ok := handle.value.(serviceNotificationMetrics); o.otlp && ok && native.gate == scope.gate {
			// 原通知组件只交付同代队列统计，排干后仍可读取最后处理结果而不调用渠道。
			readers = append(readers, native.Reader)
			continue
		}
		source := &metricsComponentReader{
			ctx:    ctx,
			handle: handle,
			limits: limits,
			gate:   scope.gate,
		}
		if o.otlp {
			source.cache = new(metricsComponentCache)
		}
		readers = append(readers, source)
	}
	if o.system != nil {
		readers = append(readers, o.system)
	}
	if o.interfaces != nil {
		readers = append(readers, o.interfaces)
	}
	if o.sqlMetrics != nil {
		readers = append(readers, o.sqlMetrics)
	}
	scope.directory.mu.Lock()
	schema := scope.directory.schemaMetrics
	objects := scope.directory.objectMetrics
	grpc := scope.directory.grpcMetrics
	crypto := slices.Clone(scope.directory.cryptoMetrics)
	rateLimits := slices.Clone(scope.directory.rateLimits)
	scope.directory.mu.Unlock()
	if schema != nil {
		// 只有本应用已经完成初始化的 Registry 才能随统一出口发布原 HTTP 和缓存事实。
		if o.otlp {
			readers = append(readers, schema.reader)
		} else {
			readers = append(readers, schema)
		}
	}
	if objects != nil {
		// 对象指标使用同一应用已经接管的原池；出口不会重新连接、探测或持有存储凭据。
		if o.otlp {
			readers = append(readers, objects.reader)
		} else {
			readers = append(readers, objects)
		}
	}
	if grpc != nil {
		// 采集沿原监听的固定目录，即使停机后读取最终会计也无需借用业务端口。
		readers = append(readers, grpc)
	}
	for _, source := range crypto {
		// 同代密码读者只采集已沉淀的本地阶段事实，尾批无需重新启用授权路由或借用存储。
		if o.otlp {
			readers = append(readers, source.reader)
		} else {
			readers = append(readers, source)
		}
	}
	if len(rateLimits) != 0 {
		// 配额尾批直接读取原应用已经确认的本地计数，无需重新借用已停止的 Redis 来源。
		reader, err := newRateLimitMetricsReader(rateLimits)
		if err != nil {
			return nil, err
		}
		readers = append(readers, reader)
	}
	// 采集槽覆盖全部原来源与合并终态，避免任何出口绕开实际并发上限。
	return metrics.NewCollector(metrics.CollectorConfig{
		Readers:       readers,
		GroupLimits:   limits,
		MaxConcurrent: concurrency,
	})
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

// prepareScrape 业务作用：保留原抓取配置和路由，按监听归属选择发布给 Web 宿主或绑定独立端口。
// 参数说明：
// - ctx：原启动期限，绑定仍受宿主取消影响。
// - scope：本组件可发布的原资源范围。
// - plan：原代的抓取路径和监听归属。
// - config：包含已验证抓取凭据的同代有限配置，采集器在原启动屏障内挂接。
// 返回：对应路由资源已登记，专用监听只绑定，绑定失败拒绝启动。
func (o *metricsExporterOwner) prepareScrape(ctx context.Context, scope *Scope, plan *metricsScrapeState, config metricHTTP.Config) error {
	o.scrape = &config
	route := http.HandlerFunc(o.serveScrape)
	if plan.endpoint.Listener == MetricsListenerWeb {
		if err := Provide[http.Handler](scope, MetricsHTTPResource, route); err != nil {
			return err
		}
		original, err := Lookup[http.Handler](scope, scope.name, MetricsHTTPResource)
		if err != nil {
			return err
		}
		binding, err := BindMetricsHTTP(ctx, original)
		if err != nil {
			return err
		}
		// 只交付原资源的借用凭据，使同代 Web 在启动屏障内选择真实出口并保留其排干。
		o.webRoute = &metricsWebRoute{
			path:    plan.endpoint.Path,
			binding: binding,
		}
		return nil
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

// serveScrape 业务作用：通过全应用开放门禁后才把抓取交给已经核对全部来源的原处理器。
// 参数说明：
// - writer：原同步 HTTP 响应。
// - request：原抓取请求及调用期限。
// 返回：准备未完成或已经关闸时返回 503；开放期间沿原认证、采集与输出预算处理。
func (o *metricsExporterOwner) serveScrape(writer http.ResponseWriter, request *http.Request) {
	gate, handler := o.gate.Load(), o.handler.Load()
	if gate == nil || handler == nil || !gate.Ready() {
		// 监听和 Web 路由虽已登记，只有实际目录已冻结且当前仍开放才允许采集。
		http.Error(writer, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	handler.ServeHTTP(writer, request)
}

// start 业务作用：启动前审计完整展开序列的容量，并保留等候原应用开放的运行责任。
// 参数说明：
// - ctx：应用当前启动期限，运行在独立可取消上下文中。
// 返回：容量不足时拒绝应用启动。成功仅登记等待者，采集和专用监听在共享 Gate 开放后启动。
func (o *metricsExporterOwner) start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.interfaces != nil {
		// 所有初始化器已通过准备屏障，先绑定本应用实际命令代次，再开放任何抓取或推送。
		if err := o.interfaces.bindRuntime(); err != nil {
			return err
		}
	}
	if plan := o.readerPlan; plan != nil {
		if plan.identity != nil || o.otlp {
			// 初始化全部完成后审计原目录。容量或命名冲突失败时不开放出口。
			reader, err := o.prepareMetricReader(ctx, plan.scope, plan.limits, plan.concurrency)
			if err != nil {
				return err
			}
			o.rawReader = reader
			if plan.identity != nil {
				o.reader, err = metrics.NewIdentityReader(metrics.IdentityReaderConfig{
					Reader:        reader,
					Identity:      plan.identity,
					ProcessID:     rand.Text(),
					CatalogLimits: plan.limits.CatalogLimits,
					DomainLimits:  plan.limits.DomainLimits,
				})
				if err != nil {
					return err
				}
			}
		}
		o.readerPlan = nil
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
	if o.scrape != nil {
		config := *o.scrape
		config.Reader = o.reader
		handler, err := metricHTTP.NewHandler(config)
		if err != nil {
			return err
		}
		// 只有整份目录和处理器均可用才发布，原应用随后才允许抓取进入。
		o.handler.Store(handler)
		o.scrape = nil
	}
	if o.writer == nil && o.listener == nil && o.system == nil {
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
	if o.system != nil {
		if err := o.system.Start(run.ctx); err == nil {
			// 缓存读取与系统调用独立；出口关闭后仍须等待在途系统读取归还原任务。
			defer func() {
				_ = o.system.Wait(context.Background())
			}()
		} else if run.ctx.Err() == nil {
			applicationLogger.Warn("Metrics resource collection rejected activation", "operation", "metrics_system_activation")
		}
	}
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
	if run := o.run.Load(); run != nil {
		run.cancel()
	}
	if o.system != nil {
		o.system.StopAdmission()
	}
	if handler := o.handler.Load(); handler != nil {
		handler.StopAdmission()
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
	if handler := o.handler.Load(); handler != nil {
		if err := handler.Wait(ctx); err != nil {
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
	handler http.Handler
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
