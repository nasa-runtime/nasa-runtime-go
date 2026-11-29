package napp

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"

	"nasa/nalog"
	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
)

var metricsHTTPComponentPlanFault nalog.EventGate

type MetricsHTTPOptions struct {
	Name           string
	ReaderOwner    string
	ReaderResource string
	Identity       *metrics.Identity
	HTTP           metricHTTP.Config
}

type MetricsHTTPComponentError struct {
	cause error
}

type metricsHTTPComponent struct {
	options  MetricsHTTPOptions
	prepared atomic.Bool
	gate     atomic.Pointer[Gate]
	handler  atomic.Pointer[metricHTTP.Handler]
}

type metricsComponentReader struct {
	ctx      context.Context
	handle   Handle[metrics.Reader]
	limits   metrics.GroupLimits
	identity *metrics.Identity
	gate     *Gate
	reader   metrics.Reader
	cache    *metricsComponentCache
}

type metricsComponentCache struct {
	attempts atomic.Uint64
	last     atomic.Pointer[metricsComponentSnapshot]
}

type metricsComponentSnapshot struct {
	attempt uint64
	data    *metrics.Snapshot
}

type managedMetricsHTTPRoute struct {
	handler *metricHTTP.Handler
	gate    *Gate
}

// DefaultMetricsHTTPOptions 业务作用：为显式应用指标出口提供固定资源名和有限HTTP预算。
// 参数说明: 无。
// 返回：组件名metrics-exporter、读者资源metrics及默认HTTP设置；来源owner必须由宿主填写。
func DefaultMetricsHTTPOptions() MetricsHTTPOptions {
	return MetricsHTTPOptions{
		Name:           "metrics-exporter",
		ReaderResource: MetricsResource,
		HTTP:           metricHTTP.DefaultConfig(),
	}
}

// NewMetricsHTTPComponent 业务作用：把固定读者、可选部署身份和HTTP处理器装配为独立应用资源责任。
// 参数说明：
// - options：单应用使用的组件名、直接依赖的Reader资源、可选固定身份和不含Reader的HTTP配置。
// 返回：Prepare时审计并发布metrics_http资源的组件；声明非法立即拒绝，HTTP与来源合同在Prepare完整验证，不监听或关闭来源。
func NewMetricsHTTPComponent(options MetricsHTTPOptions) (component Component, err error) {
	defer func() {
		if err != nil {
			if event := metricsHTTPComponentPlanFault.Failure(); event.Emit {
				applicationLogger.Warn("Metrics HTTP component declaration rejected", "operation", "metrics_http_component_plan", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		} else if event := metricsHTTPComponentPlanFault.Recovery(); event.Emit {
			applicationLogger.Info("Metrics HTTP component declaration accepted", "operation", "metrics_http_component_plan_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
	}()
	if !validResourceName(options.Name) || !validResourceName(options.ReaderOwner) || !validResourceName(options.ReaderResource) || options.Name == options.ReaderOwner || options.HTTP.Reader != nil {
		return Component{}, ErrResourceInvalid
	}
	options.Name = strings.Clone(options.Name)
	options.ReaderOwner = strings.Clone(options.ReaderOwner)
	options.ReaderResource = strings.Clone(options.ReaderResource)
	// 部署归属与认证保留声明时的原私有状态，后续公开句柄重赋不能切换身份或降为匿名。
	if options.Identity != nil {
		identity := *options.Identity
		options.Identity = &identity
	}
	if options.HTTP.AccessToken != nil {
		token := *options.HTTP.AccessToken
		options.HTTP.AccessToken = &token
	}
	owner := &metricsHTTPComponent{options: options}
	return Component{
		Name:          options.Name,
		Dependencies:  []string{options.ReaderOwner},
		Prepare:       owner.prepare,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
	}, nil
}

// prepare 业务作用：先固定原应用，再在HTTP配置门禁之后绑定原读者并接管处理器，然后发布最小路由接口。
// 参数说明：
// - ctx：原启动预算，元数据和资源借用真实结束前不提前返回。
// - scope：本组件的准备作用域，只能借用声明的原Reader owner。
// 返回：完成完整审计及发布时nil；部分准备失败保留已经取得的处理器供原应用停止和排干，任意错误不被默认格式化展开。
func (o *metricsHTTPComponent) prepare(ctx context.Context, scope *Scope) (err error) {
	defer func() {
		if err != nil && err != context.Canceled && err != context.DeadlineExceeded {
			err = &MetricsHTTPComponentError{cause: err}
		}
	}()
	if !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	if ctx == nil {
		return ErrResourceUseInvalid
	}
	if !o.prepared.CompareAndSwap(false, true) {
		// 同一描述只允许取得一个应用代际，不能把旧处理器改绑到同名新资源。
		return ErrResourceRegistrationClosed
	}
	o.gate.Store(scope.gate)
	handle, err := Lookup[metrics.Reader](scope, o.options.ReaderOwner, o.options.ReaderResource)
	if err != nil {
		return err
	}
	reader := &metricsComponentReader{
		ctx:      ctx,
		handle:   handle,
		limits:   o.options.HTTP.GroupLimits,
		identity: o.options.Identity,
	}
	config := o.options.HTTP
	config.Reader = reader
	handler, err := metricHTTP.NewHandler(config)
	if err != nil {
		return err
	}
	// 发布前先接管停止责任；目录登记或其日志失败也不能遗失已经准备好的处理器。
	o.handler.Store(handler)
	if err := ctx.Err(); err != nil {
		// 停止或启动预算已经结束时不再发布新路由，已取得的处理器仍由原应用收尾。
		return err
	}
	return Provide[http.Handler](scope, MetricsHTTPResource, managedMetricsHTTPRoute{handler: handler})
}

// Catalog 业务作用：在HTTP静态配置与凭据校验后，准备固定原读者和可选部署标签投影。
// 参数说明: 无。
// 返回：一次准备后的固定目标目录，后续只读原合同；失败不交付半成品，不保存启动context到运行期。
func (r *metricsComponentReader) Catalog() (*metrics.Catalog, error) {
	if r.reader != nil {
		return r.reader.Catalog()
	}
	reader, err := BindMetricsReader(r.ctx, r.handle, r.limits)
	if err != nil {
		return nil, err
	}
	var prepared metrics.Reader = reader
	if r.identity != nil {
		config := metrics.DefaultIdentityReaderConfig()
		config.Reader, config.Identity = reader, r.identity
		config.CatalogLimits, config.DomainLimits = r.limits.CatalogLimits, r.limits.DomainLimits
		projected, err := metrics.NewIdentityReader(config)
		if err != nil {
			return nil, err
		}
		prepared = projected
	}
	r.reader = prepared
	r.ctx = nil
	return prepared.Catalog()
}

// Snapshot 业务作用：开放时采用原应用读者；带缓存的统一出口在关闭后只读取最后受检事实。
// 参数说明：
// - ctx：原采集预算。
// - limits：全体样本的累计标签值预算。
// 返回：同一目录的当前或缓存快照。无缓存资格时拒绝关门后的读请求；未取得过样本时交付空快照。
func (r *metricsComponentReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if r.reader == nil {
		return nil, metrics.ErrInvalid
	}
	if r.gate != nil && !r.gate.Ready() {
		// 停机后的业务读者可能访问已经排干的依赖，只允许用已冻结的事实组成尾批。
		if r.cache == nil {
			return nil, ErrNotReady
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if last := r.cache.last.Load(); last != nil {
			size, err := last.data.LabelBytes()
			if err != nil {
				return nil, err
			}
			if size > limits.MaxLabelBytes {
				return nil, metrics.ErrCapacity
			}
			return last.data, nil
		}
		catalog, err := r.reader.Catalog()
		if err != nil {
			return nil, err
		}
		return catalog.FreezeSnapshot(ctx, nil, limits)
	}
	if r.cache == nil {
		return r.reader.Snapshot(ctx, limits)
	}
	attempt := r.cache.attempts.Add(1)
	data, err := r.reader.Snapshot(ctx, limits)
	if err == nil {
		update := &metricsComponentSnapshot{
			attempt: attempt,
			data:    data,
		}
		for {
			last := r.cache.last.Load()
			// 已有更新的成功采集后，迟到的旧采集不能覆盖最终业务事实。
			if last != nil && last.attempt >= attempt || r.cache.last.CompareAndSwap(last, update) {
				break
			}
		}
	}
	return data, err
}

// stopping 业务作用：确认原应用已经撤销资格，避免误复用描述后的清理跨代停止仍开放的原处理器。
// 参数说明: 无。
// 返回：仅原Gate已不可逆关闭时true；没有取得原应用时false，不依赖同名资源查找。
func (o *metricsHTTPComponent) stopping() bool {
	gate := o.gate.Load()
	if gate == nil {
		return false
	}
	gate.mu.RLock()
	stopping := gate.closed
	gate.mu.RUnlock()
	return stopping
}

// stop 业务作用：原应用停止后撤销处理器新采集，不等待读者、网络或生命周期日志。
// 参数说明: 无。
// 返回：无I/O保护；部分准备尚无处理器时无动作，不关闭借入来源。
func (o *metricsHTTPComponent) stop() {
	if !o.stopping() {
		return
	}
	if handler := o.handler.Load(); handler != nil {
		handler.StopAdmission()
	}
}

// drain 业务作用：在原应用停机期限内观察处理器真实请求和停止日志，保护后续来源关闭顺序。
// 参数说明：
// - ctx：应用首次确定的共享停机预算，重试不续期。
// 返回：实际排干正常时nil；等待失败保留依赖，未取得处理器或原应用仍开放时不影响其它应用责任。
func (o *metricsHTTPComponent) drain(ctx context.Context) error {
	if !o.stopping() {
		return nil
	}
	if handler := o.handler.Load(); handler != nil {
		return handler.Wait(ctx)
	}
	return nil
}

// ServeHTTP 业务作用：向资源消费者只交付HTTP处理，不扩大为处理器停止、排干或读者关闭控制权。
// 参数说明：
// - writer：宿主响应接口及其实际写入责任。
// - request：原请求和预算。
// 返回：沿原处理器同步响应，不暴露原Handler指针。
func (r managedMetricsHTTPRoute) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if r.gate != nil && !r.gate.Ready() {
		// 受管出口与应用共享准入，提前挂载或开始停机时不得借入指标来源。
		http.Error(writer, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	r.handler.ServeHTTP(writer, request)
}

// Error 业务作用：使应用阶段与报告默认诊断不展开来源元数据错误或凭据内容。
// 参数说明: 无。
// 返回：固定准备失败摘要，不自动解包原错误。
func (e *MetricsHTTPComponentError) Error() string {
	return "napp: metrics HTTP component preparation failed"
}

// Cause 业务作用：让授权宿主显式读取原准备失败原因，同时阻止日志自动递归执行外部错误方法。
// 参数说明: 无。
// 返回：原始错误引用，可能含业务或凭据来源材料；nil错误返回nil，调用者自行决定后续识别与展示。
func (e *MetricsHTTPComponentError) Cause() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// GoString 业务作用：详细格式化同样保持原准备错误私有。
// 参数说明: 无。
// 返回：固定错误摘要。
func (e *MetricsHTTPComponentError) GoString() string {
	return e.Error()
}
