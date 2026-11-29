// Package namapper_pgsql 提供固定来源、静态声明与同源事务绑定的PostgreSQL强类型查询、同步逐行结果流及DML命令。
// 查询按冻结模式选择原同源事务或固定来源普通池，写命令要求事务；解码、关闭与诊断完成前保留责任。
package namapper_pgsql

import (
	"context"
	"errors"

	core "nasa/namapper-core"
	"nasa/natx"
)

var ErrInvalid = errors.New("namapper-pgsql: invalid PostgreSQL declaration")
var ErrDriverUnsupported = errors.New("namapper-pgsql: unsupported PostgreSQL source driver")
var ErrMethodMismatch = errors.New("namapper-pgsql: method does not match bound PostgreSQL operation")

type ClientConfig struct {
	Source         *natx.Source
	Catalog        *core.MapperMethodCatalog
	SlowThresholds *core.MapperSlowThresholds
	SlowLogPolicy  *core.MapperSlowLogPolicy
	ErrorLogPolicy *core.MapperErrorLogPolicy
	AlertPolicy    *core.MapperAlertPolicy
	WaitLogPolicy  *natx.ConnectionWaitLogPolicy
	WaitObserver   *natx.ConnectionWaitObserver
}

type Client struct {
	state *clientState
}

type clientState struct {
	source      natx.Source
	identity    natx.SourceIdentity
	catalog     core.MapperMethodCatalog
	observer    *core.MapperCallObserver
	database    *core.MapperDatabaseObserver
	streams     *core.MapperStreamObserver
	cacheEvents *core.MapperCacheObserver
	slowLog     core.MapperSlowLogPolicy
	errorLog    core.MapperErrorLogPolicy
	alerts      *core.MapperAlertPolicy
	waitLog     natx.ConnectionWaitLogPolicy
	waitMonitor natx.ConnectionWaitMonitor
}

// NewClient 业务作用：冻结实际PostgreSQL来源与静态方法目录，禁止读写按名称回退到默认池或同名新代际。
// 参数说明：
// - ctx：独立启动context，不得携带事务或独占会话；只用于控制资格及日志元数据。
// - config：固定Source与目录，可选原目录慢政策或独立阈值但不同时声明；错误政策绑定原目录，通知政策须共用完整慢阈值，等待政策及完整观察域绑定原Source，nil通知不创建队列或窗口。
// 返回：固定来源client；无效对象、不支持的实际驱动或非独立context拒绝，不建立额外连接或安装全局状态。
func NewClient(ctx context.Context, config ClientConfig) (*Client, error) {
	if ctx == nil || config.Source == nil || config.Catalog == nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	source, catalog := *config.Source, *config.Catalog
	var thresholds *core.MapperSlowThresholds
	if config.SlowThresholds != nil {
		frozen := *config.SlowThresholds
		thresholds = &frozen
	}
	var slowLog *core.MapperSlowLogPolicy
	if config.SlowLogPolicy != nil {
		frozen := *config.SlowLogPolicy
		slowLog = &frozen
	}
	var errorLog *core.MapperErrorLogPolicy
	if config.ErrorLogPolicy != nil {
		frozen := *config.ErrorLogPolicy
		errorLog = &frozen
	}
	var alerts *core.MapperAlertPolicy
	if config.AlertPolicy != nil {
		frozen := *config.AlertPolicy
		alerts = &frozen
	}
	var waitLog *natx.ConnectionWaitLogPolicy
	if config.WaitLogPolicy != nil {
		frozen := *config.WaitLogPolicy
		waitLog = &frozen
	}
	var waitObserver *natx.ConnectionWaitObserver
	if config.WaitObserver != nil {
		frozen := *config.WaitObserver
		waitObserver = &frozen
	}
	identity := source.Identity()
	if identity.Generation == 0 {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
		observePreparation(ctx, false)
		return nil, ErrDriverUnsupported
	}
	// 阈值与输出必须来自同一份原目录政策，拒绝双重声明，且在宿主context回调前冻结资格。
	if slowLog != nil && thresholds != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if slowLog == nil {
		var err error
		slowLog, err = core.NewMapperSlowLogPolicy(&catalog, thresholds, core.DefaultMapperSlowLogConfig())
		if err != nil {
			observePreparation(ctx, false)
			return nil, ErrInvalid
		}
	}
	thresholds, err := slowLog.Thresholds(&catalog)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	// 通知来源与慢定义先于宿主context回调冻结，同名目录或不同阈值不能借用原输出权限。
	if alerts != nil && alerts.ValidateThresholds(&catalog, thresholds) != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	// 错误政策与慢政策都必须先于宿主context回调绑定原权限，不能在回调后接受公开句柄替换。
	if errorLog == nil {
		var err error
		errorLog, err = core.NewMapperErrorLogPolicy(&catalog, core.DefaultMapperErrorLogConfig())
		if err != nil {
			observePreparation(ctx, false)
			return nil, ErrInvalid
		}
	}
	if err := errorLog.ValidateCatalog(&catalog); err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if waitLog == nil {
		var err error
		config := natx.DefaultConnectionWaitLogConfig()
		waitLog, err = natx.NewConnectionWaitLogPolicy(&source, config, config)
		if err != nil {
			observePreparation(ctx, false)
			return nil, ErrInvalid
		}
	}
	// 等待政策只能属于实际承担取池责任的原Source，不能用同名新来源或目录身份替代。
	if err := waitLog.ValidateSource(&source); err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if waitObserver == nil {
		waitObserver, err = natx.NewConnectionWaitObserver(&source)
		if err != nil {
			observePreparation(ctx, false)
			return nil, ErrInvalid
		}
	}
	// 完整统计与日志都必须跟随同一个真实来源，不能按同名目录拼接获取责任。
	waitMonitor, err := natx.NewConnectionWaitMonitor(&source, waitObserver, waitLog)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observePreparation(ctx, false)
		return nil, err
	}
	observer, err := core.NewMapperCallObserver(&catalog)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	database, err := core.NewMapperDatabaseObserverWithSlowThresholds(&catalog, thresholds)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	streams, err := core.NewMapperStreamObserverWithSlowThresholds(&catalog, thresholds)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	cacheEvents, err := core.NewMapperCacheObserver(&catalog)
	if err != nil {
		observePreparation(ctx, false)
		return nil, ErrInvalid
	}
	client := &Client{state: &clientState{
		source:      source,
		identity:    identity,
		catalog:     catalog,
		observer:    observer,
		database:    database,
		streams:     streams,
		cacheEvents: cacheEvents,
		slowLog:     *slowLog,
		errorLog:    *errorLog,
		alerts:      alerts,
		waitLog:     *waitLog,
		waitMonitor: *waitMonitor,
	}}
	observePreparation(ctx, true)
	queryLogger.InfoContext(ctx, "PostgreSQL Mapper source bound", "operation", "client_bound", "source_generation", identity.Generation)
	return client, nil
}

// SlowLogs 业务作用：读取已选择为慢事件的方法输出许可与冷却抑制，不把它们当作实际写入成功或所有慢执行总量。
// 参数说明: 无。
// 返回：原政策独立快照；启用的执行错误事件不进入本政策，停用错误事件时可按慢阈值选择，显式共享政策的client共享许可计数，零值client拒绝。
func (c *Client) SlowLogs() ([]core.MapperSlowLogSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.slowLog.Snapshot()
}

// ErrorLogs 业务作用：读取原方法及固定分类的实际驱动和映射错误日志许可，不把许可当成实际交付。
// 参数说明: 无。
// 返回：原政策独立快照；显式共享政策的client共享冷却，入口拒绝与关闭保护诊断不消耗该政策，零值拒绝。
func (c *Client) ErrorLogs() ([]core.MapperErrorLogSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.errorLog.Snapshot()
}

// WaitLogs 业务作用：读取原来源的固定等待日志许可，不把取池等待混入方法SQL或流Active统计。
// 参数说明: 无。
// 返回：原等待政策两个类别的独立快照，普通池使用Mapper用途，事务路径使用独立Direct槽类别；显式共享政策共享窗口和累计，零值拒绝。
func (c *Client) WaitLogs() ([]natx.ConnectionWaitLogSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.waitLog.Snapshot()
}

// ConnectionWaits 业务作用：分别读取原来源完整SDK取池及实际事务槽获取统计，和日志许可、方法SQL及流Active隔离。
// 参数说明: 无。
// 返回：五个固定独立快照，普通池产生Mapper取池样本，原事务产生Direct槽的成功或busy样本但不重复取池；显式共享原observer时包含其它使用者，默认client独立，零值拒绝。
func (c *Client) ConnectionWaits() ([]natx.ConnectionWaitSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.waitMonitor.Snapshot()
}

// WaitMetricsSource 业务作用：为本client实际使用的完整取池统计创建固定Reader，默认观察域也能显式接入指标出口。
// 参数说明：
// - config：等待指标的完整目录和标签域预算，Observers必须为空，不能重绑本client的来源。
// 返回：持有原观察域的独立Reader，包含显式共享该域的其它使用者；零值client拒绝，不执行SQL或接管生命周期。
func (c *Client) WaitMetricsSource(config natx.ConnectionWaitMetricsConfig) (*natx.ConnectionWaitMetricsSource, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.waitMonitor.MetricsSource(config)
}

// Rejections 业务作用：读取本client原观察域实际记录的执行前拒绝，默认观察域无需另建统计。
// 参数说明: 无。
// 返回：七个固定原因的独立快照，包含共享原observer的其它使用者；零值client拒绝，不增加SQL或获取样本。
func (c *Client) Rejections() ([]natx.ConnectionRejectionSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.waitMonitor.Rejections()
}

// RejectionMetricsSource 业务作用：为本client实际使用的原拒绝观察域创建独立指标Reader。
// 参数说明：
// - config：完整目录和标签预算，Observers必须为空，不能重绑来源或观察域。
// 返回：固定原观察域的Reader，保留七类零值及共享事实；零值client或外部目录拒绝，不接管来源生命周期。
func (c *Client) RejectionMetricsSource(config natx.ConnectionRejectionMetricsConfig) (*natx.ConnectionRejectionMetricsSource, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.waitMonitor.RejectionMetricsSource(config)
}

// Calls 业务作用：读取本client固定目录的逻辑调用快照，不把查询声明或缓存路径伪装成物理SQL指标。
// 参数说明: 无。
// 返回：独立方法快照；client零值或空指针拒绝，不暴露池、连接串或SQL模板。
func (c *Client) Calls() ([]core.MapperCallSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.observer.Snapshot()
}

// Database 业务作用：读取固定方法的数据库尝试事实，与缓存或执行前拒绝的逻辑调用分开观察。
// 参数说明: 无。
// 返回：独立在途、固定终态、完整结果行数及客户端占用耗时；不代表服务器执行次数或外层已提交。
func (c *Client) Database() ([]core.MapperDatabaseSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.database.Snapshot()
}

// Streams 业务作用：读取实际逐行执行的独立终态、部分交付、首行与消费者占用事实，不改变原数据库累计。
// 参数说明: 无。
// 返回：按原目录排列的独立快照，构造或执行前拒绝不产生流记录；client无效时拒绝。
func (c *Client) Streams() ([]core.MapperStreamSnapshot, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	return c.state.streams.Snapshot()
}

// Metrics 业务作用：把本client的原目录和观察域绑定为只读结构化指标源，交付前审计完整序列预算。
// 参数说明：
// - limits：正且有界的展开序列预算，不按请求扩张方法或标签。
// 返回：原观察域的固定指标源；client无效或预算不足拒绝，不开启HTTP端口、创建池或后台采集。
func (c *Client) Metrics(limits core.MapperMetricsLimits) (*core.MapperMetricsSource, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	state := c.state
	return core.NewMapperMetricsSource(core.MapperMetricsConfig{
		Catalog:  &state.catalog,
		Calls:    state.observer,
		Database: state.database,
		Streams:  state.streams,
		Limits:   limits,
	})
}

// DatasourceMetrics 业务作用：向共享指标出口交付此客户端实际绑定的数据源指标，使多个客户端共用全局目录时只发布各自的原方法。
// 参数说明：
// - config：固定中立目录的完整展开序列和每族标签域预算。
// - recordRows：允许发布原观察单元中交付行或协议实际确认的行数。
// 返回：逻辑调用、数据库尝试与结果流的只读中立源；本来源无方法时为空，预算不足整体拒绝，不执行 SQL。
func (c *Client) DatasourceMetrics(config core.MapperMetricsBridgeConfig, recordRows bool) (*core.MapperMetricsBridge, error) {
	source, err := c.Metrics(core.MapperMetricsLimits{MaxSeries: core.MaxMapperMetricSeries})
	if err != nil {
		return nil, err
	}
	actual, err := source.ForDatasource("postgresql", c.state.identity.Name, recordRows)
	if err != nil {
		return nil, err
	}
	return actual.Neutral(config)
}

// SourceIdentity 业务作用：向应用观测登记提供本客户端固定绑定的数据源事实，以复验物理来源。
// 参数说明: 无。
// 返回：原来源的名称、驱动和进程内代次，无效客户端返回零值。
func (c *Client) SourceIdentity() natx.SourceIdentity {
	if c == nil || c.state == nil {
		return natx.SourceIdentity{}
	}
	return c.state.identity
}

// String 业务作用：client默认诊断不展开来源、方法目录或连接材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Client) String() string {
	return "namapper_pgsql.Client"
}

// GoString 业务作用：详细格式化同样保持client的来源绑定不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (c Client) GoString() string {
	return c.String()
}
