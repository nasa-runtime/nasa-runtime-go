package napp

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"time"
	"unicode"

	"nasa/nadis/partition"
	core "nasa/namapper-core"
)

const DiagnosticComponentName = "napp.diagnostics"
const MaxDiagnosticEntries = 256

var ErrDiagnosticSnapshot = errors.New("napp: invalid diagnostic snapshot request")

// DiagnosticSample 带有同一领域读完时的本地时刻。领域之间独立采样。
type DiagnosticSample[T any] struct {
	SampledAt time.Time
	Value     T
}

type DiagnosticConfigStatus struct {
	Target string
	ReloadStatus
}

type DiagnosticConfig struct {
	Version  uint64
	Statuses []DiagnosticConfigStatus
}

type DiagnosticSQL struct {
	Datasource string
	Method     string
	Policy     core.MapperEffectiveLogPolicy
}

type DiagnosticRedisSource struct {
	Source  string
	Domains []partition.Observation
}

// DiagnosticSnapshot 只交付已存在的状态，不携带原配置、业务数据、SQL 正文或错误链。
type DiagnosticSnapshot struct {
	StartedAt       time.Time
	FinishedAt      time.Time
	Started         bool
	Stopping        bool
	Closed          bool
	StopReason      StopReason
	Truncated       bool
	Lifecycle       DiagnosticSample[LifecycleSnapshot]
	Readiness       DiagnosticSample[ReadinessSnapshot]
	Config          DiagnosticSample[DiagnosticConfig]
	Telemetry       DiagnosticSample[*TelemetrySnapshot]
	SQL             DiagnosticSample[[]DiagnosticSQL]
	RedisPartitions DiagnosticSample[[]DiagnosticRedisSource]
}

type DiagnosticMapper struct {
	Catalog *core.MapperMethodCatalog
	Slow    *core.MapperSlowLogPolicy
	Error   *core.MapperErrorLogPolicy
}

// DiagnosticSources 绑定业务已采用的发布槽、Mapper 策略和分区协调器，不获取其执行或关闭权限。
type DiagnosticSources struct {
	Config        *ConfigStore
	RequestConfig *ConfigRequestStore
	Mappers       []DiagnosticMapper
	Redis         map[string][]*partition.PollCoordinator
}

type diagnosticSources struct {
	config  *ConfigStore
	request *ConfigRequestStore
	sql     []DiagnosticSQL
	redis   map[string][]*partition.PollCoordinator
	names   []string
}

// NewDiagnosticComponent 业务作用：把显式装配的本地配置、Mapper 和 Redis 观察入口固定在原应用。
// 参数说明：
// - options：已存在的真实来源。只允许一个期望配置发布槽，Redis 来源和协调器由原宿主持有。
// 返回：只读组件。非法容量、名称或同名异目录策略拒绝，不接触外部服务。
func NewDiagnosticComponent(options DiagnosticSources) (Component, error) {
	if options.Config != nil && options.RequestConfig != nil || len(options.Redis) > 1024 || len(options.Mappers) > 1024 {
		return Component{}, ErrDiagnosticSnapshot
	}
	sources := &diagnosticSources{
		config:  options.Config,
		request: options.RequestConfig,
		redis:   make(map[string][]*partition.PollCoordinator, len(options.Redis)),
		names:   slices.Sorted(maps.Keys(options.Redis)),
	}
	for _, name := range sources.names {
		domains := options.Redis[name]
		if !validResourceName(name) || len(domains) == 0 || len(domains) > 1024 || slices.Contains(domains, nil) {
			return Component{}, ErrDiagnosticSnapshot
		}
		sources.redis[name] = slices.Clone(domains)
	}
	for _, mapper := range options.Mappers {
		methods, err := mapper.Catalog.Methods()
		if err != nil || len(sources.sql)+len(methods) > core.MaxMapperMethods {
			return Component{}, ErrDiagnosticSnapshot
		}
		for _, method := range methods {
			description, err := method.Description()
			if err != nil {
				return Component{}, ErrDiagnosticSnapshot
			}
			policy, err := core.EffectiveMapperLogPolicy(method, mapper.Slow, mapper.Error)
			if err != nil {
				return Component{}, errors.Join(ErrDiagnosticSnapshot, err)
			}
			sources.sql = append(sources.sql, DiagnosticSQL{
				Datasource: diagnosticName(description.Datasource),
				Method:     diagnosticName(description.Method),
				Policy:     policy,
			})
		}
	}
	slices.SortStableFunc(sources.sql, func(a, b DiagnosticSQL) int {
		if order := cmp.Compare(a.Datasource, b.Datasource); order != 0 {
			return order
		}
		return cmp.Compare(a.Method, b.Method)
	})
	return Component{
		Name: DiagnosticComponentName,
		Prepare: func(ctx context.Context, scope *Scope) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			app := scope.directory.application
			app.mu.Lock()
			app.diagnosticSources = sources
			app.mu.Unlock()
			return nil
		},
	}, nil
}

// DiagnosticSnapshot 业务作用：用有界脱敏的本地采样解释当前应用健康、配置与运行责任。
// 参数说明：
// - limit：每个领域及 Redis 每个嵌套领域允许返回的明细数，范围 1 至 256。
// 返回：独立诊断快照。超限保留聚合状态并标记截断。读取不执行探测、I/O 或任何业务回调。
func (a *Application) DiagnosticSnapshot(limit int) (DiagnosticSnapshot, error) {
	if a == nil || a.gate == nil || limit < 1 || limit > MaxDiagnosticEntries {
		return DiagnosticSnapshot{}, ErrDiagnosticSnapshot
	}
	result := DiagnosticSnapshot{StartedAt: time.Now()}
	a.mu.Lock()
	readiness, initializers, sources := a.readiness, a.initializerReadiness, a.diagnosticSources
	a.mu.Unlock()
	life := a.Lifecycle()
	result.Truncated = len(life.Components) > limit
	visibleComponents := min(len(life.Components), limit)
	life.Components = life.Components[:visibleComponents:visibleComponents]
	for index := range life.Components {
		life.Components[index].Name = diagnosticName(life.Components[index].Name)
	}
	result.Lifecycle = diagnosticSample(life)
	ready := ReadinessSnapshot{ApplicationID: a.id, Ready: true}
	for _, source := range []*ReadinessRegistry{readiness, initializers} {
		if source == nil {
			continue
		}
		current := source.Snapshot()
		ready.Ready = ready.Ready && current.Ready
		ready.Degraded = ready.Degraded || current.Degraded
		ready.Entries = append(ready.Entries, current.Entries...)
	}
	slices.SortStableFunc(ready.Entries, func(a, b DependencySnapshot) int {
		return cmp.Compare(a.Name, b.Name)
	})
	result.Truncated = result.Truncated || len(ready.Entries) > limit
	visibleReadiness := min(len(ready.Entries), limit)
	ready.Entries = ready.Entries[:visibleReadiness:visibleReadiness]
	for index := range ready.Entries {
		ready.Entries[index].Name = diagnosticName(ready.Entries[index].Name)
		ready.Entries[index].Component = diagnosticName(ready.Entries[index].Component)
	}
	result.Readiness = diagnosticSample(ready)
	a.collectDiagnosticSources(&result, sources, limit)
	a.mu.Lock()
	result.Started, result.Stopping, result.Closed, result.StopReason = a.started, a.stopping, a.closed, a.stopReason
	a.mu.Unlock()
	result.FinishedAt = time.Now()
	return result, nil
}

// DiagnosticSnapshot 业务作用：从 Service 宿主读取同一原应用的本地诊断。
// 参数说明：
// - limit：每个领域允许返回的明细数。
// 返回：与原应用相同的独立快照，零值运行器拒绝。
func (r *ServiceRunner) DiagnosticSnapshot(limit int) (DiagnosticSnapshot, error) {
	if r == nil {
		return DiagnosticSnapshot{}, ErrDiagnosticSnapshot
	}
	return r.application.DiagnosticSnapshot(limit)
}

// DiagnosticSnapshot 业务作用：从 Batch 宿主读取同一原应用的本地诊断。
// 参数说明：
// - limit：每个领域允许返回的明细数。
// 返回：原应用的独立诊断快照。零值批处理拒绝。
func (b *Batch) DiagnosticSnapshot(limit int) (DiagnosticSnapshot, error) {
	if b == nil {
		return DiagnosticSnapshot{}, ErrDiagnosticSnapshot
	}
	return b.application.DiagnosticSnapshot(limit)
}

// collectDiagnosticSources 业务作用：只采集已绑定运行对象的内存状态，保持配置版本和目标状态出自同一视图。
// 参数说明：
// - result：本轮已完成生命周期和健康采样的快照。
// - sources：当前应用已登记的只读来源，可为空。
// - limit：各领域明细上限。
// 返回：填充可用领域并保留已有截断事实，不授予任何业务资源访问权限。
func (a *Application) collectDiagnosticSources(result *DiagnosticSnapshot, sources *diagnosticSources, limit int) {
	var telemetry *TelemetrySnapshot
	if handle, err := lookupRegisteredInitializerHandle[*Telemetry](a.directory, TelemetryInitializer, telemetryRuntimeResource); err == nil {
		value := handle.value.Snapshot()
		telemetry = &value
	}
	result.Telemetry = diagnosticSample(telemetry)
	var config DiagnosticConfig
	var sql []DiagnosticSQL
	var redis []DiagnosticRedisSource
	result.Config = diagnosticSample(config)
	result.SQL = diagnosticSample(sql)
	result.RedisPartitions = diagnosticSample(redis)
	if sources != nil {
		view := sources.config.Load()
		if request := sources.request; request != nil && request.state != nil {
			request.state.mu.Lock()
			view = request.state.current.owner.view
			request.state.mu.Unlock()
		}
		if view != nil {
			config.Version = view.snapshot.version
			keys := slices.Sorted(maps.Keys(view.statuses))
			result.Truncated = result.Truncated || len(keys) > limit
			for _, name := range keys[:min(limit, len(keys))] {
				config.Statuses = append(config.Statuses, DiagnosticConfigStatus{
					Target:       diagnosticName(name),
					ReloadStatus: view.statuses[name],
				})
			}
			result.Config = diagnosticSample(config)
		}
		result.Truncated = result.Truncated || len(sources.sql) > limit || len(sources.names) > limit
		for _, policy := range sources.sql[:min(limit, len(sources.sql))] {
			if policy.Policy.Slow != nil {
				copy := *policy.Policy.Slow
				policy.Policy.Slow = &copy
			}
			if policy.Policy.Error != nil {
				copy := *policy.Policy.Error
				policy.Policy.Error = &copy
			}
			sql = append(sql, policy)
		}
		result.SQL = diagnosticSample(sql)
		for _, name := range sources.names[:min(limit, len(sources.names))] {
			domains := sources.redis[name]
			sample := DiagnosticRedisSource{Source: diagnosticName(name)}
			result.Truncated = result.Truncated || len(domains) > limit
			for _, domain := range domains[:min(limit, len(domains))] {
				value := domain.Observe(limit)
				value.Group = diagnosticName(value.Group)
				result.Truncated = result.Truncated || value.Truncated
				sample.Domains = append(sample.Domains, value)
			}
			redis = append(redis, sample)
		}
		result.RedisPartitions = diagnosticSample(redis)
	}
}

// diagnosticSample 业务作用：给领域已经读取的状态赋予本地采样时刻。
// 参数说明：
// - value：原领域的独立快照。
// 返回：状态与当前时间，不推断远端发生时间。
func diagnosticSample[T any](value T) DiagnosticSample[T] {
	return DiagnosticSample[T]{SampledAt: time.Now(), Value: value}
}

// diagnosticName 业务作用：只展示有界的逻辑标识，避免把端点、凭据引用或错误文本带入聚合诊断。
// 参数说明：
// - value：应用配置或运行时提供的原名称。
// 返回：安全逻辑标识，异常形状用固定脱敏标记替代。
func diagnosticName(value string) string {
	count := 0
	for _, ch := range value {
		count++
		if count > MaxDiagnosticEntries || !(unicode.IsLetter(ch) || unicode.IsDigit(ch) || ch == '.' || ch == '-' || ch == '_') {
			return "[redacted]"
		}
	}
	return value
}
