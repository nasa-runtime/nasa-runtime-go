package napp

import (
	"context"
	"errors"
	"log/slog"
	"sort"

	"nasa/nalog"
	core "nasa/namapper-core"
	"nasa/naml"
	notify "nasa/nanotify-core"
	"nasa/natx"
)

var ErrSQLNotificationConfigInvalid = errors.New("napp: invalid SQL notification configuration or original directory")
var sqlNotificationConfigFaults [5]nalog.EventGate

type SQLNotificationRule struct {
	Enabled              bool
	ProviderRef          string
	Severity             notify.Severity
	CooldownMilliseconds uint64
	IncludeSQL           bool
	MaxSQLCharacters     int
}

type SQLNotificationMethodRule struct {
	Method                    string
	SourceName                string
	SlowThresholdMilliseconds uint64
	SlowSQL                   SQLNotificationRule
	ExecutionError            SQLNotificationRule
}

type SQLNotificationPlanFields struct {
	SnapshotVersion uint64
	Methods         []SQLNotificationMethodRule
	AcquireRules    []ConnectionAcquireAlertRule
}

// SQLNotificationPlan 冻结原方法、来源、慢阈值与三类启用引用，共用一份私有通知计划，不建立运行资源。
type SQLNotificationPlan struct {
	state *sqlNotificationPlanState
}

type sqlNotificationPlanState struct {
	version    uint64
	catalog    core.MapperMethodCatalog
	thresholds core.MapperSlowThresholds
	methods    []SQLNotificationMethodRule
	acquire    ConnectionAcquireAlertPlan
	identity   notify.NotificationIdentity
}

type sqlNotificationLayer struct {
	slow      sqlNotificationPatch
	execution sqlNotificationPatch
	threshold mapperSlowLogPatch
}

// ParseSQLNotificationPlan 业务作用：从同一原配置合并慢SQL、执行错误及取池超时的最终启用引用，避免各能力另建互不等价的队列计划。
// 参数说明：
// - ctx：整份解析、验证及交付共用的原预算和任务身份。
// - source：已完整求值的原Resolution，不读取运行期环境或其它快照。
// - sources：最多64个唯一名称且尚未绑定取池通知的原池配置，保留池指针与完整容量。
// - catalog：实际Mapper将使用的原静态目录，所有方法的数据源必须属于sources。
// - identity：宿主已经冻结的部署身份，不从SQL或请求拼接。
// 返回：完整只读计划或原原因；规则、阈值及渠道引用全部验证后才交付，不取池、创建队列、登记实现或执行SQL。
func ParseSQLNotificationPlan(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, identity notify.NotificationIdentity) (*SQLNotificationPlan, error) {
	if source == nil || source.Report().Nodes == 0 || catalog == nil || len(sources) > MaxConnectionAcquireAlertSources {
		observeSQLNotificationConfig(ctx, 0, false, ErrSQLNotificationConfigInvalid)
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen, methods, directory := *source, *catalog, append([]natx.SourceConfig(nil), sources...)
	return parseSQLNotificationPlan(ctx, &frozen, directory, &methods, identity, 0)
}

// SQLNotificationPlan 业务作用：在同一固定快照中冻结SQL通知、原资源目录与唯一通知计划，不把相同版本号当作相同配置权威。
// 参数说明：
// - ctx：解析与交付的原预算。
// - sources：原池与容量配置，名称唯一且尚未绑定取池通知。
// - catalog：原静态方法目录，最多1024项，不按名称新建。
// - identity：原不可变部署归属。
// 返回：带当前快照版本的完整计划，零值快照或非法目录拒绝，不修改已运行资源。
func (s *ConfigSnapshot) SQLNotificationPlan(ctx context.Context, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, identity notify.NotificationIdentity) (*SQLNotificationPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil || catalog == nil || len(sources) > MaxConnectionAcquireAlertSources {
		observeSQLNotificationConfig(ctx, 0, false, ErrSQLNotificationConfigInvalid)
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen, methods, directory, version := *s.resolution, *catalog, append([]natx.SourceConfig(nil), sources...), s.version
	return parseSQLNotificationPlan(ctx, &frozen, directory, &methods, identity, version)
}

// parseSQLNotificationPlan 业务作用：保持原来源及方法身份，完成全局至来源至方法继承后统一裁决全部启用渠道。
// 参数说明：
// - ctx：原取消与任务元数据，不在内部重新求值配置。
// - source：宿主回调前捕获的原Resolution。
// - sources：有界独立原池配置切片。
// - catalog：宿主回调前捕获的原方法目录。
// - identity：原部署身份。
// - version：原快照版本，独立Resolution入口为零。
// 返回：完整计划或原错误；其它已知SQL子树只确认对象形状，慢配置同时验证原叶子但本入口不装配日志政策。
func parseSQLNotificationPlan(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, identity notify.NotificationIdentity, version uint64) (plan *SQLNotificationPlan, err error) {
	defer func() {
		observeSQLNotificationConfig(ctx, version, plan != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrSQLNotificationConfigInvalid
	}
	methods, err := catalog.Methods()
	if err != nil {
		return nil, ErrSQLNotificationConfigInvalid
	}
	names := make(map[string]struct{}, len(sources))
	for _, config := range sources {
		_, duplicate := names[config.Name]
		// 在任何覆盖遍历前确认固定来源上界及原池资格，不能让未知名称扩大继承工作。
		if natx.ValidateSourceConfig(config) != nil || duplicate || config.AcquireAlert != (natx.ConnectionAcquireAlertPolicy{}) {
			return nil, ErrSQLNotificationConfigInvalid
		}
		names[config.Name] = struct{}{}
	}
	methodNames := make(map[string]struct{}, len(methods))
	for _, method := range methods {
		declaration, _ := method.Description()
		if _, found := names[declaration.Datasource]; !found {
			// 目录外来源不能通过静态方法借用配置继承或通知路由，空来源图也不例外。
			return nil, ErrSQLNotificationConfigInvalid
		}
		methodNames[declaration.Method] = struct{}{}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, found, err := source.Lookup(metricsBorrowContext{Context: ctx}, "sql")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	settings := map[string]any{}
	if found {
		object, err := connectionAcquireAlertObject(value, []string{"observability"})
		if err != nil {
			return nil, ErrSQLNotificationConfigInvalid
		}
		if value, found := object["observability"]; found {
			settings, err = connectionAcquireAlertObject(value, []string{
				"console",
				"metrics",
				"slow_sql",
				"execution_error",
				"acquire_wait",
				"transaction_slot_wait",
				"alerts",
				"dispatcher",
				"datasource_overrides",
				"method_overrides",
			})
			if err != nil {
				return nil, ErrSQLNotificationConfigInvalid
			}
		}
	}
	global, err := sqlNotificationReadLayer(settings, false)
	if err != nil {
		return nil, err
	}
	sourcePatches, err := sqlNotificationReadOverrides(ctx, settings, "datasource_overrides", names, false)
	if err != nil {
		return nil, err
	}
	methodPatches, err := sqlNotificationReadOverrides(ctx, settings, "method_overrides", methodNames, true)
	if err != nil {
		return nil, err
	}
	acquire, err := parseConnectionAcquireAlertPlan(ctx, source, sources, identity, version)
	if err != nil {
		if err == ErrConnectionAcquireAlertConfigInvalid {
			return nil, ErrSQLNotificationConfigInvalid
		}
		return nil, err
	}
	refs := make(map[string]struct{})
	for _, rule := range acquire.state.rules {
		if rule.Enabled {
			refs[rule.ProviderRef] = struct{}{}
		}
	}
	slow, execution := defaultSQLNotificationRules()
	logConfig, milliseconds := core.DefaultMapperSlowLogConfig(), uint64(1000)
	global.slow.apply(&slow)
	global.execution.apply(&execution)
	global.threshold.apply(&logConfig, &milliseconds)
	thresholds := core.MapperSlowThresholdConfig{DefaultMilliseconds: milliseconds}
	rules := make([]SQLNotificationMethodRule, 0, len(methods))
	for _, method := range methods {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		declaration, _ := method.Description()
		methodLogConfig := logConfig
		rule := SQLNotificationMethodRule{
			Method:                    declaration.Method,
			SourceName:                declaration.Datasource,
			SlowThresholdMilliseconds: milliseconds,
			SlowSQL:                   slow,
			ExecutionError:            execution,
		}
		for _, patch := range []sqlNotificationLayer{
			sourcePatches[declaration.Datasource],
			methodPatches[declaration.Method],
		} {
			patch.slow.apply(&rule.SlowSQL)
			patch.execution.apply(&rule.ExecutionError)
			patch.threshold.apply(&methodLogConfig, &rule.SlowThresholdMilliseconds)
		}
		rules = append(rules, rule)
		thresholds.Methods = append(thresholds.Methods, core.MapperSlowMethodThreshold{
			Method:       rule.Method,
			Milliseconds: rule.SlowThresholdMilliseconds,
		})
		for _, alert := range []SQLNotificationRule{
			rule.SlowSQL,
			rule.ExecutionError,
		} {
			if alert.Enabled {
				refs[alert.ProviderRef] = struct{}{}
			}
		}
	}
	limits, err := core.NewMapperSlowThresholds(catalog, thresholds)
	if err != nil || len(refs) > 32 {
		return nil, ErrSQLNotificationConfigInvalid
	}
	references := make([]string, 0, len(refs))
	for reference := range refs {
		references = append(references, reference)
	}
	sort.Strings(references)
	notifications, err := parseNotificationPlan(ctx, source, references, version)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 子计划在完整验证后才派生，二者持同一个私有通知权威；不能另按相同版本重建替代品。
	boundAcquire := *acquire.state
	boundAcquire.notifications = *notifications
	return &SQLNotificationPlan{state: &sqlNotificationPlanState{
		version:    version,
		catalog:    *catalog,
		thresholds: *limits,
		methods:    rules,
		acquire:    ConnectionAcquireAlertPlan{state: &boundAcquire},
		identity:   identity,
	}}, nil
}

// Fields 业务作用：交付原方法及来源的独立规则元数据，不泄漏原池、SQL、身份或队列绑定权限。
// 参数说明: 无。
// 返回：原版本及有界规则副本，修改用途或方法规则不改变冻结计划；零值计划拒绝。
func (p *SQLNotificationPlan) Fields() (SQLNotificationPlanFields, error) {
	if p == nil || p.state == nil {
		return SQLNotificationPlanFields{}, ErrSQLNotificationConfigInvalid
	}
	acquire, err := p.state.acquire.Fields()
	if err != nil {
		return SQLNotificationPlanFields{}, err
	}
	return SQLNotificationPlanFields{
		SnapshotVersion: p.state.version,
		Methods:         append([]SQLNotificationMethodRule(nil), p.state.methods...),
		AcquireRules:    acquire.Rules,
	}, nil
}

// Notifications 业务作用：交付三类SQL通知最终启用引用共用的原通知计划，供Service创建唯一运行时。
// 参数说明: 无。
// 返回：原私有计划的独立公开句柄，重新赋值不重绑本计划；零值拒绝，不创建队列。
func (p *SQLNotificationPlan) Notifications() (*NotificationPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrSQLNotificationConfigInvalid
	}
	return p.state.acquire.Notifications()
}

// AcquireAlerts 业务作用：交付保持同一通知权威的原取池通知子计划，供SQLSource准备期绑定原池与原Gate。
// 参数说明: 无。
// 返回：独立公开句柄但保留原配置、来源和私有NotificationPlan；零值拒绝，不重新解析或创建来源。
func (p *SQLNotificationPlan) AcquireAlerts() (*ConnectionAcquireAlertPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen := p.state.acquire
	return &frozen, nil
}

// Thresholds 业务作用：交付同次全局至来源至方法继承的原慢阈值，供实际client与通知政策共用。
// 参数说明：
// - catalog：实际适配器的原静态目录，空目录也必须是同一个原句柄。
// 返回：独立阈值句柄，目录不符或零值拒绝，不建立日志政策或改变窗口。
func (p *SQLNotificationPlan) Thresholds(catalog *core.MapperMethodCatalog) (*core.MapperSlowThresholds, error) {
	if p == nil || p.state == nil || catalog == nil || *catalog != p.state.catalog {
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen := p.state.thresholds
	return &frozen, nil
}

// String 业务作用：避免格式化展开原池、方法、渠道及部署身份。
// 参数说明: 无。
// 返回：固定类型名称。
func (p SQLNotificationPlan) String() string {
	return "napp.SQLNotificationPlan"
}

// GoString 业务作用：在详细格式化中保持原配置材料私有。
// 参数说明: 无。
// 返回：固定类型名称。
func (p SQLNotificationPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志展开SQL通知计划和原资源材料。
// 参数说明: 无。
// 返回：固定类型文本。
func (p SQLNotificationPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// observeSQLNotificationConfig 业务作用：以固定类别记录统一计划的生效、拒绝与恢复，不访问任意错误方法。
// 参数说明：
// - ctx：原任务身份，nil仅用于输入拒绝。
// - version：原快照版本，独立Resolution为零。
// - completed：完整计划是否已成功交付。
// - err：原阶段结果，仅比较固定哨兵。
// 返回：成功及恢复INFO、取消INFO、配置和期限WARN、未知来源或异常ERROR；固定五类限频，不包含配置材料。
func observeSQLNotificationConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range sqlNotificationConfigFaults {
			if event := sqlNotificationConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "SQL notification plan preparation recovered", "operation", "sql_notification_plan_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "SQL notification plan prepared", "operation", "sql_notification_plan_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrSQLNotificationConfigInvalid, ErrConnectionAcquireAlertConfigInvalid, ErrNotificationConfigInvalid, ErrConfigSnapshotInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case context.Canceled:
		category, level, reason = 1, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 4, "abnormal_exit"
	}
	if _, invalid := err.(*notify.ConfigError); invalid {
		category, level, reason = 0, slog.LevelWarn, "invalid"
	}
	if event := sqlNotificationConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "SQL notification plan preparation rejected", "operation", "sql_notification_plan_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
