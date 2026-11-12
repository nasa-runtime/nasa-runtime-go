package napp

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"

	"nasa/nalog"
	"nasa/naml"
	notify "nasa/nanotify-core"
	"nasa/natx"
)

var ErrConnectionAcquireAlertConfigInvalid = errors.New("napp: invalid connection acquire alert configuration or source bindings")
var connectionAcquireAlertConfigFaults [5]nalog.EventGate

const MaxConnectionAcquireAlertSources = 64

type ConnectionAcquireAlertRule struct {
	SourceName           string
	Enabled              bool
	ProviderRef          string
	Severity             notify.Severity
	CooldownMilliseconds uint64
	Purposes             []natx.ConnectionPurpose
}

type ConnectionAcquireAlertPlanFields struct {
	SnapshotVersion uint64
	Rules           []ConnectionAcquireAlertRule
}

// ConnectionAcquireAlertPlan 冻结原池配置、启用引用与部署身份，不建立SQL来源或运行队列。
type ConnectionAcquireAlertPlan struct {
	state *connectionAcquireAlertPlanState
}

type connectionAcquireAlertPlanState struct {
	version       uint64
	sources       []natx.SourceConfig
	rules         []ConnectionAcquireAlertRule
	identity      notify.NotificationIdentity
	notifications NotificationPlan
}

type connectionAcquireAlertPatch struct {
	enabled  *bool
	provider *string
	severity *notify.Severity
	cooldown *uint64
	purposes []natx.ConnectionPurpose
}

// ParseConnectionAcquireAlertPlan 业务作用：从同一原配置冻结全局至数据源取池超时规则及其实际启用渠道，不提前取池或投递。
// 参数说明：
// - ctx：整份投影的原预算与任务身份。
// - source：已经完整求值的原Resolution，读取sql.observability及notifications声明。
// - sources：最多64个唯一名称的原SourceConfig，必须有效且AcquireAlert尚未绑定，保留原池与容量。
// - identity：宿主已经冻结的部署身份，不从本次SQL或运行期环境拼接。
// 返回：完整只读计划，全部声明及引用验证后交付；不创建来源、队列、客户端或后台任务。
func ParseConnectionAcquireAlertPlan(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, identity notify.NotificationIdentity) (*ConnectionAcquireAlertPlan, error) {
	if source == nil || source.Report().Nodes == 0 || len(sources) > MaxConnectionAcquireAlertSources {
		observeConnectionAcquireAlertConfig(ctx, 0, false, ErrConnectionAcquireAlertConfigInvalid)
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	frozen, directory := *source, append([]natx.SourceConfig(nil), sources...)
	return parseConnectionAcquireAlertPlan(ctx, &frozen, directory, identity, 0)
}

// ConnectionAcquireAlertPlan 业务作用：把取池通知规则、原来源配置及启用渠道绑定当前固定配置快照。
// 参数说明：
// - ctx：读取、验证及交付共用的原预算。
// - sources：最多64个尚未绑定取池通知的原池配置，名称唯一，不按名字创建或替换池。
// - identity：宿主显式冻结的部署归属，不授予数据库或渠道关闭权。
// 返回：保留原快照版本的完整计划；零值快照、非法目录或取消拒绝，不装配SQL资源。
func (s *ConfigSnapshot) ConnectionAcquireAlertPlan(ctx context.Context, sources []natx.SourceConfig, identity notify.NotificationIdentity) (*ConnectionAcquireAlertPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil || len(sources) > MaxConnectionAcquireAlertSources {
		observeConnectionAcquireAlertConfig(ctx, 0, false, ErrConnectionAcquireAlertConfigInvalid)
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	frozen, directory, version := *s.resolution, append([]natx.SourceConfig(nil), sources...), s.version
	return parseConnectionAcquireAlertPlan(ctx, &frozen, directory, identity, version)
}

// parseConnectionAcquireAlertPlan 业务作用：先确认完整来源与逐叶权限，再从同份配置生成唯一通知引用计划。
// 参数说明：
// - ctx：原取消与任务元数据，不在内部重新求值配置。
// - source：宿主回调前捕获的原Resolution。
// - sources：独立池配置切片，字符串在校验后独立保留。
// - identity：不可变原部署身份。
// - version：原快照版本，独立Resolution入口为零。
// 返回：完整冻结计划或原错误，已知其它SQL能力只检查对象形状，不宣称其规则生效。
func parseConnectionAcquireAlertPlan(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, identity notify.NotificationIdentity, version uint64) (plan *ConnectionAcquireAlertPlan, err error) {
	defer func() {
		observeConnectionAcquireAlertConfig(ctx, version, plan != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	if _, err := identity.Fields(); err != nil {
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	names := make(map[string]struct{}, len(sources))
	for index := range sources {
		config := &sources[index]
		_, duplicate := names[config.Name]
		// 已有显式政策不能被配置计划覆盖，重复名称也不能让同一规则选择不确定的原池。
		if natx.ValidateSourceConfig(*config) != nil || duplicate || config.AcquireAlert != (natx.ConnectionAcquireAlertPolicy{}) {
			return nil, ErrConnectionAcquireAlertConfigInvalid
		}
		config.Name = strings.Clone(config.Name)
		names[config.Name] = struct{}{}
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
		sql, err := connectionAcquireAlertObject(value, []string{"observability"})
		if err != nil {
			return nil, err
		}
		if value, found := sql["observability"]; found {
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
				return nil, err
			}
		}
	}
	global, err := connectionAcquireAlertChild(settings, false)
	if err != nil {
		return nil, err
	}
	overrides := make(map[string]connectionAcquireAlertPatch)
	if value, found := settings["datasource_overrides"]; found {
		objects := value.(map[string]any)
		if len(objects) > len(names) {
			return nil, ErrConnectionAcquireAlertConfigInvalid
		}
		for name, value := range objects {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if _, found := names[name]; !found {
				// 未声明来源不取得继承权限，不能借空覆盖预留将来的池或通知路由。
				return nil, ErrConnectionAcquireAlertConfigInvalid
			}
			object, err := connectionAcquireAlertObject(value, []string{
				"console",
				"slow_sql",
				"execution_error",
				"acquire_wait",
				"transaction_slot_wait",
				"alerts",
			})
			if err != nil {
				return nil, err
			}
			patch, err := connectionAcquireAlertChild(object, false)
			if err != nil {
				return nil, err
			}
			overrides[name] = patch
		}
	}
	if value, found := settings["method_overrides"]; found {
		for _, value := range value.(map[string]any) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			object, err := connectionAcquireAlertObject(value, []string{
				"slow_sql",
				"execution_error",
				"alerts",
			})
			if err != nil {
				return nil, err
			}
			if _, err := connectionAcquireAlertChild(object, true); err != nil {
				return nil, err
			}
		}
	}
	rules := make([]ConnectionAcquireAlertRule, len(sources))
	refs := make(map[string]struct{})
	for index, config := range sources {
		rule := ConnectionAcquireAlertRule{
			SourceName:           config.Name,
			ProviderRef:          notify.DefaultProviderID,
			Severity:             notify.SeverityError,
			CooldownMilliseconds: 60000,
			Purposes:             []natx.ConnectionPurpose{natx.ConnectionPurposeMapper},
		}
		global.apply(&rule)
		overrides[config.Name].apply(&rule)
		rules[index] = rule
		if rule.Enabled {
			refs[rule.ProviderRef] = struct{}{}
		}
	}
	references := make([]string, 0, len(refs))
	for reference := range refs {
		references = append(references, reference)
	}
	if len(references) > 32 {
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	sort.Strings(references)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	notifications, err := parseNotificationPlan(ctx, source, references, version)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &ConnectionAcquireAlertPlan{state: &connectionAcquireAlertPlanState{
		version:       version,
		sources:       sources,
		rules:         rules,
		identity:      identity,
		notifications: *notifications,
	}}, nil
}

// Fields 业务作用：交付有界来源规则的独立元数据，不泄漏池句柄、身份或通知装配权限。
// 参数说明: 无。
// 返回：原版本及独立规则、用途切片；零值计划拒绝，修改副本不能扩大原计划。
func (p *ConnectionAcquireAlertPlan) Fields() (ConnectionAcquireAlertPlanFields, error) {
	if p == nil || p.state == nil {
		return ConnectionAcquireAlertPlanFields{}, ErrConnectionAcquireAlertConfigInvalid
	}
	fields := ConnectionAcquireAlertPlanFields{
		SnapshotVersion: p.state.version,
		Rules:           append([]ConnectionAcquireAlertRule(nil), p.state.rules...),
	}
	for index := range fields.Rules {
		fields.Rules[index].Purposes = append([]natx.ConnectionPurpose(nil), fields.Rules[index].Purposes...)
	}
	return fields, nil
}

// Notifications 业务作用：把本计划实际启用引用的原通知声明交给Service装配，避免重新解析或混用同版本的其它计划。
// 参数说明: 无。
// 返回：原通知计划的独立值句柄；零计划拒绝，不建立队列或登记实现。
func (p *ConnectionAcquireAlertPlan) Notifications() (*NotificationPlan, error) {
	if p == nil || p.state == nil {
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	frozen := p.state.notifications
	return &frozen, nil
}

// String 业务作用：避免格式化展开原池、规则、渠道引用或部署身份。
// 参数说明: 无。
// 返回：固定类型名称。
func (p ConnectionAcquireAlertPlan) String() string {
	return "napp.ConnectionAcquireAlertPlan"
}

// GoString 业务作用：在详细格式化中保持原配置与资源材料私有。
// 参数说明: 无。
// 返回：固定类型名称。
func (p ConnectionAcquireAlertPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志展开配置树或池连接材料。
// 参数说明: 无。
// 返回：固定类型文本。
func (p ConnectionAcquireAlertPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// observeConnectionAcquireAlertConfig 业务作用：以固定来源报告配置生效、拒绝及恢复，不访问任意错误方法或输出配置材料。
// 参数说明：
// - ctx：原任务元数据，nil仅用于输入拒绝。
// - version：原快照版本，独立Resolution为零。
// - completed：是否已经交付完整计划。
// - err：原阶段结果，只比较固定哨兵，不执行Error、Is或Unwrap。
// 返回：完整生效及恢复INFO，取消INFO，配置和期限WARN，来源或异常ERROR；固定五类门禁，无控制锁I/O。
func observeConnectionAcquireAlertConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range connectionAcquireAlertConfigFaults {
			if event := connectionAcquireAlertConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Acquire alert plan preparation recovered", "operation", "acquire_alert_plan_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Acquire alert plan prepared", "operation", "acquire_alert_plan_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrConnectionAcquireAlertConfigInvalid, ErrNotificationConfigInvalid, ErrConfigSnapshotInvalid:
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
	if event := connectionAcquireAlertConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Acquire alert plan preparation rejected", "operation", "acquire_alert_plan_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
