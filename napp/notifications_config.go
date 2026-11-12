package napp

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sort"
	"strings"

	"nasa/nalog"
	"nasa/naml"
	notify "nasa/nanotify-core"
)

var ErrNotificationConfigInvalid = errors.New("napp: invalid notification configuration or reference directory")
var notificationConfigFaults [5]nalog.EventGate

type NotificationProviderDeclaration struct {
	ID      string
	Enabled bool
}

type NotificationPlanFields struct {
	SnapshotVersion uint64
	Dispatcher      notify.DispatcherConfig
	Providers       []NotificationProviderDeclaration
	References      []string
}

// NotificationPlan 只持有同次配置与显式引用的冻结声明，不代表已安装渠道、队列或worker。
type NotificationPlan struct {
	state *notificationPlanState
}

type notificationPlanState struct {
	fields NotificationPlanFields
}

// ParseNotificationPlan 业务作用：从同一原配置投影通知渠道声明及统一预算，在创建运行资源前确认显式引用合法。
// 参数说明：
// - ctx：本次读取、验证与交付的原预算，不读取环境、秘密或业务通知实现。
// - source：已经求值的原Resolution，只读取notifications与sql.observability的调度预算。
// - references：宿主已从启用规则收集的最多32个唯一渠道ID，default无需声明，其余须声明且启用。
// 返回：完整冻结计划；未知字段、类型、显式null、预算、引用或取消失败不交付部分值，不自动发现SQL规则或创建运行资源。
func ParseNotificationPlan(ctx context.Context, source *naml.Resolution, references []string) (*NotificationPlan, error) {
	if source == nil || source.Report().Nodes == 0 || len(references) > 32 {
		observeNotificationConfig(ctx, 0, false, ErrNotificationConfigInvalid)
		return nil, ErrNotificationConfigInvalid
	}
	frozen, directory := *source, append([]string(nil), references...)
	return parseNotificationPlan(ctx, &frozen, directory, 0)
}

// NotificationPlan 业务作用：把通知渠道、引用和预算绑定当前固定快照，避免跨配置读取形成混合计划。
// 参数说明：
// - ctx：同次读取及交付预算和任务身份。
// - references：启用规则引用的有限唯一渠道目录，不代表业务实现已经注册。
// 返回：带原快照版本的完整计划，零值快照或非法目录拒绝，不安装全局通知能力。
func (s *ConfigSnapshot) NotificationPlan(ctx context.Context, references []string) (*NotificationPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		observeNotificationConfig(ctx, 0, false, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	if len(references) > 32 {
		observeNotificationConfig(ctx, s.version, false, ErrNotificationConfigInvalid)
		return nil, ErrNotificationConfigInvalid
	}
	// 原配置、引用及版本先于宿主context回调捕获，公开快照重赋不能改变本次计划的声明来源。
	frozen, directory, version := *s.resolution, append([]string(nil), references...), s.version
	return parseNotificationPlan(ctx, &frozen, directory, version)
}

// parseNotificationPlan 业务作用：先验证完整引用目录，再读取同代通知与调度声明，全部成立后发布私有计划。
// 参数说明：
// - ctx：原取消与任务上下文。
// - source：宿主回调前已经冻结的Resolution。
// - references：独立引用副本，验证后只保留有限ASCII文本。
// - version：固定快照版本，独立Resolution入口为零，仅表示声明来源。
// 返回：完整计划或原取消错误；其它SQL政策只验证已知直接子树的对象形状，不解析其内部规则或授予SQL能力。
func parseNotificationPlan(ctx context.Context, source *naml.Resolution, references []string, version uint64) (plan *NotificationPlan, err error) {
	defer func() {
		observeNotificationConfig(ctx, version, plan != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrNotificationConfigInvalid
	}
	seen := make(map[string]struct{}, len(references))
	for index, id := range references {
		_, duplicate := seen[id]
		if !notify.ValidProviderID(id) || duplicate {
			return nil, ErrNotificationConfigInvalid
		}
		seen[id] = struct{}{}
		references[index] = strings.Clone(id)
	}
	sort.Strings(references)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, found, err := source.Lookup(metricsBorrowContext{Context: ctx}, "notifications")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	providers := make(map[string]bool)
	if found {
		object, err := notificationConfigObject(value, []string{"providers"})
		if err != nil {
			return nil, err
		}
		if declarations, found := object["providers"]; found {
			catalog, ok := declarations.(map[string]any)
			if !ok || len(catalog) > 32 {
				return nil, ErrNotificationConfigInvalid
			}
			for id, declaration := range catalog {
				// 声明目录本身必须合法，不能用未启用或尚未引用掩盖保留default、任意协议字段或非法标识。
				if !notify.ValidProviderID(id) || id == notify.DefaultProviderID {
					return nil, ErrNotificationConfigInvalid
				}
				object, err := notificationConfigObject(declaration, []string{
					"kind",
					"enabled",
				})
				if err != nil || object["kind"] != "custom" {
					return nil, ErrNotificationConfigInvalid
				}
				enabled := true
				if value, exists := object["enabled"]; exists {
					var valid bool
					enabled, valid = value.(bool)
					if !valid {
						return nil, ErrNotificationConfigInvalid
					}
				}
				providers[strings.Clone(id)] = enabled
			}
		}
	}
	value, found, err = source.Lookup(metricsBorrowContext{Context: ctx}, "sql")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	dispatcher := notify.DefaultDispatcherConfig()
	if found {
		object, err := notificationConfigObject(value, []string{"observability"})
		if err != nil {
			return nil, err
		}
		if value, exists := object["observability"]; exists {
			settings, err := notificationConfigObject(value, []string{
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
			for name, value := range settings {
				if _, ok := value.(map[string]any); !ok {
					return nil, ErrNotificationConfigInvalid
				}
				if name == "dispatcher" {
					dispatcher, err = parseNotificationDispatcher(value)
					if err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if err := dispatcher.Validate(); err != nil {
		return nil, err
	}
	for _, reference := range references {
		if reference == notify.DefaultProviderID {
			continue
		}
		// 只有声明且启用的渠道能取得后续装配资格，不要求已经存在业务实现，也不回退到default。
		if enabled, exists := providers[reference]; !exists || !enabled {
			return nil, ErrNotificationConfigInvalid
		}
	}
	declarations := make([]NotificationProviderDeclaration, 0, len(providers))
	for id, enabled := range providers {
		declarations = append(declarations, NotificationProviderDeclaration{
			ID:      id,
			Enabled: enabled,
		})
	}
	sort.Slice(declarations, func(i, j int) bool {
		return declarations[i].ID < declarations[j].ID
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &NotificationPlan{state: &notificationPlanState{fields: NotificationPlanFields{
		SnapshotVersion: version,
		Dispatcher:      dispatcher,
		Providers:       declarations,
		References:      references,
	}}}, nil
}

// notificationConfigObject 业务作用：在固定配置命名空间拒绝未知字段、null和非对象，不解释业务协议材料。
// 参数说明：
// - value：同代配置读取的独立节点。
// - allowed：调用方固定的字段目录，不由配置扩展。
// 返回：受检对象，子字段类型由对应政策继续验证，任一未知字段整体拒绝。
func notificationConfigObject(value any, allowed []string) (map[string]any, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) > len(allowed) {
		return nil, ErrNotificationConfigInvalid
	}
	for name := range object {
		known := false
		for _, candidate := range allowed {
			if name == candidate {
				known = true
				break
			}
		}
		if !known {
			return nil, ErrNotificationConfigInvalid
		}
	}
	return object, nil
}

// parseNotificationDispatcher 业务作用：严格解析统一调度整数叶子并验证整份有限预算，不因通知停用放宽声明。
// 参数说明：
// - value：全局dispatcher对象，不接受字符串数字、浮点、布尔或null。
// 返回：全部默认补齐且已校验的独立配置，范围错误保持固定ConfigError，不创建任何队列或计时器。
func parseNotificationDispatcher(value any) (notify.DispatcherConfig, error) {
	config := notify.DefaultDispatcherConfig()
	object, err := notificationConfigObject(value, []string{
		"queue_capacity",
		"max_in_flight",
		"delivery_timeout_ms",
		"shutdown_drain_timeout_ms",
		"max_attempts",
		"retry_initial_backoff_ms",
		"retry_max_backoff_ms",
	})
	if err != nil {
		return notify.DispatcherConfig{}, err
	}
	for name, value := range object {
		number, ok := metricsScrapeInteger(value, 0, math.MaxUint64)
		if !ok {
			return notify.DispatcherConfig{}, ErrNotificationConfigInvalid
		}
		switch name {
		case "queue_capacity", "max_in_flight", "max_attempts":
			if number > uint64(^uint(0)>>1) {
				return notify.DispatcherConfig{}, ErrNotificationConfigInvalid
			}
			switch name {
			case "queue_capacity":
				config.QueueCapacity = int(number)
			case "max_in_flight":
				config.MaxInFlight = int(number)
			case "max_attempts":
				config.MaxAttempts = int(number)
			}
		case "delivery_timeout_ms":
			config.DeliveryTimeoutMilliseconds = number
		case "shutdown_drain_timeout_ms":
			config.ShutdownDrainTimeoutMilliseconds = number
		case "retry_initial_backoff_ms":
			config.RetryInitialBackoffMilliseconds = number
		case "retry_max_backoff_ms":
			config.RetryMaxBackoffMilliseconds = number
		}
	}
	return config, config.Validate()
}

// Fields 业务作用：向宿主交付冻结通知声明的独立副本，不把声明计划当作已生效实现或资源。
// 参数说明: 无。
// 返回：原快照版本、完整预算及有序渠道和引用副本；零值拒绝，修改返回值不改写计划。
func (p *NotificationPlan) Fields() (NotificationPlanFields, error) {
	if p == nil || p.state == nil {
		return NotificationPlanFields{}, ErrNotificationConfigInvalid
	}
	fields := p.state.fields
	fields.Providers = append([]NotificationProviderDeclaration(nil), fields.Providers...)
	fields.References = append([]string(nil), fields.References...)
	return fields, nil
}

// String 业务作用：格式化通知声明计划时隐藏配置、渠道目录及引用材料。
// 参数说明: 无。
// 返回：固定类型标识，不读取环境或业务实现。
func (p NotificationPlan) String() string {
	return "napp.NotificationPlan"
}

// GoString 业务作用：详细格式化也保持冻结通知声明私有。
// 参数说明: 无。
// 返回：与普通格式化相同的固定标识。
func (p NotificationPlan) GoString() string {
	return p.String()
}

// observeNotificationConfig 业务作用：用固定分类观察同代通知计划准备、拒绝与恢复，不输出渠道名、配置或错误正文。
// 参数说明：
// - ctx：原任务元数据，nil只用于非法输入诊断。
// - version：原快照版本，独立Resolution入口为零。
// - completed：是否已交付整份有效计划。
// - err：原错误引用，只比较固定哨兵及静态错误类型，不执行其方法。
// 返回：准备恢复INFO、非法声明或期限WARN、取消INFO及来源或异常ERROR，固定五类限频且不持控制锁。
func observeNotificationConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range notificationConfigFaults {
			if event := notificationConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Notification plan preparation recovered", "operation", "notification_plan_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Notification plan prepared", "operation", "notification_plan_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	if _, invalid := err.(*notify.ConfigError); invalid {
		category, level, reason = 0, slog.LevelWarn, "invalid"
	} else {
		switch err {
		case ErrNotificationConfigInvalid, ErrConfigSnapshotInvalid:
			category, level, reason = 0, slog.LevelWarn, "invalid"
		case context.Canceled:
			category, level, reason = 1, slog.LevelInfo, "canceled"
		case context.DeadlineExceeded:
			category, level, reason = 3, slog.LevelWarn, "deadline_exceeded"
		case nil:
			category, reason = 4, "abnormal_exit"
		}
	}
	if event := notificationConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Notification plan preparation rejected", "operation", "notification_plan_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
