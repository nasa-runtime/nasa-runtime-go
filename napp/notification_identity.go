package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	core "nasa/namapper-core"
	metrics "nasa/nametrics-core"
	"nasa/naml"
	notify "nasa/nanotify-core"
	"nasa/natx"
)

var ErrNotificationIdentityConfigInvalid = errors.New("napp: invalid notification deployment identity configuration")
var notificationIdentityConfigFaults [5]nalog.EventGate

// ParseNotificationIdentityFromMetrics 业务作用：复用同份配置的完整指标部署身份及遥测冲突门禁，冻结通知的四项归属。
// 参数说明：
// - ctx：读取、验证及交付的原预算和任务元数据，任务标识不作为部署身份。
// - source：原已求值Resolution，身份和遥测别名都从其中读取，不获取其它配置或运行期环境。
// - defaults：指标身份使用的显式应用名、local实例及宿主遥测约束，不生成PID或主机缺省。
// 返回：有界不可变通知身份或原错误；要求完整指标身份，不判断出口是否启用，不安装通知服务或创建运行资源。
func ParseNotificationIdentityFromMetrics(ctx context.Context, source *naml.Resolution, defaults metrics.IdentityDefaults) (notify.NotificationIdentity, error) {
	if source == nil || source.Report().Nodes == 0 {
		observeNotificationIdentityConfig(ctx, 0, false, ErrNotificationIdentityConfigInvalid)
		return notify.NotificationIdentity{}, ErrNotificationIdentityConfigInvalid
	}
	frozen := *source
	return parseNotificationIdentityFromMetrics(ctx, &frozen, defaults, 0)
}

// NotificationIdentityFromMetrics 业务作用：让通知从当前固定快照取得与指标及遥测一致的部署身份，后续配置发布不重写返回值。
// 参数说明：
// - ctx：原投影预算与任务元数据。
// - defaults：与同快照指标身份一致的显式缺省及遥测约束。
// 返回：原快照的完整四字段通知身份；零值快照、身份缺失、非法或冲突时拒绝，不推断进程环境或请求归属。
func (s *ConfigSnapshot) NotificationIdentityFromMetrics(ctx context.Context, defaults metrics.IdentityDefaults) (notify.NotificationIdentity, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		observeNotificationIdentityConfig(ctx, 0, false, ErrNotificationIdentityConfigInvalid)
		return notify.NotificationIdentity{}, ErrNotificationIdentityConfigInvalid
	}
	frozen, version := *s.resolution, s.version
	return parseNotificationIdentityFromMetrics(ctx, &frozen, defaults, version)
}

// parseNotificationIdentityFromMetrics 业务作用：在同代完整指标身份通过后只选择服务、实例、环境及集群，不把其它标签扩展为通知材料。
// 参数说明：
// - ctx：原预算与日志任务元数据。
// - source：宿主回调前捕获的原Resolution。
// - defaults：已按值固定的显式身份缺省与遥测约束。
// - version：原快照版本，独立Resolution入口为零。
// 返回：四项独立有界归属；缺省及同根telemetry沿指标核心验证，取消或异常不交付部分值，不调用渠道或读取数据库。
func parseNotificationIdentityFromMetrics(ctx context.Context, source *naml.Resolution, defaults metrics.IdentityDefaults, version uint64) (identity notify.NotificationIdentity, err error) {
	completed := false
	defer func() {
		observeNotificationIdentityConfig(ctx, version, completed && err == nil, err)
	}()
	if ctx == nil {
		return notify.NotificationIdentity{}, ErrNotificationIdentityConfigInvalid
	}
	frozen, err := parseMetricsIdentity(ctx, source, defaults, version)
	if err != nil {
		return notify.NotificationIdentity{}, err
	}
	labels, err := frozen.Labels()
	if err != nil {
		return notify.NotificationIdentity{}, err
	}
	var fields notify.NotificationIdentityFields
	for _, label := range labels {
		switch label.Name {
		case "service_name":
			fields.Service = label.Value
		case "service_instance_id":
			fields.Instance = label.Value
		case "deployment_environment":
			fields.Environment = new(label.Value)
		case "cluster":
			fields.Cluster = new(label.Value)
		}
	}
	prepared, err := notify.NewNotificationIdentity(fields)
	if err != nil {
		return notify.NotificationIdentity{}, err
	}
	// 原身份及通知副本都完整后再交付，宿主取消不能留下可被误用为成功的部分身份。
	if err := ctx.Err(); err != nil {
		return notify.NotificationIdentity{}, err
	}
	completed = true
	return prepared, nil
}

// ParseSQLNotificationPlanWithMetricsIdentity 业务作用：把同份配置的完整观测身份和三类SQL通知规则一次冻结，避免宿主分别读取时混用代际。
// 参数说明：
// - ctx：身份、规则及交付共用的原预算。
// - source：同一已求值Resolution，身份、遥测别名、规则和渠道都从其中读取。
// - sources：最多64个尚未绑定取池通知的原池与容量配置。
// - catalog：实际Mapper的原静态目录，覆盖和阈值保留同一权威。
// - defaults：同代指标身份的显式缺省及遥测约束。
// 返回：完整统一通知计划或原原因，不需要宿主另传身份，不创建SQL来源、队列或client。
func ParseSQLNotificationPlanWithMetricsIdentity(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, defaults metrics.IdentityDefaults) (*SQLNotificationPlan, error) {
	if source == nil || source.Report().Nodes == 0 || catalog == nil || len(sources) > MaxConnectionAcquireAlertSources {
		observeSQLNotificationConfig(ctx, 0, false, ErrSQLNotificationConfigInvalid)
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen, methods, directory := *source, *catalog, append([]natx.SourceConfig(nil), sources...)
	return parseSQLNotificationPlanWithMetricsIdentity(ctx, &frozen, directory, &methods, defaults, 0)
}

// SQLNotificationPlanWithMetricsIdentity 业务作用：将当前固定快照的指标归属及完整SQL通知计划一同冻结，保留唯一渠道计划和配置版本。
// 参数说明：
// - ctx：同次准备的原预算。
// - sources：原池与容量目录，名称唯一且尚未绑定取池通知。
// - catalog：原静态方法目录，不能按名称替代。
// - defaults：同快照指标身份的显式缺省及遥测约束。
// 返回：同快照身份、阈值和引用的完整计划，零值或非法输入拒绝，不交付半份结果或运行资源。
func (s *ConfigSnapshot) SQLNotificationPlanWithMetricsIdentity(ctx context.Context, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, defaults metrics.IdentityDefaults) (*SQLNotificationPlan, error) {
	if s == nil || s.version == 0 || s.resolution == nil || catalog == nil || len(sources) > MaxConnectionAcquireAlertSources {
		observeSQLNotificationConfig(ctx, 0, false, ErrSQLNotificationConfigInvalid)
		return nil, ErrSQLNotificationConfigInvalid
	}
	frozen, methods, directory, version := *s.resolution, *catalog, append([]natx.SourceConfig(nil), sources...), s.version
	return parseSQLNotificationPlanWithMetricsIdentity(ctx, &frozen, directory, &methods, defaults, version)
}

// parseSQLNotificationPlanWithMetricsIdentity 业务作用：在入口已捕获的单份配置中先验证完整部署归属，再编译原来源及方法通知。
// 参数说明：
// - ctx：两个准备阶段共享的原预算。
// - source：已固定的原Resolution。
// - sources：入口独立复制的原池目录。
// - catalog：入口固定的原方法目录。
// - defaults：同代指标身份的显式缺省及遥测约束。
// - version：原快照版本，独立Resolution为零。
// 返回：只有身份和完整SQL通知均成立时交付计划，失败不发布已准备子值，不执行SQL或渠道。
func parseSQLNotificationPlanWithMetricsIdentity(ctx context.Context, source *naml.Resolution, sources []natx.SourceConfig, catalog *core.MapperMethodCatalog, defaults metrics.IdentityDefaults, version uint64) (*SQLNotificationPlan, error) {
	identity, err := parseNotificationIdentityFromMetrics(ctx, source, defaults, version)
	if err != nil {
		return nil, err
	}
	return parseSQLNotificationPlan(ctx, source, sources, catalog, identity, version)
}

// observeNotificationIdentityConfig 业务作用：以固定来源记录通知部署归属的准备、拒绝和恢复，不将身份值或遥测材料写入日志。
// 参数说明：
// - ctx：原准备任务元数据，nil用于输入拒绝。
// - version：原配置快照版本。
// - completed：完整四字段身份是否已通过交付门禁。
// - err：固定哨兵或原context原因，不执行Error、Is或Unwrap。
// 返回：成功及恢复INFO、取消INFO、非法或冲突及期限WARN、读取及异常ERROR；固定五类限频，无材料输出。
func observeNotificationIdentityConfig(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range notificationIdentityConfigFaults {
			if event := notificationIdentityConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Notification deployment identity preparation recovered", "operation", "notification_identity_recovered", "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Notification deployment identity prepared", "operation", "notification_identity_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrNotificationIdentityConfigInvalid, ErrMetricsIdentityConfigInvalid, ErrConfigSnapshotInvalid, metrics.ErrInvalid, notify.ErrInvalid:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case metrics.ErrConflict:
		category, level, reason = 1, slog.LevelWarn, "identity_conflict"
	case context.Canceled:
		category, level, reason = 3, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 4, slog.LevelWarn, "deadline_exceeded"
	case nil:
		reason = "abnormal_exit"
	}
	if event := notificationIdentityConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Notification deployment identity preparation rejected", "operation", "notification_identity_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
