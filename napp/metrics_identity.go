package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	metrics "nasa/nametrics-core"
	"nasa/naml"
)

const MetricsIdentityConfigPath = "grafana.observability.identity"

var ErrMetricsIdentityConfigInvalid = errors.New("napp: invalid metrics identity configuration")
var metricsIdentityConfigFaults [5]nalog.EventGate

// ParseMetricsIdentity 业务作用：从同一份已求值配置冻结部署身份，并与同根遥测归属核对后交给出口装配。
// 参数说明：
// - ctx：字段读取、身份验证和交付前的原预算，不重新求值表达式或读取环境。
// - source：已完整求值的固定结果，只投影grafana.observability.identity及两个telemetry身份别名。
// - defaults：宿主显式提供的服务名、local实例缺省和可选遥测归属，不推断主机身份。
// 返回：可交给MetricsHTTPOptions.Identity的固定身份；非法、冲突或取消不交付部分值，不判断出口是否启用。
func ParseMetricsIdentity(ctx context.Context, source *naml.Resolution, defaults metrics.IdentityDefaults) (identity *metrics.Identity, err error) {
	if source == nil || source.Report().Nodes == 0 {
		observeMetricsIdentity(ctx, 0, false, ErrMetricsIdentityConfigInvalid)
		return nil, ErrMetricsIdentityConfigInvalid
	}
	// context可以执行宿主代码，先固定原结果句柄，公开句柄清零不能切换本次配置来源。
	frozen := *source
	return parseMetricsIdentity(ctx, &frozen, defaults, 0)
}

// MetricsIdentity 业务作用：从当前固定配置快照投影部署身份，避免配置发布期间跨快照拼接指标与遥测字段。
// 参数说明：
// - ctx：本次投影预算。
// - defaults：宿主显式缺省与已有遥测归属。
// 返回：原快照的完整固定身份；零值快照拒绝，后续配置视图发布不会改变返回身份或已经装配的组件。
func (s *ConfigSnapshot) MetricsIdentity(ctx context.Context, defaults metrics.IdentityDefaults) (*metrics.Identity, error) {
	if s == nil || s.version == 0 || s.resolution == nil {
		observeMetricsIdentity(ctx, 0, false, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	frozen, version := *s.resolution, s.version
	return parseMetricsIdentity(ctx, &frozen, defaults, version)
}

// parseMetricsIdentity 业务作用：在独立字段读取之间保持原配置身份，并只接纳有穷部署字段和原遥测别名。
// 参数说明：
// - ctx：原取消和任务日志关联。
// - source：入口已经固定的独立Resolution句柄。
// - defaults：核心身份构造使用的显式默认值。
// - version：原ConfigSnapshot的期望版本，直接Resolution投影为零，仅用于诊断。
// 返回：整份身份或原错误；错误观察不执行任意外部错误方法，不读取无关配置段或来源材料。
func parseMetricsIdentity(ctx context.Context, source *naml.Resolution, defaults metrics.IdentityDefaults, version uint64) (identity *metrics.Identity, err error) {
	defer func() {
		observeMetricsIdentity(ctx, version, identity != nil && err == nil, err)
	}()
	if ctx == nil {
		return nil, ErrMetricsIdentityConfigInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// naml的错误分类只接触固定外壳，原context错误在返回本层后原样交还。
	readContext := metricsBorrowContext{Context: ctx}
	value, found, err := source.Lookup(readContext, MetricsIdentityConfigPath)
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	if !found {
		return nil, ErrMetricsIdentityConfigInvalid
	}
	config, err := metricsIdentityConfig(value)
	if err != nil {
		return nil, err
	}
	prepared, err := metrics.NewIdentity(config, defaults)
	if err != nil {
		return nil, err
	}
	labels, err := prepared.Labels()
	if err != nil {
		return nil, err
	}
	for _, alias := range []string{
		"service_name",
		"service_instance_id",
	} {
		value, found, err := source.Lookup(readContext, "telemetry."+alias)
		if err != nil {
			return nil, restoreMetricsFailure(err)
		}
		declared, text := value.(string)
		if !found || !text || declared == "" {
			continue
		}
		for _, label := range labels {
			if label.Name == alias && label.Value != declared {
				// 同根非空遥测身份不能与指标归属冲突，禁止为同一进程发布互相矛盾的服务或实例。
				return nil, metrics.ErrConflict
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return prepared, nil
}

// metricsIdentityConfig 业务作用：只接纳固定七字段的原生字符串声明，防止未知字段、显式null或隐式转换改变部署归属。
// 参数说明：
// - value：naml已经复制的身份节点，复制规模仍受原Resolver预算限制。
// 返回：核心构造配置；缺失字段沿核心必填和显式默认规则，结构或类型非法拒绝整份身份。
func metricsIdentityConfig(value any) (metrics.IdentityConfig, error) {
	var config metrics.IdentityConfig
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 7 {
		return config, ErrMetricsIdentityConfigInvalid
	}
	for name, value := range mapping {
		text, ok := value.(string)
		if !ok {
			return metrics.IdentityConfig{}, ErrMetricsIdentityConfigInvalid
		}
		switch name {
		case "service_name":
			config.ServiceName = text
		case "environment":
			config.Environment = text
		case "cluster":
			config.Cluster = text
		case "instance_id":
			config.InstanceID = text
		case "region":
			config.Region = &text
		case "zone":
			config.Zone = &text
		case "service_version":
			config.ServiceVersion = &text
		default:
			return metrics.IdentityConfig{}, ErrMetricsIdentityConfigInvalid
		}
	}
	return config, nil
}

// observeMetricsIdentity 业务作用：以固定来源记录身份准备、拒绝和恢复，不把部署字段或遥测材料写入日志。
// 参数说明：
// - ctx：原任务日志关联，空值使用后台context。
// - version：原配置期望版本，仅用于同代诊断。
// - completed：是否完整交付身份。
// - err：原错误引用，只与固定哨兵比较，不格式化或解包。
// 返回：成功和恢复INFO，结构或身份冲突及期限WARN，读取与异常ERROR，正常取消INFO；日志不持配置或资源锁。
func observeMetricsIdentity(ctx context.Context, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range metricsIdentityConfigFaults {
			if event := metricsIdentityConfigFaults[category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Metrics deployment identity preparation recovered", "operation", "metrics_identity_recovered", "version", version, "category", category, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
			}
		}
		applicationLogger.InfoContext(ctx, "Metrics deployment identity prepared", "operation", "metrics_identity_prepared", "version", version)
		return
	}
	category, level, reason := 2, slog.LevelError, "source"
	switch err {
	case ErrMetricsIdentityConfigInvalid, ErrConfigSnapshotInvalid, metrics.ErrInvalid:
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
	if event := metricsIdentityConfigFaults[category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Metrics deployment identity preparation rejected", "operation", "metrics_identity_rejected", "version", version, "reason", reason, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}
