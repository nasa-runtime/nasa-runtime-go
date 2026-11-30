package napp

import (
	"context"
	"strings"
	"time"

	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
	"nasa/naml"
)

// prepareMetricsExportPlans 业务作用：从一代完整配置裁决抓取和主动推送的启用状态，避免两个出口看到不一致的设置。
// 参数说明：
// - ctx：配置读取及最终交付的原预算。
// - snapshot：已经发布或正在准备的应用配置句柄，可绑定同代材料。
// 返回：两份共同冻结的出口计划。缺省停用，任一已声明结构不合法拒绝整份计划，不访问凭据或端点。
func prepareMetricsExportPlans(ctx context.Context, snapshot *ConfigSnapshot) (*metricsScrapeState, *metricsRemoteWriteState, error) {
	if ctx == nil || snapshot == nil || snapshot.version == 0 || snapshot.resolution == nil || snapshot.resolution.Report().Nodes == 0 {
		return nil, nil, ErrMetricsScrapeConfigInvalid
	}
	// 固定原代配置和材料句柄后才检查可运行宿主代码的 context。
	// 保留原材料与配置身份用于 Web 绑定，解析和读取继续使用独立捕获的快照值。
	source := *snapshot
	frozen := source
	resolution := *source.resolution
	frozen.resolution = &resolution
	if source.secrets != nil {
		secrets := *source.secrets
		frozen.secrets = &secrets
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	value, found, err := metricsObservabilityNode(ctx, &resolution)
	if err != nil {
		return nil, nil, err
	}
	scrape := &metricsScrapeState{
		config: frozen,
		source: source,
		endpoint: MetricsScrapeEndpoint{
			Listener:              MetricsListenerDedicated,
			Path:                  "/metrics",
			MaxConcurrentRequests: 4,
			ReadTimeout:           2 * time.Second,
		},
	}
	remote := &metricsRemoteWriteState{
		config:   frozen,
		timeout:  3 * time.Second,
		limits:   metrics.DefaultRemoteWriteLimits(),
		schedule: metricHTTP.DefaultRemoteWriteSchedule(),
	}
	if found {
		if err := parseMetricsExporterConfig(value, scrape, remote); err != nil {
			return nil, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return scrape, remote, nil
}

// metricsObservabilityNode 业务作用：在两个观测入口使用一致的根容器类型，缺失与错误结构保持可区分。
// 参数说明：
// - ctx：原配置读取预算。
// - resolution：固定代的应用配置视图。
// 返回：被复制的原观测节点，缺失正常，非对象根拒绝，不读取材料。
func metricsObservabilityNode(ctx context.Context, resolution *naml.Resolution) (any, bool, error) {
	value, found, err := resolution.Lookup(metricsBorrowContext{Context: ctx}, "grafana")
	if err != nil || !found {
		return nil, false, restoreMetricsFailure(err)
	}
	mapping, ok := value.(map[string]any)
	if !ok {
		return nil, false, ErrMetricsScrapeConfigInvalid
	}
	value, found = mapping["observability"]
	return value, found, nil
}

// parseMetricsExporterConfig 业务作用：先确定启用的传输模式，再使认证和端点验证只接受该模式的权限。
// 参数说明：
// - value：原配置复制出的观测节点。
// - scrape：将填入抓取设置的私有状态。
// - remote：将填入推送设置的私有状态。
// 返回：已声明字段完成严格审计，启用的出口必须具有正确地址和凭据引用，失败不发布半份计划。
func parseMetricsExporterConfig(value any, scrape *metricsScrapeState, remote *metricsRemoteWriteState) error {
	observability, ok := value.(map[string]any)
	if !ok {
		return ErrMetricsScrapeConfigInvalid
	}
	var enabled bool
	var local bool
	var prometheus map[string]any
	for field, value := range observability {
		switch field {
		case "enabled":
			enabled, ok = value.(bool)
		case "prometheus":
			prometheus, ok = value.(map[string]any)
		case "collectors":
			if _, err := parseMetricsCollectorConfig(value); err != nil {
				return err
			}
		case "identity", "provisioning":
			var mapping map[string]any
			mapping, ok = value.(map[string]any)
			if field == "identity" {
				environment, _ := mapping["environment"].(string)
				local = environment == "local"
			}
			if field == "provisioning" {
				if mode, found := mapping["mode"]; found {
					text, valid := mode.(string)
					ok = valid && (text == "disabled" || text == "platform")
					scrape.platformBind = text == "platform"
				}
			}
		default:
			return ErrMetricsScrapeConfigInvalid
		}
		if !ok {
			return ErrMetricsScrapeConfigInvalid
		}
	}
	mode := "scrape"
	for field, value := range prometheus {
		switch field {
		case "export_mode":
			mode, ok = value.(string)
			if !ok || mode != "scrape" && mode != "remote_write" && mode != "both" {
				return ErrMetricsScrapeConfigInvalid
			}
		case "scrape", "remote_write":
			if _, ok := value.(map[string]any); !ok {
				return ErrMetricsScrapeConfigInvalid
			}
		default:
			return ErrMetricsScrapeConfigInvalid
		}
	}
	scrape.enabled = enabled && mode != "remote_write"
	remote.enabled = enabled && mode != "scrape"
	if value, found := prometheus["scrape"]; found {
		if err := scrape.parse(value); err != nil {
			return err
		}
	}
	if value, found := prometheus["remote_write"]; found {
		if err := remote.parse(value); err != nil {
			return err
		}
	}
	remote.schedule.CollectionTimeout = scrape.endpoint.ReadTimeout
	if remote.timeout >= remote.schedule.Interval || remote.enabled && !validMetricsRemoteWriteEndpoint(remote.endpoint, local) {
		// 活跃推送必须指向固定受信端点，不能在地址缺失或非法时退回到仅抓取。
		return ErrMetricsRemoteWriteConfigInvalid
	}
	return nil
}

// parseMetricsExportAuth 业务作用：按各出口启用状态冻结认证权限，防止闲置引用扩大材料访问范围。
// 参数说明：
// - value：只含模式及可选引用的配置对象。
// - enabled：调用出口是否已具备读取该凭据的资格。
// 返回：是否要求 Bearer 及其严格同代引用。类型或必填引用非法拒绝。
func parseMetricsExportAuth(value any, enabled bool) (bool, string, error) {
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 2 {
		return false, "", ErrMetricsScrapeConfigInvalid
	}
	mode, reference := "none", ""
	for name, value := range mapping {
		text, ok := value.(string)
		if !ok {
			return false, "", ErrMetricsScrapeConfigInvalid
		}
		switch name {
		case "mode":
			mode = text
		case "token":
			reference = text
		default:
			return false, "", ErrMetricsScrapeConfigInvalid
		}
	}
	switch mode {
	case "none":
		return false, "", nil
	case "bearer":
		if !enabled {
			return true, "", nil
		}
		id, valid := strings.CutPrefix(reference, "secret://")
		if valid && validApplicationSecretID(id) {
			return true, reference, nil
		}
	}
	return false, "", ErrMetricsScrapeConfigInvalid
}
