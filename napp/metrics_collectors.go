package napp

import (
	"context"
	"time"

	metrics "nasa/nametrics-core"
)

// MetricsCollectors 业务作用：从一代应用配置冻结独立资源采样的来源白名单和 I/O 度量预算。
// 参数说明：
// - ctx：配置读取及交付前的原预算。
// 返回：独立设置副本。缺失时提供停用默认值，非法结构拒绝，不读取内核或文件系统。
func (s *ConfigSnapshot) MetricsCollectors(ctx context.Context) (metrics.ResourceCollectorConfig, error) {
	if ctx == nil || s == nil || s.version == 0 || s.resolution == nil || s.resolution.Report().Nodes == 0 {
		return metrics.ResourceCollectorConfig{}, metrics.ErrResourceCollectorConfig
	}
	// 固定句柄后才执行上下文行为，宿主不能在各字段之间置换配置来源。
	resolution := *s.resolution
	value, found, err := metricsObservabilityNode(ctx, &resolution)
	if err != nil {
		return metrics.ResourceCollectorConfig{}, err
	}
	if err := ctx.Err(); err != nil {
		return metrics.ResourceCollectorConfig{}, err
	}
	if !found {
		return metrics.DefaultResourceCollectorConfig(), nil
	}
	observability, ok := value.(map[string]any)
	if !ok {
		return metrics.ResourceCollectorConfig{}, metrics.ErrResourceCollectorConfig
	}
	value, found = observability["collectors"]
	if !found {
		return metrics.DefaultResourceCollectorConfig(), nil
	}
	config, err := parseMetricsCollectorConfig(value)
	if err != nil {
		return metrics.ResourceCollectorConfig{}, err
	}
	if err := ctx.Err(); err != nil {
		return metrics.ResourceCollectorConfig{}, err
	}
	return config, nil
}

// parseMetricsCollectorConfig 业务作用：只接受受限原生标量及固定资源别名，拒绝含模糊权限或超出工作预算的声明。
// 参数说明：
// - value：配置解析器已限定复制规模的 collectors 节点。
// 返回：完整设置或错误。是否启用均须通过静态安全与容量审计。
func parseMetricsCollectorConfig(value any) (metrics.ResourceCollectorConfig, error) {
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 12 {
		return metrics.ResourceCollectorConfig{}, metrics.ErrResourceCollectorConfig
	}
	config := metrics.DefaultResourceCollectorConfig()
	for field, value := range mapping {
		switch field {
		case "enabled":
			config.Enabled, ok = value.(bool)
		case "process":
			config.Process, ok = value.(bool)
		case "cgroup":
			config.Cgroup, ok = value.(bool)
		case "filesystems":
			config.Filesystems, ok = parseMetricsCollectorSources(value)
		case "network_interfaces":
			config.NetworkInterfaces, ok = parseMetricsCollectorSources(value)
		case "io_devices":
			config.IODevices, ok = parseMetricsCollectorSources(value)
		default:
			ok = setMetricsCollectorBudget(&config, field, value)
		}
		if !ok {
			return metrics.ResourceCollectorConfig{}, metrics.ErrResourceCollectorConfig
		}
	}
	if err := config.Validate(); err != nil {
		return metrics.ResourceCollectorConfig{}, err
	}
	return config, nil
}

// parseMetricsCollectorSources 业务作用：复制只由原生文本组成的有限别名映射，防止调用者改变其它观察者的白名单。
// 参数说明：
// - value：一类系统资源的声明对象。
// 返回：独立映射，非对象、超出别名个数和非文本值拒绝。
func parseMetricsCollectorSources(value any) (map[string]string, bool) {
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 16 {
		return nil, false
	}
	result := make(map[string]string, len(mapping))
	for alias, value := range mapping {
		target, ok := value.(string)
		if !ok {
			return nil, false
		}
		result[alias] = target
	}
	return result, true
}

// setMetricsCollectorBudget 业务作用：将固定数值字段按毫秒或数量精确写入局部设置，避免类型转换放大预算。
// 参数说明：
// - config：仍未发布的资源采集设置。
// - field：已声明的配置键。
// - value：原生配置标量。
// 返回：识别且能安全表示时成功，业务上下界由完整设置统一验证。
func setMetricsCollectorBudget(config *metrics.ResourceCollectorConfig, field string, value any) bool {
	number, ok := metricsScrapeInteger(value, 0, 1048576)
	if !ok {
		return false
	}
	switch field {
	case "interval_ms":
		config.Interval = time.Duration(number) * time.Millisecond
	case "filesystem_interval_ms":
		config.FilesystemInterval = time.Duration(number) * time.Millisecond
	case "timeout_ms":
		config.Timeout = time.Duration(number) * time.Millisecond
	case "stale_after_ms":
		config.StaleAfter = time.Duration(number) * time.Millisecond
	case "max_file_bytes":
		config.MaxFileBytes = int(number)
	case "max_entries":
		config.MaxEntries = int(number)
	default:
		return false
	}
	return true
}
