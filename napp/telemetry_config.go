package napp

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	metrics "nasa/nametrics-core"
	"nasa/natelemetry"
)

const telemetryConfigPath = "telemetry"

var ErrTelemetryPlan = errors.New("napp: invalid telemetry plan")

// TelemetryPlan 固定启动代遥测启用、采样、队列、HTTP 目的地和同代部署配置。
type TelemetryPlan struct {
	snapshot       *ConfigSnapshot
	declaration    any
	identity       any
	exists         bool
	identityExists bool
	enabled        bool
	service        string
	instance       string
	queue          uint64
	sampleRatio    float64
	spanEndpoint   string
	metricEndpoint string
	metricInterval uint64
	encoding       natelemetry.OTLPEncoding
}

// TelemetryPlan 业务作用：从唯一启动快照固定遥测与统一身份声明，供 Service 或 Batch 装配。
// 参数说明：
// - ctx：读取配置和校验完整声明的共同取消范围。
// 返回：显式安装时可用的计划，缺省采用日志 sink。坏类型、未知键以及超出启用范围的配置拒绝整体。
func (s *ConfigSnapshot) TelemetryPlan(ctx context.Context) (*TelemetryPlan, error) {
	if ctx == nil || s == nil || s.resolution == nil || s.version == 0 {
		return nil, ErrTelemetryPlan
	}
	frozen := ConfigSnapshot{
		version:    s.version,
		resolution: s.resolution,
	}
	node, exists, err := frozen.Lookup(ctx, telemetryConfigPath)
	if err != nil {
		return nil, err
	}
	identity, identityExists, err := frozen.Lookup(ctx, MetricsIdentityConfigPath)
	if err != nil {
		return nil, err
	}
	plan := &TelemetryPlan{
		snapshot:       &frozen,
		declaration:    node,
		identity:       identity,
		exists:         exists,
		identityExists: identityExists,
		enabled:        true,
		queue:          natelemetry.DefaultSpanQueueCapacity,
		sampleRatio:    1,
		metricInterval: 10_000,
		encoding:       natelemetry.OTLPJSON,
	}
	if node != nil {
		fields, ok := node.(map[string]any)
		if !ok || !plan.parse(fields) {
			return nil, ErrTelemetryPlan
		}
	}
	if plan.enabled && (plan.queue < 1 || plan.queue > natelemetry.MaxSpanQueueCapacity ||
		len(plan.service) > 128 || len(plan.instance) > 128 || math.IsNaN(plan.sampleRatio) ||
		plan.sampleRatio < 0 || plan.sampleRatio > 1 || plan.metricEndpoint != "" &&
		(plan.metricInterval < 1000 || plan.metricInterval > 300_000)) {
		return nil, ErrTelemetryPlan
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return plan, nil
}

// parse 业务作用：在原固定计划上填充完整遥测参数，禁用态仍检查字段形状与端点语法。
// 参数说明：
// - fields：原遥测对象中的全部待审字段。
// 返回：字段可完整解析时为真，失败的计划不得交付宿主。
func (p *TelemetryPlan) parse(fields map[string]any) bool {
	for key, value := range fields {
		var ok bool
		switch key {
		case "enabled":
			p.enabled, ok = value.(bool)
		case "service_name":
			p.service, ok = value.(string)
		case "service_instance_id":
			p.instance, ok = value.(string)
		case "queue_capacity":
			p.queue, ok = configUnsigned(value)
		case "root_sample_ratio":
			switch number := value.(type) {
			case float64:
				p.sampleRatio, ok = number, true
			case int64:
				p.sampleRatio, ok = float64(number), true
			case uint64:
				p.sampleRatio, ok = float64(number), true
			}
		case "metrics_interval_ms":
			p.metricInterval, ok = configUnsigned(value)
		case "otlp_encoding":
			format, text := value.(string)
			p.encoding = natelemetry.OTLPEncoding(format)
			ok = text && (p.encoding == natelemetry.OTLPJSON || p.encoding == natelemetry.OTLPProtobuf)
		case "otlp_endpoint":
			p.spanEndpoint, ok = telemetryEndpoint(value)
		case "otlp_metrics_endpoint":
			p.metricEndpoint, ok = telemetryEndpoint(value)
		}
		if !ok {
			return false
		}
	}
	return true
}

// telemetryEndpoint 业务作用：将原可选端点固定为真实 HTTP 或 HTTPS 出口，空白表示未配置出口。
// 参数说明：
// - value：原端点值或空节点。
// 返回：完整地址及是否合法。畸形声明在启动任何任务前拒绝。
func telemetryEndpoint(value any) (string, bool) {
	endpoint, ok := optionalConfigString(value)
	if !ok {
		return "", false
	}
	if endpoint == nil || strings.TrimSpace(*endpoint) == "" {
		return "", true
	}
	return *endpoint, natelemetry.ValidateOTLPHTTPEndpoint(*endpoint) == nil
}

// resource 业务作用：为本次应用创建 trace 和 metrics 共用的固定服务与部署属性。
// 参数说明：
// - ctx：统一身份投影及最终交付的启动预算。
// - applicationName：宿主声明的业务名称，未声明时使用运行时默认值。
// - applicationID：宿主分配给当前实际应用的进程内身份。
// - started：当前遥测启动时刻，默认实例身份与累计时点来自同一实际时间。
// 返回：完整 OTLP 资源身份。有统一观测配置时沿原身份约束匹配，冲突拒绝启动。
func (p *TelemetryPlan) resource(ctx context.Context, applicationName string, applicationID uint64, started time.Time) (natelemetry.OTLPResource, error) {
	if applicationName == "" {
		applicationName = "nasa-runtime-go"
	}
	fallbackInstance := fmt.Sprintf("%d-%d-%d", os.Getpid(), started.UnixNano(), applicationID)
	resource := natelemetry.OTLPResource{
		ServiceName:       p.service,
		ServiceInstanceID: p.instance,
	}
	if strings.TrimSpace(resource.ServiceName) == "" {
		resource.ServiceName = applicationName
	}
	if strings.TrimSpace(resource.ServiceInstanceID) == "" {
		resource.ServiceInstanceID = fallbackInstance
	}
	if !p.identityExists {
		return resource, ctx.Err()
	}
	identity, err := p.snapshot.MetricsIdentity(ctx, metrics.IdentityDefaults{
		Application:   applicationName,
		LocalInstance: fallbackInstance,
	})
	if err != nil {
		return natelemetry.OTLPResource{}, err
	}
	labels, err := identity.Labels()
	if err != nil {
		return natelemetry.OTLPResource{}, err
	}
	fields := make(map[string]string, len(labels))
	for _, label := range labels {
		fields[label.Name] = label.Value
	}
	resource.ServiceName = fields["service_name"]
	resource.ServiceInstanceID = fields["service_instance_id"]
	for _, name := range []struct {
		label     string
		attribute string
	}{
		{
			label:     "deployment_environment",
			attribute: "deployment.environment.name",
		},
		{
			label:     "cluster",
			attribute: "cluster",
		},
		{
			label:     "region",
			attribute: "cloud.region",
		},
		{
			label:     "zone",
			attribute: "cloud.availability_zone",
		},
		{
			label:     "service_version",
			attribute: "service.version",
		},
	} {
		if value, exists := fields[name.label]; exists {
			resource.Attributes = append(resource.Attributes, natelemetry.SpanAttribute{
				Key:   name.attribute,
				Value: value,
			})
		}
	}
	return resource, ctx.Err()
}
