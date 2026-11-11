package napp

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"strings"
	"time"
	"unicode"

	"nasa/nalog"
	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
)

type MetricsListener string

const (
	MetricsListenerDedicated MetricsListener = "dedicated"
	MetricsListenerWeb       MetricsListener = "web"
)

var (
	ErrMetricsScrapeConfigInvalid = errors.New("napp: invalid metrics scrape configuration")
	ErrMetricsScrapeUnsupported   = errors.New("napp: metrics export mode is unavailable for scrape assembly")
	ErrMetricsScrapeDisabled      = errors.New("napp: metrics scrape is disabled")
	metricsScrapeFaults           [2][7]nalog.EventGate
)

type MetricsScrapeEndpoint struct {
	Listener              MetricsListener
	Bind                  *string
	Path                  string
	MaxConcurrentRequests int
	ReadTimeout           time.Duration
	Authentication        bool
}

type MetricsScrapePlan struct {
	state *metricsScrapeState
}

type metricsScrapeState struct {
	config    ConfigSnapshot
	enabled   bool
	endpoint  MetricsScrapeEndpoint
	reference string
}

// MetricsScrape 业务作用：冻结同一配置快照的抓取声明，使路径、请求预算和凭据读取不会跨配置换代拼接。
// 参数说明：
// - ctx：节点读取、静态审计及交付前的原预算，不读取外部来源或安装路由。
// 返回：有穷抓取计划；缺失观测配置得到停用默认计划，非法结构或活跃的未支持传输整体拒绝，不创建监听器或读取凭据。
func (s *ConfigSnapshot) MetricsScrape(ctx context.Context) (plan *MetricsScrapePlan, err error) {
	version := uint64(0)
	defer func() {
		observeMetricsScrape(ctx, 0, version, plan != nil && err == nil, err)
	}()
	if ctx == nil || s == nil || s.version == 0 || s.resolution == nil || s.resolution.Report().Nodes == 0 {
		return nil, ErrMetricsScrapeConfigInvalid
	}
	// 先固定配置和可选材料句柄，context宿主回调不能把计划切换到另一代来源。
	frozen := *s
	resolution := *s.resolution
	frozen.resolution = &resolution
	if s.secrets != nil {
		secrets := *s.secrets
		frozen.secrets = &secrets
	}
	version = frozen.version
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, found, err := resolution.Lookup(metricsBorrowContext{Context: ctx}, "grafana")
	if err != nil {
		return nil, restoreMetricsFailure(err)
	}
	state := &metricsScrapeState{
		config: frozen,
		endpoint: MetricsScrapeEndpoint{
			Listener:              MetricsListenerDedicated,
			Path:                  "/metrics",
			MaxConcurrentRequests: 4,
			ReadTimeout:           2 * time.Second,
		},
	}
	if found {
		grafana, ok := value.(map[string]any)
		if !ok {
			return nil, ErrMetricsScrapeConfigInvalid
		}
		if value, exists := grafana["observability"]; exists {
			observability, ok := value.(map[string]any)
			if !ok {
				return nil, ErrMetricsScrapeConfigInvalid
			}
			// 命名空间拼写错误不能静默回退为停用或匿名；其它已知子树只在此确认容器形状。
			for field, value := range observability {
				switch field {
				case "enabled", "prometheus":
				case "identity", "collectors", "provisioning":
					if _, object := value.(map[string]any); !object {
						return nil, ErrMetricsScrapeConfigInvalid
					}
				default:
					return nil, ErrMetricsScrapeConfigInvalid
				}
			}
			if value, exists := observability["enabled"]; exists {
				state.enabled, ok = value.(bool)
				if !ok {
					return nil, ErrMetricsScrapeConfigInvalid
				}
			}
			if value, exists := observability["prometheus"]; exists {
				prometheus, ok := value.(map[string]any)
				if !ok {
					return nil, ErrMetricsScrapeConfigInvalid
				}
				for field, value := range prometheus {
					switch field {
					case "export_mode", "scrape":
					case "remote_write":
						if _, object := value.(map[string]any); !object {
							return nil, ErrMetricsScrapeConfigInvalid
						}
					default:
						return nil, ErrMetricsScrapeConfigInvalid
					}
				}
				if value, exists := prometheus["export_mode"]; exists {
					mode, ok := value.(string)
					if !ok || mode != "scrape" && mode != "remote_write" && mode != "both" {
						return nil, ErrMetricsScrapeConfigInvalid
					}
					if state.enabled && mode != "scrape" {
						// 不能把未建立的主动推送责任静默裁成只有抓取，活跃配置必须与实际出口能力一致。
						return nil, ErrMetricsScrapeUnsupported
					}
				}
				if value, exists := prometheus["scrape"]; exists {
					if err := state.parse(value); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &MetricsScrapePlan{state: state}, nil
}

// parse 业务作用：只接纳固定抓取字段和原生类型，并在任何凭据读取之前审计字面路径、地址和请求范围。
// 参数说明：
// - value：由原Resolver预算约束并复制的scrape子树。
// 返回：完整更新私有未发布计划；未知字段、显式null、类型或范围非法时拒绝，不强制转换或规范化原值。
func (s *metricsScrapeState) parse(value any) error {
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 6 {
		return ErrMetricsScrapeConfigInvalid
	}
	for name, value := range mapping {
		switch name {
		case "listener":
			text, ok := value.(string)
			if !ok || text != string(MetricsListenerDedicated) && text != string(MetricsListenerWeb) {
				return ErrMetricsScrapeConfigInvalid
			}
			s.endpoint.Listener = MetricsListener(text)
		case "bind":
			text, ok := value.(string)
			if !ok {
				return ErrMetricsScrapeConfigInvalid
			}
			address, err := netip.ParseAddrPort(text)
			if err != nil || address.Addr().Zone() != "" {
				return ErrMetricsScrapeConfigInvalid
			}
			s.endpoint.Bind = &text
		case "path":
			text, ok := value.(string)
			if !ok || !strings.HasPrefix(text, "/") || len(text) > 128 || strings.Contains(text, "..") || strings.ContainsAny(text, "?#{}*") || strings.ContainsFunc(text, unicode.IsControl) {
				return ErrMetricsScrapeConfigInvalid
			}
			s.endpoint.Path = text
		case "max_concurrent_requests":
			count, valid := metricsScrapeInteger(value, 1, 32)
			if !valid {
				return ErrMetricsScrapeConfigInvalid
			}
			s.endpoint.MaxConcurrentRequests = int(count)
		case "request_timeout_ms":
			milliseconds, valid := metricsScrapeInteger(value, 100, 10_000)
			if !valid {
				return ErrMetricsScrapeConfigInvalid
			}
			s.endpoint.ReadTimeout = time.Duration(milliseconds) * time.Millisecond
		case "auth":
			if err := s.parseAuth(value); err != nil {
				return err
			}
		default:
			return ErrMetricsScrapeConfigInvalid
		}
	}
	return nil
}

// parseAuth 业务作用：固定认证模式与同代材料引用，停用时只校验结构，不取得读取权威。
// 参数说明：
// - value：只含mode和可选token的对象，token始终要求原生字符串。
// 返回：启用的bearer必须具备严格secret://引用；none不使用闲置引用取得材料读取权威，不建立认证失败后的匿名回退。
func (s *metricsScrapeState) parseAuth(value any) error {
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 2 {
		return ErrMetricsScrapeConfigInvalid
	}
	mode, reference, supplied := "none", "", false
	for name, value := range mapping {
		text, ok := value.(string)
		if !ok {
			return ErrMetricsScrapeConfigInvalid
		}
		switch name {
		case "mode":
			mode = text
		case "token":
			reference, supplied = text, true
		default:
			return ErrMetricsScrapeConfigInvalid
		}
	}
	if mode != "none" && mode != "bearer" {
		return ErrMetricsScrapeConfigInvalid
	}
	s.endpoint.Authentication = mode == "bearer"
	if s.enabled && s.endpoint.Authentication {
		id, valid := strings.CutPrefix(reference, "secret://")
		if !supplied || !valid || !validApplicationSecretID(id) {
			return ErrMetricsScrapeConfigInvalid
		}
		s.reference = reference
	}
	return nil
}

// metricsScrapeInteger 业务作用：保持配置整数与字符串、浮点的类型区别，拒绝溢出或隐式预算扩大。
// 参数说明：
// - value：Resolution归一化后的配置标量。
// - minimum：该字段的最小正值。
// - maximum：该字段的静态硬上限。
// 返回：仅原生非负整数且落在闭区间内时成功，不做乘法或截断。
func metricsScrapeInteger(value any, minimum, maximum uint64) (uint64, bool) {
	var number uint64
	switch current := value.(type) {
	case int64:
		if current < 0 {
			return 0, false
		}
		number = uint64(current)
	case uint64:
		number = current
	default:
		return 0, false
	}
	return number, number >= minimum && number <= maximum
}

// Enabled 业务作用：让宿主决定是否装配当前抓取计划，不把缺省停用解释为已准备出口。
// 参数说明: 无。
// 返回：声明的启用状态；零值计划返回ErrMetricsScrapeConfigInvalid，不查询新的配置快照。
func (p *MetricsScrapePlan) Enabled() (bool, error) {
	if p == nil || p.state == nil {
		return false, ErrMetricsScrapeConfigInvalid
	}
	return p.state.enabled, nil
}

// Endpoint 业务作用：交付宿主监听和路由装配所需的独立静态元数据，不推断实际服务器地址或扩大控制权。
// 参数说明: 无。
// 返回：路径、监听归属、可选原bind与预算副本；零值计划拒绝，修改返回的Bind不影响原计划。
func (p *MetricsScrapePlan) Endpoint() (MetricsScrapeEndpoint, error) {
	if p == nil || p.state == nil {
		return MetricsScrapeEndpoint{}, ErrMetricsScrapeConfigInvalid
	}
	endpoint := p.state.endpoint
	if endpoint.Bind != nil {
		bind := *endpoint.Bind
		endpoint.Bind = &bind
	}
	return endpoint, nil
}

// HTTPConfig 业务作用：从原计划同代材料准备认证并应用抓取预算，供Handler或受管组件后续完整构造。
// 参数说明：
// - ctx：同代材料读取和交付前的预算，不延长原配置或材料生命周期。
// - base：宿主读者和目录、快照、文本预算；AccessToken须为空，避免已有认证被配置静默覆盖。
// 返回：固定请求并发、期限及认证配置；停用、预算非法、材料失败或取消拒绝，既有来源不被调用或关闭。
func (p *MetricsScrapePlan) HTTPConfig(ctx context.Context, base metricHTTP.Config) (config metricHTTP.Config, err error) {
	version := uint64(0)
	completed := false
	defer func() {
		observeMetricsScrape(ctx, 1, version, completed, err)
	}()
	if ctx == nil || p == nil || p.state == nil {
		return metricHTTP.Config{}, ErrMetricsScrapeConfigInvalid
	}
	state := p.state
	version = state.config.version
	if !state.enabled {
		// 停用计划没有读取凭据或准备出口的权威，不能因为调用装配方法而隐式启用。
		return metricHTTP.Config{}, ErrMetricsScrapeDisabled
	}
	// 既有认证不能被none或新引用覆盖，材料读取之前也必须具备完整独立输出预算。
	if base.AccessToken != nil || base.SnapshotLimits.MaxLabelBytes < 1 || base.SnapshotLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes || base.TextLimits.MaxBytes < 1 || base.TextLimits.MaxBytes > metrics.MaxPrometheusBytes {
		return metricHTTP.Config{}, ErrMetricsScrapeConfigInvalid
	}
	if _, err := metrics.NewGroup(nil, base.GroupLimits); err != nil {
		return metricHTTP.Config{}, err
	}
	if err := ctx.Err(); err != nil {
		return metricHTTP.Config{}, err
	}
	config = base
	config.MaxConcurrent, config.ReadTimeout = state.endpoint.MaxConcurrentRequests, state.endpoint.ReadTimeout
	if state.endpoint.Authentication {
		token, err := state.config.MetricsAccessToken(ctx, state.reference)
		if err != nil {
			return metricHTTP.Config{}, err
		}
		config.AccessToken = token
	}
	if err := ctx.Err(); err != nil {
		return metricHTTP.Config{}, err
	}
	completed = true
	return config, nil
}

// String 业务作用：计划默认诊断不展开地址、路由、配置或凭据引用。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MetricsScrapePlan) String() string {
	return "napp.MetricsScrapePlan"
}

// GoString 业务作用：详细格式化同样保留原配置及材料读取能力私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MetricsScrapePlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构化诊断不展开计划持有的同代材料能力和凭据引用。
// 参数说明: 无。
// 返回：固定类型摘要，不输出配置或监听信息。
func (p MetricsScrapePlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}

// observeMetricsScrape 业务作用：按固定计划与装配阶段记录拒绝和恢复，不输出配置、路径、地址或凭据。
// 参数说明：
// - ctx：原任务关联。
// - phase：固定解析或HTTP配置准备阶段。
// - version：原配置期望版本，仅作诊断。
// - completed：该阶段是否完整成功。
// - err：原错误，只比较固定哨兵，不格式化或递归识别外部错误。
// 返回：准备/恢复INFO、结构/不支持/停用/期限WARN、材料/读取/异常ERROR、取消INFO，日志不持控制锁。
func observeMetricsScrape(ctx context.Context, phase int, version uint64, completed bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if completed {
		for category := range metricsScrapeFaults[phase] {
			if event := metricsScrapeFaults[phase][category].Recovery(); event.Emit {
				applicationLogger.InfoContext(ctx, "Metrics scrape preparation recovered", "operation", "metrics_scrape_recovered", "phase", phase, "version", version, "category", category, "suppressed", event.Suppressed)
			}
		}
		applicationLogger.InfoContext(ctx, "Metrics scrape preparation completed", "operation", "metrics_scrape_prepared", "phase", phase, "version", version)
		return
	}
	category, level, reason := 3, slog.LevelError, "source"
	switch err {
	case ErrMetricsScrapeConfigInvalid, ErrMetricsAccessTokenInput, metricHTTP.ErrInvalid, metrics.ErrInvalid, metrics.ErrCapacity:
		category, level, reason = 0, slog.LevelWarn, "invalid"
	case ErrMetricsScrapeUnsupported:
		category, level, reason = 1, slog.LevelWarn, "unsupported"
	case ErrMetricsScrapeDisabled:
		category, level, reason = 2, slog.LevelWarn, "disabled"
	case context.Canceled:
		category, level, reason = 4, slog.LevelInfo, "canceled"
	case context.DeadlineExceeded:
		category, level, reason = 5, slog.LevelWarn, "deadline_exceeded"
	case nil:
		category, reason = 6, "abnormal_exit"
	}
	if event := metricsScrapeFaults[phase][category].Failure(); event.Emit {
		applicationLogger.Log(ctx, level, "Metrics scrape preparation rejected", "operation", "metrics_scrape_rejected", "phase", phase, "version", version, "reason", reason, "suppressed", event.Suppressed)
	}
}
