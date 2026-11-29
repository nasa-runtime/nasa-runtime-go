package nametrics_platform

import (
	"encoding/json"
	"log/slog"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

type ExportMode string

const (
	ExportScrape      ExportMode = "scrape"
	ExportRemoteWrite ExportMode = "remote_write"
	ExportBoth        ExportMode = "both"
)

type DiscoveryMode string

const (
	DiscoveryAuto       DiscoveryMode = "auto"
	DiscoveryKubernetes DiscoveryMode = "kubernetes_pod"
	DiscoveryDockerDNS  DiscoveryMode = "docker_dns"
	DiscoveryExisting   DiscoveryMode = "existing"
	DiscoveryRemote     DiscoveryMode = "remote_write"
)

const platformOwnerLabel = "nasa-runtime-owner"

// DiscoveryOptions 固定逐实例指标发现的模式、地址、协议和授权引用。
type DiscoveryOptions struct {
	Scope             *Scope
	ExportMode        ExportMode
	Mode              DiscoveryMode
	KubernetesBinding bool
	Scheme            string
	Path              string
	Port              uint16
	JobName           string
	Interval          time.Duration
	ScrapeTimeout     time.Duration
	ExporterTimeout   time.Duration
	Bearer            bool
	DockerDNS         string
	Namespace         string
	TokenFile         string
	TokenSecret       string
}

// DiscoveryPlan 保存单个部署对应的固定目标发现方式和完整资源渲染参数。
type DiscoveryPlan struct {
	state *discoveryState
}

type discoveryState struct {
	scope   *scopeState
	options DiscoveryOptions
}

// DefaultDiscoveryOptions 业务作用：提供逐实例发现、默认抓取路径及有界的实际平台请求策略。
// 参数说明: 无。
// 返回：默认被动抓取、自动发现、HTTP、9464 端口、15 秒周期及 10 秒抓取超时。
func DefaultDiscoveryOptions() DiscoveryOptions {
	return DiscoveryOptions{
		ExportMode:      ExportScrape,
		Mode:            DiscoveryAuto,
		Scheme:          "http",
		Path:            "/metrics",
		Port:            9464,
		Interval:        15 * time.Second,
		ScrapeTimeout:   10 * time.Second,
		ExporterTimeout: 2 * time.Second,
	}
}

// NewDiscoveryPlan 业务作用：选择与出口一致的唯一主发现模式，冻结平台授权和目标域。
// 参数说明：
// - options：部署范围、出口模式、抓取地址及逐实例发现绑定。
// 返回：受限发现计划；未知模式、预算冲突或有效绑定缺失时拒绝，不查询 DNS 或读凭据文件。
func NewDiscoveryPlan(options DiscoveryOptions) (*DiscoveryPlan, error) {
	if options.Scope == nil || options.Scope.state == nil ||
		options.ExportMode != ExportScrape && options.ExportMode != ExportRemoteWrite && options.ExportMode != ExportBoth ||
		options.Scheme != "http" && options.Scheme != "https" ||
		!validDiscoveryPath(options.Path) || options.JobName != "" && !validIdentifier(options.JobName, 128) ||
		!validMilliseconds(options.Interval, time.Second, 300*time.Second) ||
		!validMilliseconds(options.ScrapeTimeout, 100*time.Millisecond, options.Interval) ||
		!validMilliseconds(options.ExporterTimeout, 100*time.Millisecond, 10*time.Second) || options.ScrapeTimeout < options.ExporterTimeout {
		return nil, ErrInvalid
	}
	if options.Mode == DiscoveryAuto {
		switch {
		case options.ExportMode == ExportRemoteWrite:
			options.Mode = DiscoveryRemote
		case options.KubernetesBinding:
			options.Mode = DiscoveryKubernetes
		default:
			options.Mode = DiscoveryDockerDNS
		}
	}
	if options.ExportMode == ExportScrape && options.Mode == DiscoveryRemote || options.ExportMode == ExportRemoteWrite && options.Mode != DiscoveryRemote {
		// 发现资源必须有对应的数据出口，配置矛盾时不得调和一个永远无数据的目标。
		return nil, ErrInvalid
	}
	switch options.Mode {
	case DiscoveryDockerDNS:
		if options.Port == 0 || !validPlatformDNS(options.DockerDNS) || options.Bearer && !validTokenFile(options.TokenFile) {
			return nil, ErrInvalid
		}
	case DiscoveryKubernetes:
		if !validDNSLabel(options.Namespace) || options.Namespace != strings.ToLower(options.Namespace) ||
			options.Bearer && (!validPlatformDNS(options.TokenSecret) || options.TokenSecret != strings.ToLower(options.TokenSecret) || strings.HasSuffix(options.TokenSecret, ".")) {
			return nil, ErrInvalid
		}
	case DiscoveryExisting, DiscoveryRemote:
	default:
		return nil, ErrInvalid
	}
	scope := options.Scope.state
	options.Scope = nil
	return &DiscoveryPlan{state: &discoveryState{
		scope:   scope,
		options: options,
	}}, nil
}

// Mode 业务作用：交付已落实自动选择规则的实际发现分支，供控制器限制资源动作。
// 参数说明: 无。
// 返回：具体发现模式，零值计划拒绝。
func (p *DiscoveryPlan) Mode() (DiscoveryMode, error) {
	if p == nil || p.state == nil {
		return "", ErrInvalid
	}
	return p.state.options.Mode, nil
}

// PrometheusConfig 业务作用：为同一授权部署生成发现各 DNS A 记录的 Prometheus 配置，保留目标身份复验。
// 参数说明: 无。
// 返回：可用作 YAML 输入的独立 JSON。已有平台发现或仅推送模式交付空任务，PodMonitor 使用独立入口。
func (p *DiscoveryPlan) PrometheusConfig() ([]byte, error) {
	if p == nil || p.state == nil {
		return nil, ErrInvalid
	}
	s := p.state
	options := s.options
	jobs := make([]any, 0, 1)
	switch options.Mode {
	case DiscoveryKubernetes:
		return nil, ErrInvalid
	case DiscoveryDockerDNS:
		job := options.JobName
		if job == "" {
			job = s.scope.ownerID("job")
		}
		labels, keep := s.scope.relabelings("target_label", "source_labels")
		target := map[string]any{
			"job_name":        job,
			"honor_labels":    true,
			"scheme":          options.Scheme,
			"metrics_path":    options.Path,
			"scrape_interval": milliseconds(options.Interval),
			"scrape_timeout":  milliseconds(options.ScrapeTimeout),
			"dns_sd_configs": []map[string]any{{
				"names": []string{options.DockerDNS},
				"type":  "A",
				"port":  options.Port,
			}},
			"relabel_configs":        labels,
			"metric_relabel_configs": keep,
		}
		if options.Bearer {
			target["authorization"] = map[string]any{
				"type":             "Bearer",
				"credentials_file": options.TokenFile,
			}
		}
		jobs = append(jobs, target)
	}
	return json.Marshal(map[string]any{"scrape_configs": jobs})
}

// PodMonitor 业务作用：仅生成授权命名空间下匹配业务 Pod 的采集资源，按实例读取专属 metrics 端口。
// 参数说明: 无。
// 返回：带唯一资源归属的 Operator 资源。其它发现方式拒绝生成 PodMonitor。
func (p *DiscoveryPlan) PodMonitor() ([]byte, error) {
	if p == nil || p.state == nil || p.state.options.Mode != DiscoveryKubernetes {
		return nil, ErrInvalid
	}
	s := p.state
	options := s.options
	labels, keep := s.scope.relabelings("targetLabel", "sourceLabels")
	endpoint := map[string]any{
		"port":              "metrics",
		"path":              options.Path,
		"scheme":            options.Scheme,
		"honorLabels":       true,
		"interval":          milliseconds(options.Interval),
		"scrapeTimeout":     milliseconds(options.ScrapeTimeout),
		"relabelings":       labels,
		"metricRelabelings": keep,
	}
	if options.Bearer {
		endpoint["authorization"] = map[string]any{
			"type": "Bearer",
			"credentials": map[string]any{
				"name": options.TokenSecret,
				"key":  "token",
			},
		}
	}
	resource := map[string]any{
		"apiVersion": "monitoring.coreos.com/v1",
		"kind":       "PodMonitor",
		"metadata": map[string]any{
			"name":      s.scope.ownerID("podmonitor"),
			"namespace": options.Namespace,
			"labels":    map[string]string{platformOwnerLabel: s.scope.ownerID("owner")},
		},
		"spec": map[string]any{
			"namespaceSelector": map[string]any{"matchNames": []string{options.Namespace}},
			"selector": map[string]any{
				"matchLabels": map[string]string{"app.kubernetes.io/name": s.scope.service},
			},
			"podMetricsEndpoints": []map[string]any{endpoint},
		},
	}
	return json.Marshal(resource)
}

// relabelings 业务作用：为被授权的部署范围生成目标标签和样本准入规则。
// 参数说明：
// - targetKey：Prometheus 或 Operator 使用的目标字段名。
// - sourceKey：Prometheus 或 Operator 使用的输入标签字段名。
// 返回：固定范围的标签写入和匹配规则。离开本部署或缺少实例身份的样本由平台丢弃。
func (s *scopeState) relabelings(targetKey, sourceKey string) ([]map[string]any, []map[string]any) {
	fields := []string{"cluster", "deployment_environment", "service_name"}
	values := []string{s.cluster, s.environment, s.service}
	labels := make([]map[string]any, 0, len(fields))
	keep := make([]map[string]any, 0, len(fields)+1)
	for index, field := range fields {
		value := values[index]
		labels = append(labels, map[string]any{
			targetKey:     field,
			"replacement": value,
		})
		keep = append(keep, map[string]any{
			"action":  "keep",
			"regex":   regexp.QuoteMeta(value),
			sourceKey: []string{field},
		})
	}
	keep = append(keep, map[string]any{
		"action":  "keep",
		"regex":   ".+",
		sourceKey: []string{"service_instance_id"},
	})
	return labels, keep
}

// validDiscoveryPath 业务作用：限制平台只抓取应用的固定字面路径。
// 参数说明：
// - value：已经合并 Web 前缀或专用监听的路径。
// 返回：有界且无模板、查询、片段、父目录或控制字符时成功。
func validDiscoveryPath(value string) bool {
	return strings.HasPrefix(value, "/") && len(value) <= 128 && !strings.Contains(value, "..") &&
		!strings.ContainsAny(value, "?#{}*") && !strings.ContainsFunc(value, unicode.IsControl)
}

// validTokenFile 业务作用：限制抓取 Bearer 引用为平台运行环境中的明确绝对文件路径。
// 参数说明：
// - value：Prometheus 可读的凭据文件位置。
// 返回：合法字面绝对路径时成功，不调用本地文件系统。
func validTokenFile(value string) bool {
	if !path.IsAbs(value) || len(value) > 4096 || strings.ContainsFunc(value, unicode.IsControl) {
		return false
	}
	for part := range strings.SplitSeq(value, "/") {
		if part == ".." {
			return false
		}
	}
	return true
}

// validPlatformDNS 业务作用：确认发现绑定可表示逐实例 DNS 名称，不向生成配置注入 URL 或端口。
// 参数说明：
// - value：平台配置给出的明确 DNS 名称。
// 返回：每段及整体均在 DNS 名称范围时成功。
func validPlatformDNS(value string) bool {
	value = strings.TrimSuffix(value, ".")
	if len(value) == 0 || len(value) > 253 {
		return false
	}
	for label := range strings.SplitSeq(value, ".") {
		if !validDNSLabel(label) {
			return false
		}
	}
	return true
}

// validDNSLabel 业务作用：审核 DNS 或 Kubernetes 的单个名称段。
// 参数说明：
// - value：待审核的原标签。
// 返回：满足有限 ASCII DNS 标签字符和边界时成功。
func validDNSLabel(value string) bool {
	if !validIdentifier(value, 63) || value[0] == '-' || value[len(value)-1] == '-' {
		return false
	}
	return !strings.ContainsAny(value, "._")
}

// validMilliseconds 业务作用：确保平台期限能无损写入毫秒配置或资源字段。
// 参数说明：
// - value：候选期限。
// - minimum：最小允许值。
// - maximum：最大允许值。
// 返回：精确毫秒且在闭区间内时成功。
func validMilliseconds(value, minimum, maximum time.Duration) bool {
	return value >= minimum && value <= maximum && value%time.Millisecond == 0
}

// milliseconds 业务作用：用稳定毫秒单位生成 Prometheus 和 Operator 的期限字段。
// 参数说明：
// - value：已审核的正整数毫秒期限。
// 返回：带 ms 单位的无损字面值。
func milliseconds(value time.Duration) string {
	return strconv.FormatInt(value.Milliseconds(), 10) + "ms"
}

// String 业务作用：隐藏发现计划中的部署、路径和凭据引用。
// 参数说明: 无。
// 返回：稳定且无私有字段的计划名称。
func (p DiscoveryPlan) String() string {
	return "nametrics_platform.DiscoveryPlan"
}

// GoString 业务作用：详细诊断沿用原计划隐私边界。
// 参数说明: 无。
// 返回：固定的计划类型文本。
func (p DiscoveryPlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：给平台结构化日志提供不展开私有配置的计划类型。
// 参数说明: 无。
// 返回：唯一稳定的类型文本值。
func (p DiscoveryPlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
