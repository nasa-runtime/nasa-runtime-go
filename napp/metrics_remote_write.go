package napp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"nasa/nabase/httpclient"
	metrics "nasa/nametrics-core"
	metricHTTP "nasa/nametrics-http"
)

var (
	ErrMetricsRemoteWriteConfigInvalid = errors.New("napp: invalid metrics remote write configuration")
	ErrMetricsRemoteWriteDisabled      = errors.New("napp: metrics remote write is disabled")
)

// MetricsRemoteWritePlan 固定一代配置的主动推送启用条件、材料引用及网络预算。
type MetricsRemoteWritePlan struct {
	state *metricsRemoteWriteState
}

type metricsRemoteWriteState struct {
	config        ConfigSnapshot
	enabled       bool
	endpoint      string
	authenticated bool
	reference     string
	timeout       time.Duration
	limits        metrics.RemoteWriteLimits
	schedule      metricHTTP.RemoteWriteSchedule
}

// MetricsRemoteWrite 业务作用：交付本配置代已审计的主动推送计划，沿用与抓取相同的模式和采样时限。
// 参数说明：
// - ctx：静态解析和交付前的原预算。
// 返回：原代固定计划或配置错误，缺省为停用，不读取材料或触发网络操作。
func (s *ConfigSnapshot) MetricsRemoteWrite(ctx context.Context) (*MetricsRemoteWritePlan, error) {
	_, remote, err := prepareMetricsExportPlans(ctx, s)
	if err != nil {
		return nil, err
	}
	return &MetricsRemoteWritePlan{state: remote}, nil
}

// Enabled 业务作用：交付主动推送启用事实，供宿主选择是否装配出口。
// 参数说明: 无。
// 返回：原固定启用条件，空计划返回配置错误，不读取新代配置。
func (p *MetricsRemoteWritePlan) Enabled() (bool, error) {
	if p == nil || p.state == nil {
		return false, ErrMetricsRemoteWriteConfigInvalid
	}
	return p.state.enabled, nil
}

// Schedule 业务作用：交付独立的采样、队列及停机预算，供原应用装配出口循环。
// 参数说明: 无。
// 返回：独立预算值，停用或空计划拒绝，不读取材料。
func (p *MetricsRemoteWritePlan) Schedule() (metricHTTP.RemoteWriteSchedule, error) {
	if p == nil || p.state == nil {
		return metricHTTP.RemoteWriteSchedule{}, ErrMetricsRemoteWriteConfigInvalid
	}
	if !p.state.enabled {
		return metricHTTP.RemoteWriteSchedule{}, ErrMetricsRemoteWriteDisabled
	}
	return p.state.schedule, nil
}

// Writer 业务作用：在推送循环启动前确认同代凭据，固定接收端和借用的客户端。
// 参数说明：
// - ctx：准备、同代材料审计及交付前的原预算。
// - client：宿主持有的有界传输，保持原关闭责任。
// 返回：启用且完整准备的发送器。材料缺失、销毁或格式非法时拒绝，后续读取仍只消费原代材料。
func (p *MetricsRemoteWritePlan) Writer(ctx context.Context, client *httpclient.Client) (*metricHTTP.RemoteWriter, error) {
	if ctx == nil || p == nil || p.state == nil || client == nil {
		return nil, ErrMetricsRemoteWriteConfigInvalid
	}
	s := p.state
	if !s.enabled {
		return nil, ErrMetricsRemoteWriteDisabled
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	options := metricHTTP.RemoteWriteOptions{
		Client:   client,
		Endpoint: s.endpoint,
		Timeout:  s.timeout,
		Limits:   s.limits,
	}
	if s.authenticated {
		options.Token = s.copyToken
	}
	writer, err := metricHTTP.NewRemoteWriter(options)
	if err != nil {
		return nil, err
	}
	if s.authenticated {
		// 先确认本代声明真的有可用凭据，避免启动后无限制地产生注定无法发送的活动批次。
		if _, err := s.config.MetricsAccessToken(ctx, s.reference); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return writer, nil
}

// copyToken 业务作用：对每次实际发送交付原代凭据副本，确保配置换代和已销毁材料无法获得新的发送资格。
// 参数说明：
// - ctx：充当同一网络尝试的既有材料读取预算。
// 返回：调用方负责清理的独立字节。无材料或原绑定失效时拒绝使用其它代替凭据。
func (s *metricsRemoteWriteState) copyToken(ctx context.Context) ([]byte, error) {
	id := strings.TrimPrefix(s.reference, "secret://")
	material, found, err := s.config.CopySecret(ctx, id)
	if err != nil || !found {
		clear(material)
		return nil, errors.Join(ErrMetricsAccessTokenMissing, err)
	}
	return material, nil
}

// parse 业务作用：从有界配置节点固定推送的本地等待和重试成本。
// 参数说明：
// - value：主动推送的原配置对象。
// 返回：原生类型及独立硬范围全通过时填入私有计划，未知字段和显式空值拒绝。
func (s *metricsRemoteWriteState) parse(value any) error {
	mapping, ok := value.(map[string]any)
	if !ok || len(mapping) > 9 {
		return ErrMetricsRemoteWriteConfigInvalid
	}
	for field, value := range mapping {
		switch field {
		case "endpoint":
			s.endpoint, ok = value.(string)
		case "auth":
			var err error
			s.authenticated, s.reference, err = parseMetricsExportAuth(value, s.enabled)
			ok = err == nil
		default:
			ok = s.setBudget(field, value)
		}
		if !ok {
			return ErrMetricsRemoteWriteConfigInvalid
		}
	}
	return nil
}

// setBudget 业务作用：为各推送阶段应用其独立上限，限制无效配置带来的网络等待和驻留数据。
// 参数说明：
// - field：固定配置键。
// - value：已复制的原生配置标量。
// 返回：识别且在预算内时记录具体数值，未知键或转换后越界拒绝。
func (s *metricsRemoteWriteState) setBudget(field string, value any) bool {
	var minimum, maximum uint64
	var duration *time.Duration
	var count *int
	switch field {
	case "interval_ms":
		minimum, maximum, duration = 1000, 300_000, &s.schedule.Interval
	case "request_timeout_ms":
		minimum, maximum, duration = 100, 30_000, &s.timeout
	case "queue_capacity":
		minimum, maximum, count = 1, 64, &s.schedule.QueueCapacity
	case "max_batch_samples":
		minimum, maximum, count = 100, 50_000, &s.limits.MaxSeries
	case "retry_max_attempts":
		minimum, maximum, count = 1, 3, &s.schedule.RetryMaxAttempts
	case "retry_backoff_ms":
		minimum, maximum, duration = 100, 5000, &s.schedule.RetryBackoff
	case "shutdown_drain_timeout_ms":
		minimum, maximum, duration = 0, 30_000, &s.schedule.ShutdownDrainTimeout
	default:
		return false
	}
	number, valid := metricsScrapeInteger(value, minimum, maximum)
	if !valid {
		return false
	}
	if duration != nil {
		*duration = time.Duration(number) * time.Millisecond
	} else {
		*count = int(number)
	}
	return true
}

// validMetricsRemoteWriteEndpoint 业务作用：限制主动推送的原接收信任边界，避免将指标或凭据交给非授权端点。
// 参数说明：
// - target：接收端显式绝对地址，不允许内联凭据、查询或片段。
// - local：冻结配置是否明确声明为本地环境，只有此时允许回环明文端点。
// 返回：原地址可用于固定 HTTP 请求时成功，不查 DNS 或执行任何网络动作。
func validMetricsRemoteWriteEndpoint(target string, local bool) bool {
	parsed, err := url.Parse(target)
	if err != nil || parsed.User != nil || parsed.ForceQuery || parsed.RawQuery != "" || strings.Contains(target, "#") || parsed.Hostname() == "" {
		return false
	}
	if parsed.Scheme != "https" {
		// 明文只开放 IPv4 回环与 localhost，避免依赖主机名解析扩大允许范围。
		address, _ := netip.ParseAddr(parsed.Hostname())
		ipv4Loopback := address.Is4() && address.IsLoopback()
		if !local || parsed.Scheme != "http" || !ipv4Loopback && !strings.EqualFold(parsed.Hostname(), "localhost") {
			return false
		}
	}
	_, err = httpclient.NewRequest(httpclient.RequestConfig{
		URL:      target,
		Method:   http.MethodPost,
		External: true,
	})
	return err == nil
}

// String 业务作用：隐藏推送端点、材料引用和配置内容。
// 参数说明: 无。
// 返回：稳定的计划类型名。
func (p MetricsRemoteWritePlan) String() string {
	return "napp.MetricsRemoteWritePlan"
}

// GoString 业务作用：默认详细格式也保持推送端点和材料引用私有。
// 参数说明: 无。
// 返回：稳定的计划类型名。
func (p MetricsRemoteWritePlan) GoString() string {
	return p.String()
}

// LogValue 业务作用：把原计划按稳定类型交给结构化日志。
// 参数说明: 无。
// 返回：不包含配置值及凭据的安全字符串。
func (p MetricsRemoteWritePlan) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
