package napp

import (
	"context"
	"math"
	"sync"

	metrics "nasa/nametrics-core"
)

const rateLimitMetricName = "napp_rate_limit_events_total"

var rateLimitMetricOwners sync.Mutex
var rateLimitMetricEvents = [...]string{"allowed", "denied", "backend_error", "invalid_config", "missing_subject"}

type rateLimitMetricsReader struct {
	catalog   *metrics.Catalog
	limits    []*distributedRateLimitState
	providers []*RedisRateLimitProvider
}

// RegisterRateLimitMetrics 登记当前应用实际使用的 HTTP 共享配额。
//
// 业务作用：让本代统一指标出口采集原放行、拒绝和故障计数，并阻止同一计数被两个应用归属。
// 参数说明:
//   - ctx：登记组件原准备阶段的上下文。
//   - scope：当前组件真实且尚未关闭的准备作用域。
//   - limit：原业务安装所使用的固定配额能力。
//
// 返回：同一配额在同一应用重复登记保持一份；跨应用、准备结束或容量不足时拒绝。
func RegisterRateLimitMetrics(ctx context.Context, scope *Scope, limit *DistributedRateLimit) error {
	if ctx == nil || !validResourceScope(scope) || limit == nil || limit.state == nil || scope.owner.prepareScope != scope {
		return ErrResourceInvalid
	}
	state := limit.state
	scope.mu.Lock()
	defer scope.mu.Unlock()
	if scope.frozen {
		return ErrResourceRegistrationClosed
	}
	scope.gate.mu.RLock()
	defer scope.gate.mu.RUnlock()
	if scope.gate.closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	directory := scope.directory
	directory.mu.Lock()
	defer directory.mu.Unlock()
	rateLimitMetricOwners.Lock()
	defer rateLimitMetricOwners.Unlock()
	identity := directory.applicationID
	provider, builtIn := state.provider.(*RedisRateLimitProvider)
	if state.metricsOwner != 0 && state.metricsOwner != identity || builtIn && provider.metricsOwner != 0 && provider.metricsOwner != identity {
		// 两个计数来源必须先同时确认原归属，失败时不能留下不可用的部分登记。
		return ErrResourceDependency
	}
	if state.metricsOwner == identity {
		return nil
	}
	if len(directory.rateLimits) >= MaxApplicationResources {
		return ErrResourceCapacity
	}
	state.metricsOwner = identity
	if builtIn {
		provider.metricsOwner = identity
	}
	directory.rateLimits = append(directory.rateLimits, state)
	return nil
}

// newRateLimitMetricsReader 建立对齐原配额协议的固定五类事件目录。
//
// 业务作用：同一应用的所有登记路由聚合到一族，多个路由共用的 Redis 提供方只计一次故障。
// 参数说明:
//   - limits：启动期已冻结、属于同一应用的真实配额列表。
//
// 返回：只读本地采集源或目录容量错误，不进行 Redis 探测或业务准入。
func newRateLimitMetricsReader(limits []*distributedRateLimitState) (*rateLimitMetricsReader, error) {
	values := make([][]string, 0, len(rateLimitMetricEvents))
	for _, event := range rateLimitMetricEvents {
		values = append(values, []string{event})
	}
	labelNames := []string{"event"}
	domain, err := metrics.NewLabelDomain(metrics.LabelDomainConfig{
		LabelNames: labelNames,
		Values:     values,
		Limits:     metrics.DefaultLabelDomainLimits(),
	})
	if err != nil {
		return nil, err
	}
	catalog, err := metrics.NewCatalog([]metrics.FamilyConfig{{
		Descriptor: metrics.Descriptor{
			Name:       rateLimitMetricName,
			Kind:       metrics.Counter,
			Help:       "跨副本共享配额的固定事件累计数。",
			LabelNames: labelNames,
		},
		Domain:       domain,
		MaxLabelSets: uint64(len(values)),
	}}, metrics.DefaultLimits())
	if err != nil {
		return nil, err
	}
	reader := &rateLimitMetricsReader{
		catalog: catalog,
		limits:  limits,
	}
	seen := make(map[*RedisRateLimitProvider]bool)
	for _, limit := range limits {
		if provider, builtIn := limit.provider.(*RedisRateLimitProvider); builtIn && !seen[provider] {
			seen[provider] = true
			reader.providers = append(reader.providers, provider)
		}
	}
	return reader, nil
}

// Catalog 交付共享配额事件的确定目录。
//
// 业务作用：允许应用在开放采集前审计固定的最大序列数。
// 参数说明: 无。
// 返回：保存原五类事件的独立目录句柄。
func (reader *rateLimitMetricsReader) Catalog() (*metrics.Catalog, error) {
	view := *reader.catalog
	return &view, nil
}

// Snapshot 采样当前原应用已经确认的请求与 Redis 故障计数。
//
// 业务作用：即使应用停止借用后端也能交付最终观测，不触发新业务。
// 参数说明:
//   - ctx：本次采集期限。
//   - limits：统一出口用于保留标签的有限预算。
//
// 返回：固定五个计数及空闲零值，预算不足或取消不交付部分样本。
func (reader *rateLimitMetricsReader) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	samples := make([]metrics.Sample, len(rateLimitMetricEvents))
	for index, event := range rateLimitMetricEvents {
		samples[index] = metrics.Sample{
			Name: rateLimitMetricName,
			Kind: metrics.Counter,
			Labels: []metrics.Label{{
				Name:  "event",
				Value: event,
			}},
		}
	}
	for _, limit := range reader.limits {
		addRateLimitMetric(&samples[0], limit.allowed.Load())
		addRateLimitMetric(&samples[1], limit.denied.Load())
		addRateLimitMetric(&samples[4], limit.noSource.Load())
	}
	for _, provider := range reader.providers {
		addRateLimitMetric(&samples[2], provider.backendErrors.Load())
		addRateLimitMetric(&samples[3], provider.invalidConfig.Load())
	}
	return reader.catalog.FreezeSnapshot(ctx, samples, limits)
}

// addRateLimitMetric 合并不同原来源的累计观测。
//
// 业务作用：防止长期计数溢出后显得像配额事件减少。
// 参数说明:
//   - sample：当前固定结果样本。
//   - count：一个来源已经确认的累计事件数。
//
// 返回：更新本地累计值，溢出时在最大值饱和。
func addRateLimitMetric(sample *metrics.Sample, count uint64) {
	if count > math.MaxUint64-sample.Counter {
		sample.Counter = math.MaxUint64
		sample.Saturated = true
		return
	}
	sample.Counter += count
}
