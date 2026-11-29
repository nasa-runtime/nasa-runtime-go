package hystrix

import (
	"context"
	"math"
	"time"

	metrics "nasa/nametrics-core"
)

var commandLatencyBounds = [...]float64{0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

const (
	commandMetricIdentityBytes = 256
	commandMetricPathBytes     = 1024
)

type fallbackOutcome int

const (
	fallbackHandled fallbackOutcome = iota
	fallbackBuiltin
	fallbackFailed
	fallbackOutcomeCount
)

type commandMetrics struct {
	requests [outcomeCount]uint64
	fallback uint64
	global   [fallbackOutcomeCount]uint64
	tps      uint64
	buckets  [len(commandLatencyBounds) + 1]uint64
	count    uint64
	micros   uint64
}

// MetricsSource 接入固定接口指标族，可观察整个进程或一个受管命令代次。
type MetricsSource struct {
	catalog metrics.Catalog
	limit   int
	owner   *managedRuntimeState
}

// saturatingAdd 业务作用：让生命周期累计量在达到表示上限后保持单调。
// 参数说明：
// - current：已经累计的实际观测。
// - increment：新确定的非负增量。
// 返回：原增量的饱和和值，不回绕。
func saturatingAdd(current, increment uint64) uint64 {
	return current + min(increment, math.MaxUint64-current)
}

// record 业务作用：按同一个主结局累计请求、TPS 权重和固定桶内的真实执行延迟。
// 参数说明：
// - out：原请求唯一已经确定的结局。
// - latency：进入执行区后观察到的原持续时间。
// - weight：命令固定的 TPS 权重。
// 返回：无。仅完成的执行进入延迟，桶和总数在同一窗口锁内更新。
func (m *commandMetrics) record(out outcome, latency time.Duration, weight uint64) {
	m.requests[out] = saturatingAdd(m.requests[out], 1)
	m.tps = saturatingAdd(m.tps, weight)
	if out == outRejected || out == outCanceled || m.count == math.MaxUint64 {
		return
	}
	micros := uint64(latency.Microseconds())
	seconds := float64(micros) / 1_000_000
	index := len(commandLatencyBounds)
	for current, upper := range commandLatencyBounds {
		if seconds <= upper {
			index = current
			break
		}
	}
	m.count++
	m.buckets[index]++
	m.micros = saturatingAdd(m.micros, micros)
}

// NewMetricsSource 业务作用：为进程实际接口命令提供可供中立采集器使用的累计指标来源。
// 参数说明：
// - maxCommands：宿主声明的最坏命令容量，零使用 256，由完整指标展开上限约束。
// 返回：已冻结的指标目录；运行时命令超过声明规模或标签冲突时整批拒绝。
func NewMetricsSource(maxCommands int) (*MetricsSource, error) {
	if maxCommands == 0 {
		maxCommands = 256
	}
	return newMetricsSource(maxCommands, nil)
}

// MetricsSource 业务作用：从当前命令代次建立独立的观测入口，防止后续应用代次继承旧读者。
// 参数说明: 无。
// 返回：按当前命令容量冻结的指标来源；代次实际退出后交付空观测。
func (r *ManagedRuntime) MetricsSource() (*MetricsSource, error) {
	if r == nil || r.state == nil {
		return nil, ErrManagedConfiguration
	}
	return newMetricsSource(r.state.limit, r.state)
}

// ForRuntime 业务作用：把已预留目录绑定到完成启动登记的原受管命令代次，不更换目录身份。
// 参数说明：
// - runtime：提供实际命令登记权的原受管代次。
// 返回：持有原固定目录的只读视图。原来源已绑定另一代、命令上限超额或输入非法时拒绝。
func (s *MetricsSource) ForRuntime(runtime *ManagedRuntime) (*MetricsSource, error) {
	if s == nil || s.limit == 0 || runtime == nil || runtime.state == nil ||
		s.owner != nil && s.owner != runtime.state {
		return nil, ErrManagedConfiguration
	}
	if runtime.state.limit > s.limit {
		return nil, metrics.ErrCapacity
	}
	frozen := *s
	frozen.owner = runtime.state
	return &frozen, nil
}

// newMetricsSource 业务作用：以纳入实际命令容量的最坏展开规模发布固定接口指标目录。
// 参数说明：
// - limit：命令的最大固定数量。
// - owner：原受管代次；nil 表示当前进程级目录。
// 返回：12 个已冻结指标族；容量不足或声明非法时不产生来源。
func newMetricsSource(limit int, owner *managedRuntimeState) (*MetricsSource, error) {
	if limit < 1 || limit > metrics.MaxMetricSeries/(18+len(commandLatencyBounds)+3) {
		return nil, metrics.ErrCapacity
	}
	descriptors := commandMetricDescriptors()
	families := make([]metrics.FamilyConfig, 0, len(descriptors))
	for _, descriptor := range descriptors {
		sets := limit
		bytes := commandMetricIdentityBytes
		switch descriptor.Name {
		case "nafana_requests_total":
			sets *= int(outcomeCount)
			bytes += len("canceled")
		case "nafana_global_fallback_total":
			sets *= int(fallbackOutcomeCount)
			bytes += len("handled")
		case "nafana_command_info":
			// 注册可能先于路由绑定，为每个命令预留默认展示值和固定路由各一组。
			sets *= 2
			bytes += commandMetricPathBytes
		}
		families = append(families, metrics.FamilyConfig{
			Descriptor:         descriptor,
			MaxLabelSets:       uint64(sets),
			ReservedLabelBytes: sets * bytes,
		})
	}
	catalog, err := metrics.NewCatalog(families, metrics.DefaultLimits())
	if err != nil {
		return nil, err
	}
	return &MetricsSource{
		catalog: *catalog,
		limit:   limit,
		owner:   owner,
	}, nil
}

// commandMetricDescriptors 业务作用：固定平台看板和中立出口共用的接口指标名称、标签和原直方图边界。
// 参数说明: 无。
// 返回：12 族描述，实际容量由当前命令目录单独确定。
func commandMetricDescriptors() []metrics.Descriptor {
	common := []string{"command", "group"}
	result := []metrics.Descriptor{
		{
			Name:       "nafana_requests_total",
			Help:       "接口请求结局单调计数(success/failure/timeout/rejected/canceled)。",
			Kind:       metrics.Counter,
			LabelNames: []string{"command", "group", "outcome"},
		},
		{
			Name:       "nafana_global_fallback_total",
			Help:       "全局降级处理器结局单调计数。",
			Kind:       metrics.Counter,
			LabelNames: []string{"command", "group", "outcome"},
		},
		{
			Name:       "nafana_fallback_total",
			Help:       "拒绝/超时分支产出降级响应的单调计数。",
			Kind:       metrics.Counter,
			LabelNames: common,
		},
		{
			Name:       "nafana_tps_total",
			Help:       "TPS 单调计数:每请求按 tps_weight 累加。",
			Kind:       metrics.Counter,
			LabelNames: common,
		},
		{
			Name:       "nafana_inflight",
			Help:       "当前执行区并发。",
			Kind:       metrics.Gauge,
			LabelNames: common,
		},
		{
			Name:       "nafana_inflight_rolling_max",
			Help:       "10s 滚动窗口内并发峰值(随窗口回落)。",
			Kind:       metrics.Gauge,
			LabelNames: common,
		},
		{
			Name:       "nafana_inflight_lifetime_max",
			Help:       "进程生命周期并发峰值(只增不减)。",
			Kind:       metrics.Gauge,
			LabelNames: common,
		},
		{
			Name:       "nafana_max_concurrent",
			Help:       "bulkhead 容量;0 = 不限并发。",
			Kind:       metrics.Gauge,
			LabelNames: common,
		},
		{
			Name:       "nafana_timeout_ms",
			Help:       "单请求超时毫秒;0 = 不超时。",
			Kind:       metrics.Gauge,
			LabelNames: common,
		},
		{
			Name:       "nafana_tps_weight",
			Help:       "TPS 权重;0 = 未标 TPS 或权重 0。",
			Kind:       metrics.Gauge,
			LabelNames: common,
		},
		{
			Name:       "nafana_command_info",
			Help:       "命令展示元信息(path = 真实路由)。",
			Kind:       metrics.Gauge,
			LabelNames: []string{"command", "group", "path"},
		},
		{
			Name:            "nafana_latency_seconds",
			Help:            "执行延迟直方图(秒);rejected/canceled 不进延迟统计。",
			Unit:            "seconds",
			Kind:            metrics.Histogram,
			LabelNames:      common,
			HistogramBounds: commandLatencyBounds[:],
		},
	}
	return result
}

// Catalog 业务作用：交付同一固定接口目录供中立采集器和应用启动容量审计。
// 参数说明: 无。
// 返回：原目录的独立句柄；未初始化读者拒绝。
func (s *MetricsSource) Catalog() (*metrics.Catalog, error) {
	if s == nil || s.limit == 0 {
		return nil, metrics.ErrInvalid
	}
	catalog := s.catalog
	return &catalog, nil
}

// Snapshot 业务作用：聚合同一命令目录的累计与并发事实，保留每个命令的原业务标签。
// 参数说明：
// - ctx：读取和固定输出的预算。
// - limits：完整样本标签的固定预算。
// 返回：可用于真实抓取或推送的同目录样本；已知超额或歧义不交付截断结果。
func (s *MetricsSource) Snapshot(ctx context.Context, limits metrics.SnapshotLimits) (*metrics.Snapshot, error) {
	if s == nil || s.limit == 0 || ctx == nil {
		return nil, metrics.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	registryMu.Lock()
	var commands []*Command
	if s.owner == nil || managedCommandOwner == s.owner {
		if len(registry) > s.limit {
			registryMu.Unlock()
			return nil, metrics.ErrCapacity
		}
		commands = append(commands, registry...)
	}
	registryMu.Unlock()
	samples := make([]metrics.Sample, 0, 18*len(commands))
	for _, command := range commands {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		samples = command.appendMetrics(samples)
	}
	return s.catalog.FreezeSnapshot(ctx, samples, limits)
}

// appendMetrics 业务作用：将同一隔离域的生命周期记录和短时并发读数映射为稳定 Prometheus 合同。
// 参数说明：
// - samples：本次私有快照累积的样本。
// 返回：追加本命令全部结局、并发、延迟和路由元数据后的样本。
func (c *Command) appendMetrics(samples []metrics.Sample) []metrics.Sample {
	observed, rollingPeak := c.stats.metricSnapshot()
	active := uint64(max(c.concurrent.Load(), 0))
	common := []metrics.Label{
		{
			Name:  "command",
			Value: c.name,
		},
		{
			Name:  "group",
			Value: c.group,
		},
	}
	for index, name := range [...]string{"success", "failure", "timeout", "rejected", "canceled"} {
		labels := append(common, metrics.Label{
			Name:  "outcome",
			Value: name,
		})
		samples = append(samples, metrics.Sample{
			Name:    "nafana_requests_total",
			Kind:    metrics.Counter,
			Labels:  labels,
			Counter: observed.requests[index],
		})
	}
	for index, name := range [...]string{"handled", "builtin", "failed"} {
		labels := append(common, metrics.Label{
			Name:  "outcome",
			Value: name,
		})
		samples = append(samples, metrics.Sample{
			Name:    "nafana_global_fallback_total",
			Kind:    metrics.Counter,
			Labels:  labels,
			Counter: observed.global[index],
		})
	}
	samples = append(samples, metrics.Sample{
		Name:    "nafana_fallback_total",
		Kind:    metrics.Counter,
		Labels:  common,
		Counter: observed.fallback,
	}, metrics.Sample{
		Name:    "nafana_tps_total",
		Kind:    metrics.Counter,
		Labels:  common,
		Counter: observed.tps,
	})
	for _, gauge := range []struct {
		name  string
		value uint64
	}{
		{
			name:  "nafana_inflight",
			value: active,
		},
		{
			name:  "nafana_inflight_rolling_max",
			value: max(active, rollingPeak),
		},
		{
			name:  "nafana_inflight_lifetime_max",
			value: max(active, uint64(c.rollingMaxConcurrent.Load())),
		},
		{
			name:  "nafana_max_concurrent",
			value: uint64(max(c.maxConcurrent, 0)),
		},
		{
			name:  "nafana_timeout_ms",
			value: uint64(max(c.timeout.Milliseconds(), 0)),
		},
		{
			name:  "nafana_tps_weight",
			value: c.tpsWeight,
		},
	} {
		samples = append(samples, metrics.Sample{
			Name:   gauge.name,
			Kind:   metrics.Gauge,
			Labels: common,
			Gauge:  float64(gauge.value),
		})
	}
	c.pathMu.RLock()
	path := c.path
	c.pathMu.RUnlock()
	if path == "" {
		path = c.name
	}
	return append(samples, metrics.Sample{
		Name: "nafana_command_info",
		Kind: metrics.Gauge,
		Labels: append(common, metrics.Label{
			Name:  "path",
			Value: path,
		}),
		Gauge: 1,
	}, metrics.Sample{
		Name:   "nafana_latency_seconds",
		Kind:   metrics.Histogram,
		Labels: common,
		Histogram: &metrics.HistogramValue{
			Bounds:  commandLatencyBounds[:],
			Buckets: observed.buckets[:],
			Sum:     float64(observed.micros) / 1_000_000,
			Count:   observed.count,
		},
	})
}
