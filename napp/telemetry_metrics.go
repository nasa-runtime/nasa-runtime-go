package napp

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	metrics "nasa/nametrics-core"
	"nasa/natelemetry"
)

var ErrTelemetryMetricTask = errors.New("napp: telemetry metrics task exited abnormally")

// TelemetryMetricsSnapshot 分别记录同一指标出口的发送、确认、获取失败与真实退出。
type TelemetryMetricsSnapshot struct {
	Enabled          bool
	Closed           bool
	AttemptedBatches uint64
	ExportedBatches  uint64
	ExportedSamples  uint64
	FailedBatches    uint64
	ReadFailures     uint64
}

type telemetryMetricWorker struct {
	ctx       context.Context
	cancel    context.CancelFunc
	sink      natelemetry.MetricSink
	reader    *MetricsBinding
	shared    *metricsExporterOwner
	gate      *Gate
	interval  time.Duration
	started   uint64
	evidence  ReadinessContributor
	stopping  chan struct{}
	done      chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once
	mu        sync.Mutex
	stats     TelemetryMetricsSnapshot
	terminal  error
	last      *metrics.Snapshot
}

// prepareMetricWorker 业务作用：在任何周期启动前固定真实应用来源、同代目录和 Collector。
// 参数说明：
// - ctx：原启动准备期限。
// - scope：当前应用阶段的原指标资源查找和就绪登记权限。
// - ownerName：显式选择的 MetricsResource 组件名，空值优先使用同代应用目录。
// - config：当前出口与原跨度同代的资源和传输声明。
// - started：原遥测启动时间，对累积指标保持固定。
// - service：当前模式是否登记非关键就绪观察。
// 返回：未启动的指标任务。任一来源、身份或出口无效时拒绝，运行时不寻找替代来源。
func (p *TelemetryPlan) prepareMetricWorker(ctx context.Context, scope *Scope, ownerName string, config natelemetry.OTLPHTTPConfig, started time.Time, service bool) (*telemetryMetricWorker, error) {
	var shared *metricsExporterOwner
	if ownerName == "" {
		var err error
		shared, err = p.selectApplicationMetricSource(scope)
		if err != nil {
			return nil, err
		}
		ownerName = "metrics"
	}
	var reader *MetricsBinding
	if shared == nil {
		handle, err := Lookup[metrics.Reader](scope, ownerName, MetricsResource)
		if err != nil {
			return nil, err
		}
		reader, err = BindMetricsReader(ctx, handle, metrics.DefaultGroupLimits())
		if err != nil {
			return nil, err
		}
	}
	sink, err := natelemetry.NewOTLPHTTPMetricSink(config)
	if err != nil {
		return nil, err
	}
	var evidence ReadinessContributor
	if service {
		evidence, err = registerTelemetryReadiness(scope, "telemetry:metrics-exporter")
		if err != nil {
			return nil, err
		}
	}
	work, cancel := context.WithCancel(context.Background())
	return &telemetryMetricWorker{
		ctx:      work,
		cancel:   cancel,
		sink:     sink,
		reader:   reader,
		shared:   shared,
		gate:     scope.gate,
		interval: time.Duration(p.metricInterval) * time.Millisecond,
		started:  uint64(max(0, started.UnixNano())),
		evidence: evidence,
		stopping: make(chan struct{}),
		done:     make(chan struct{}),
		stats:    TelemetryMetricsSnapshot{Enabled: true},
	}, nil
}

// selectApplicationMetricSource 业务作用：只选择原应用已准备且配置同代的唯一统一采集目录。
// 参数说明：
// - scope：遥测初始化器的原应用准备作用域。
// 返回：匹配目录预约或空值；歧义或停止时拒绝。采集器在应用开放前由原组件交付。
func (p *TelemetryPlan) selectApplicationMetricSource(scope *Scope) (*metricsExporterOwner, error) {
	scope.gate.mu.RLock()
	defer scope.gate.mu.RUnlock()
	if scope.gate.closed {
		// 已撤销启动资格时不再取得源引用，避免与原应用退役交错。
		return nil, ErrClosed
	}
	directory := scope.directory
	directory.mu.Lock()
	defer directory.mu.Unlock()
	var selected *metricsExporterOwner
	for _, candidate := range directory.metricExports {
		config := candidate.options.Config
		if config.version != p.snapshot.version || config.resolution != p.snapshot.resolution {
			continue
		}
		if selected != nil {
			// 多个同代目录不能按准备时序隐式择一，避免不同运行采用不同来源。
			return nil, ErrTelemetryPlan
		}
		selected = candidate
	}
	if selected != nil {
		selected.otlp = true
	}
	return selected, nil
}

// start 业务作用：只启动当前应用所属的唯一周期任务，避免重复提交同一快照。
// 参数说明: 无。
// 返回：后台开始后返回，清理在真正退出之前保有原指标来源。
func (m *telemetryMetricWorker) start() {
	m.startOnce.Do(func() {
		go m.run()
	})
}

// stop 业务作用：终止周期并请求一个尾批。部分启动时直接收回尚未运行的任务。
// 参数说明: 无。
// 返回：固定停机请求已登记，不等待源调用或 Collector。
func (m *telemetryMetricWorker) stop() {
	// 启动未完成时终止空任务，不能等待一个从未提交的后台栈或为失败的应用发送尾批。
	m.startOnce.Do(func() {
		m.finish(true)
	})
	m.stopOnce.Do(func() {
		close(m.stopping)
	})
}

// abort 业务作用：停机期限耗尽时取消实际采集及 HTTP，仍等待它们自行退出。
// 参数说明: 无。
// 返回：取消通知已经传递，未提交新的周期或尾批。
func (m *telemetryMetricWorker) abort() {
	m.cancel()
	m.stop()
}

// wait 业务作用：读取周期任务的真实终态，不把超时代替外部操作退出。
// 参数说明：
// - ctx：应用当前统一等待预算。
// 返回：真实终态或观察超时。超时后原任务可继续被观察。
func (m *telemetryMetricWorker) wait(ctx context.Context) error {
	select {
	case <-m.done:
		return m.terminal
	case <-ctx.Done():
		select {
		case <-m.done:
			return m.terminal
		default:
			return ctx.Err()
		}
	}
}

// snapshot 业务作用：只读取当前指标出口的原观测计数，允许外部保留历史视图。
// 参数说明: 无。
// 返回：独立状态，缺省未启用的指标出口返回零值。
func (m *telemetryMetricWorker) snapshot() TelemetryMetricsSnapshot {
	if m == nil {
		return TelemetryMetricsSnapshot{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stats
}

// run 业务作用：经原应用成功开放后以固定周期序列化采集和发送，退出时只尝试一个最终快照。
// 参数说明: 无。
// 返回：原回调和派生工作真实退出后发布终态。超期取消结束后不再尝试尾批。
func (m *telemetryMetricWorker) run() {
	normal := false
	defer func() {
		_ = recover()
		m.finish(normal)
	}()
	activation := m.gate.Activation()
	select {
	case <-activation:
	case <-m.ctx.Done():
		normal = true
		return
	case <-m.stopping:
		// 已开放的短任务可能先发出正常收尾请求。仅当原开放确实发生，才保留其合法尾批。
		select {
		case <-activation:
		default:
			normal = true
			return
		}
	}
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for m.ctx.Err() == nil {
		stopping := false
		select {
		case <-m.ctx.Done():
			normal = true
			return
		case <-m.stopping:
			stopping = true
		case <-ticker.C:
			select {
			case <-m.stopping:
				stopping = true
			default:
			}
		}
		// 停机时原资源仍在应用回收链上。并发到达的周期合并到最后一次合法采集。
		m.exportOnce()
		if stopping {
			normal = true
			return
		}
	}
	normal = true
}

// exportOnce 业务作用：读取原来源的一份完整快照并同步送出，失败时可继续提供同代最后有效快照。
// 参数说明: 无。
// 返回：本轮只记录一次独立交付事实。无样本不发请求，读取错误独立于 Collector 的回执。
func (m *telemetryMetricWorker) exportOnce() {
	if m.ctx.Err() != nil {
		return
	}
	collection, cancel := context.WithTimeout(m.ctx, 5*time.Second)
	defer cancel()
	var snapshot *metrics.Snapshot
	var readErr error
	switch {
	case m.shared == nil:
		snapshot, readErr = m.reader.Snapshot(collection, metrics.DefaultSnapshotLimits())
	case m.gate.Ready():
		// 开放屏障建立固定目录的发布顺序，三种出口在同一槽内读取实际来源。
		snapshot, readErr = m.shared.rawReader.Snapshot(collection, metrics.DefaultSnapshotLimits())
	default:
		// 停止后业务来源已可能退役，尾批保留本代最近确认的整份事实。
		snapshot = m.last
	}
	if readErr == nil {
		m.last = snapshot
	} else {
		// 原源不完整时只使用该绑定先前确认的整份快照，不能以部分样本或其它同名来源替换。
		m.mu.Lock()
		m.stats.ReadFailures = telemetryMetricCount(m.stats.ReadFailures, 1)
		m.mu.Unlock()
		snapshot = m.last
	}
	if snapshot == nil || m.ctx.Err() != nil {
		observeTelemetryDelivery(m.evidence, readErr)
		return
	}
	count, err := snapshot.SampleCount()
	if err != nil || count == 0 {
		observeTelemetryDelivery(m.evidence, errors.Join(readErr, err))
		return
	}
	m.mu.Lock()
	m.stats.AttemptedBatches = telemetryMetricCount(m.stats.AttemptedBatches, 1)
	m.mu.Unlock()
	err = m.sink(m.ctx, snapshot, natelemetry.OTLPMetricTimes{
		StartUnixNano: m.started,
		TimeUnixNano:  max(m.started, uint64(max(0, time.Now().UnixNano()))),
	})
	m.mu.Lock()
	if err == nil {
		m.stats.ExportedBatches = telemetryMetricCount(m.stats.ExportedBatches, 1)
		m.stats.ExportedSamples = telemetryMetricCount(m.stats.ExportedSamples, uint64(count))
	} else {
		m.stats.FailedBatches = telemetryMetricCount(m.stats.FailedBatches, 1)
	}
	m.mu.Unlock()
	observeTelemetryDelivery(m.evidence, errors.Join(readErr, err))
}

// finish 业务作用：在原任务已经无外部调用后，完成关闭及全部观察信号。
// 参数说明：
// - normal：是否沿原停止、取消或无启动回收退出。
// 返回：原读者、最后快照和传输的本任务引用已经释放，等待者可以取得确定结果。
func (m *telemetryMetricWorker) finish(normal bool) {
	m.cancel()
	m.mu.Lock()
	if !normal {
		m.terminal = ErrTelemetryMetricTask
	}
	m.stats.Closed = true
	m.reader, m.shared, m.sink, m.last = nil, nil, nil, nil
	m.mu.Unlock()
	close(m.done)
}

// telemetryMetricCount 业务作用：使原任务观测计数在任意寿命内保持单调。
// 参数说明：
// - previous：原已确认的观测累计值。
// - count：本次新观察到的数量。
// 返回：在 64 位上界饱和的合计。
func telemetryMetricCount(previous, count uint64) uint64 {
	if count > math.MaxUint64-previous {
		return math.MaxUint64
	}
	return previous + count
}
