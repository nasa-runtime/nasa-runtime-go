package nametrics_core

import (
	"context"
	"errors"
	"math"
	"os"
	"slices"
	"sync"
	"time"
)

// ErrResourceCollectorStopped 表示原实例已取得启动责任或已不可逆停止。
var ErrResourceCollectorStopped = errors.New("nametrics-core: resource collector no longer accepts sampling")

// ResourceCollector 按固定周期读取当前进程和白名单资源，读者只访问有界缓存。
type ResourceCollector struct {
	state *resourceCollectorState
}

type resourceCollectorState struct {
	interval      time.Duration
	mountInterval time.Duration
	timeout       time.Duration
	catalog       *Catalog
	probes        []resourceProbe
	done          chan struct{}

	mu       sync.Mutex
	cancel   context.CancelFunc
	stopping bool
	cached   []resourceCache
}

type resourceProbe struct {
	id         string
	filesystem bool
	read       func(*resourceRound) ([]Sample, string)
}

type resourceRound struct {
	mounts       resourceMounts
	cgroup       *os.Root
	cgroupStatus string
}

type resourceCache struct {
	samples     []Sample
	status      string
	lastSuccess time.Time
	failures    uint64
	duration    HistogramValue
	staleAfter  time.Duration
}

type resourceObservation struct {
	index   int
	started time.Time
	took    time.Duration
	samples []Sample
	status  string
}

// NewResourceCollector 业务作用：启动前冻结资源白名单和固定目录，提前预留状态与度量时间序列。
// 参数说明：
// - config：显式启用条件及有限采样预算。
// 返回：未启动采样者，停用时返回空，非法设置拒绝，不执行任何文件、设备或系统调用。
func NewResourceCollector(config ResourceCollectorConfig) (*ResourceCollector, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if !config.Enabled {
		return nil, nil
	}
	probes := resourceProbes(config)
	catalog, err := resourceCatalog(config, probes)
	if err != nil {
		return nil, err
	}
	cached := make([]resourceCache, len(probes))
	for i, probe := range probes {
		stale := config.StaleAfter
		if probe.filesystem {
			stale = max(stale, 3*config.FilesystemInterval)
		}
		cached[i] = resourceCache{
			status:     "uninitialized",
			staleAfter: stale,
			duration: HistogramValue{
				Bounds:  resourceDurations,
				Buckets: make([]uint64, len(resourceDurations)+1),
			},
		}
	}
	return &ResourceCollector{state: &resourceCollectorState{
		interval:      config.Interval,
		mountInterval: config.FilesystemInterval,
		timeout:       config.Timeout,
		catalog:       catalog,
		probes:        probes,
		done:          make(chan struct{}),
		cached:        cached,
	}}, nil
}

// Catalog 业务作用：交付原固定指标目录，供宿主预留完整序列及合并缓存读取。
// 参数说明: 无。
// 返回：独立目录句柄，不执行系统采样，零值读者拒绝。
func (c *ResourceCollector) Catalog() (*Catalog, error) {
	if c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	catalog := *c.state.catalog
	return &catalog, nil
}

// Snapshot 业务作用：仅返回新鲜资源值及独立的来源健康指标，不在抓取路径触发系统调用。
// 参数说明：
// - ctx：复制缓存和冻结快照的期限。
// - limits：完整快照标签预算。
// 返回：属于原目录的完整快照，陈旧或读取失败的资源值省略，保留状态、失败数及最近成功时间。
func (c *ResourceCollector) Snapshot(ctx context.Context, limits SnapshotLimits) (*Snapshot, error) {
	if ctx == nil || c == nil || c.state == nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := c.state
	s.mu.Lock()
	now := time.Now()
	var samples []Sample
	for i, probe := range s.probes {
		entry := &s.cached[i]
		status := entry.status
		if status == "ready" && now.Sub(entry.lastSuccess) > entry.staleAfter {
			// 旧数据不能继续声明资源可用，保留原成功时间供消费者判断盲区。
			status = "stale"
		}
		available := float64(0)
		if status == "ready" {
			available = 1
			samples = append(samples, entry.samples...)
		}
		labels := resourceLabel("collector", probe.id)
		samples = append(samples, resourceGauge(resourceAvailable, available, labels...), resourceCounter(resourceErrors, entry.failures, labels...))
		for _, candidate := range resourceStates {
			active := float64(0)
			if candidate == status {
				active = 1
			}
			samples = append(samples, resourceGauge(resourceState, active, labels[0], Label{
				Name:  "state",
				Value: candidate,
			}))
		}
		if !entry.lastSuccess.IsZero() {
			seconds := float64(entry.lastSuccess.Unix()) + float64(entry.lastSuccess.Nanosecond())/1e9
			samples = append(samples, resourceGauge(resourceLastSuccess, seconds, labels...))
		}
		duration := entry.duration
		duration.Buckets = slices.Clone(duration.Buckets)
		samples = append(samples, Sample{
			Name:      resourceDuration,
			Kind:      Histogram,
			Labels:    labels,
			Histogram: &duration,
		})
	}
	s.mu.Unlock()
	return s.catalog.FreezeSnapshot(ctx, samples, limits)
}

// Start 业务作用：开始唯一周期采样任务，阻止同一来源因重启或超时分裂出多个并行读取者。
// 参数说明：
// - ctx：宿主持有的采样运行生命周期，取消将撤销后续发布。
// 返回：任务已建立，首轮异步立即采样；原实例只能启动一次，已停止或非法时拒绝。
func (c *ResourceCollector) Start(ctx context.Context) error {
	if ctx == nil || c == nil || c.state == nil {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	s := c.state
	s.mu.Lock()
	if s.cancel != nil || s.stopping {
		s.mu.Unlock()
		cancel()
		return ErrResourceCollectorStopped
	}
	s.cancel = cancel
	s.mu.Unlock()
	go s.run(ctx)
	return nil
}

// StopAdmission 业务作用：撤销采样和缓存发布资格，保留已经进入的系统读取由原任务归还。
// 参数说明: 无。
// 返回：幂等停止信号，不等待实际文件或调用退出。
func (c *ResourceCollector) StopAdmission() {
	if c == nil || c.state == nil {
		return
	}
	s := c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return
	}
	// 在与缓存发布共用的锁下失去发布权，晚完成的系统读取不能刷新数据。
	s.stopping = true
	if s.cancel == nil {
		close(s.done)
		return
	}
	s.cancel()
}

// Wait 业务作用：确认采样调度和已经进入的系统调用都实际退出。
// 参数说明：
// - ctx：只约束当前等待，不转移或关闭活动读取。
// 返回：原任务排干成功，或本次等待取消和期限错误。
func (c *ResourceCollector) Wait(ctx context.Context) error {
	if ctx == nil || c == nil || c.state == nil {
		return ErrInvalid
	}
	select {
	case <-c.state.done:
		return nil
	default:
	}
	select {
	case <-c.state.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run 业务作用：按普通与文件系统周期读取，保留超时轮次直到实际结束。
// 参数说明：
// - ctx：当前来源运行生命周期。
// 返回：停止后不接受新活动，退出前归还原调用与上下文。
func (s *resourceCollectorState) run(ctx context.Context) {
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stopping = true
		s.cancel()
		close(s.done)
	}()
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	var lastMount time.Time
	for ctx.Err() == nil {
		now := time.Now()
		filesystemDue := lastMount.IsZero() || now.Sub(lastMount) >= s.mountInterval
		if filesystemDue {
			lastMount = now
		}
		s.runRound(ctx, filesystemDue)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// runRound 业务作用：及时撤销超时轮次的数据显示资格，同时等同一批实际读取退出。
// 参数说明：
// - ctx：采集者原生命周期。
// - filesystemDue：本轮是否拥有文件系统采样资格。
// 返回：本轮实际工作退出后才允许下一轮；超时结果只保留耗时，不作为新资源事实。
func (s *resourceCollectorState) runRound(ctx context.Context, filesystemDue bool) {
	sampling, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	result := make(chan []resourceObservation, 1)
	go s.readRound(sampling, filesystemDue, result)
	var observations []resourceObservation
	var expired bool
	select {
	case observations = <-result:
		expired = sampling.Err() != nil
		if expired {
			s.expireRound(ctx, filesystemDue)
		}
	case <-sampling.Done():
		expired = true
		s.expireRound(ctx, filesystemDue)
		// 超时仅撤销发布资格，原读取仍持有唯一采样槽，防止积累阻塞系统调用。
		observations = <-result
	}
	if observations == nil && !expired {
		s.expireRound(ctx, filesystemDue)
		return
	}
	s.publishRound(ctx, observations, expired)
}

// readRound 业务作用：只在指定周期读取固定参数的来源，文件系统别名在本轮按真实设备去重。
// 参数说明：
// - ctx：用于停止尚未开始的后续读取。
// - filesystemDue：本轮是否开放文件系统来源。
// - result：唯一受管工作归还的批次。
// 返回：逐来源真实开始和耗时；取消不制造未读取数据。
func (s *resourceCollectorState) readRound(ctx context.Context, filesystemDue bool, result chan<- []resourceObservation) {
	round := resourceRound{mounts: make(resourceMounts)}
	observations := make([]resourceObservation, 0, len(s.probes))
	completed := false
	defer func() {
		_ = recover()
		if round.cgroup != nil {
			_ = round.cgroup.Close()
		}
		if !completed {
			observations = nil
		}
		result <- observations
	}()
	for i, probe := range s.probes {
		if ctx.Err() != nil {
			break
		}
		if probe.filesystem && !filesystemDue {
			continue
		}
		started := time.Now()
		samples, status := probe.read(&round)
		observations = append(observations, resourceObservation{
			index:   i,
			started: started,
			took:    time.Since(started),
			samples: samples,
			status:  status,
		})
	}
	completed = true
}

// expireRound 业务作用：将超期轮次的所有应采来源标为不可用，即使底层调用尚未退出。
// 参数说明：
// - ctx：原采集生命周期，退出时不再写状态。
// - filesystemDue：只更新本轮实际到期的文件系统来源。
// 返回：每个受影响来源增加一次失败，保留最近成功时间，停机后不再更新。
func (s *resourceCollectorState) expireRound(ctx context.Context, filesystemDue bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || ctx.Err() != nil {
		return
	}
	for i, probe := range s.probes {
		if filesystemDue || !probe.filesystem {
			entry := &s.cached[i]
			entry.status = "unavailable"
			if entry.failures < math.MaxUint64 {
				entry.failures++
			}
		}
	}
}

// publishRound 业务作用：在原采集者仍拥有资格时原子更新来源结果、耗时和失败状态。
// 参数说明：
// - ctx：原运行上下文，与显式停止分别撤销发布权。
// - observations：本轮工作已经返回的来源结果。
// - expired：超时只保留原耗时，不接受滞后数值或重复累计失败。
// 返回：只更新本轮涉及的来源，关闭保护后拒绝所有发布。
func (s *resourceCollectorState) publishRound(ctx context.Context, observations []resourceObservation, expired bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// 关停与更新共享发布锁，完成时间较晚的样本不能恢复被撤销的资格。
	if s.stopping || ctx.Err() != nil {
		return
	}
	for _, observation := range observations {
		entry := &s.cached[observation.index]
		duration := &entry.duration
		seconds := observation.took.Seconds()
		bucket, _ := slices.BinarySearch(duration.Bounds, seconds)
		if duration.Count < math.MaxUint64 {
			duration.Buckets[bucket]++
			duration.Count++
			duration.Sum += seconds
		} else {
			duration.Saturated = true
		}
		if expired {
			continue
		}
		entry.status = observation.status
		switch observation.status {
		case "ready":
			entry.lastSuccess = observation.started
			entry.samples = observation.samples
		case "unavailable":
			if entry.failures < math.MaxUint64 {
				entry.failures++
			}
		}
	}
}
