package hystrix

// 请求观察共享实际执行结局。滚动窗口服务实时统计，生命周期计数独立保留以供累计指标出口读取。

import (
	"sort"
	"sync"
	"time"
)

// windowSecs —— 滚动窗口长度：10 秒
// （对应 Hystrix metricsRollingStatisticalWindowInMilliseconds=10000）。
const windowSecs = 10

// maxLatencySamples —— 延迟样本封顶：窗口内最多保留 5000 条，防突发流量把内存撑大。
const maxLatencySamples = 5000

// outcome —— 一次执行的结局（对照 Rust enum Outcome）。
// 决定计入哪个滚动计数（对应 Hystrix 的 rollingCountXxx）。
type outcome int

const (
	outSuccess  outcome = iota // 成功（下游正常返回，且非 5xx）→ rollingCountSuccess
	outFailure                 // 失败（下游返回 5xx）→ rollingCountFailure
	outTimeout                 // 超时（context 超时触发）→ rollingCountTimeout
	outRejected                // 信号量满，bulkhead 拒绝 → rollingCountSemaphoreRejected
	outCanceled                // 原调用取消时执行已经开始，尚未选定其它结局。
	outcomeCount
)

// bucket —— 滚动窗口的一个 1 秒桶（对照 Rust struct Bucket）。
// 把一秒内的各类结局计数聚在一个桶里；窗口内最多 windowSecs 个桶。
type bucket struct {
	sec             uint64 // 这个桶代表的"第几秒"（相对窗口起点，作 key）
	success         uint64 // 这一秒内的成功次数
	failure         uint64 // 这一秒内的失败次数(5xx)
	timeout         uint64 // 这一秒内的超时次数
	rejected        uint64 // 这一秒内被 bulkhead 拒绝的次数
	canceled        uint64 // 这一秒内已进入执行区但调用方取消的次数。
	peak            uint64 // 这一秒内实际执行区的峰值。
	fallbackSuccess uint64
	fallbackFailure uint64
}

// latSample —— 一条延迟样本：(发生在第几秒, 延迟毫秒)。
type latSample struct {
	sec uint64
	ms  uint64
}

// rolling —— 滚动统计：10 个 1 秒桶 + 最近延迟样本（对照 Rust struct Rolling）。
//
// 注意时钟：基于单调时钟。Go 的 time.Now() 内部携带单调时钟读数，
//
//	time.Since(start) 用的就是单调差值，不受系统墙钟回拨影响，等价于 Rust 的 Instant。
//
// 并发：Rust 用 Mutex<Rolling> 整体加锁；Go 这里内置 sync.Mutex，所有方法均持锁操作。
type rolling struct {
	mu        sync.Mutex
	start     time.Time                    // 窗口起点（单调时钟）
	buckets   [windowSecs]bucket           // 固定容量的环形计数桶
	latencies [maxLatencySamples]latSample // 环形缓冲区，存放延迟样本
	latHead   int                          // 环形缓冲区的头部位置
	latCount  int                          // 环形缓冲区的当前有效长度
	metrics   commandMetrics
	weight    uint64
}

// newRolling 业务作用：建立命令独立的滚动统计时间基准。
// 参数说明：
// - weight：本命令每次请求使用的实际 TPS 权重。
// 返回：全部初值为零的时间窗口和累计统计。
func newRolling(weight uint64) *rolling {
	return &rolling{
		start:  time.Now(),
		weight: weight,
	}
}

// nowSec 业务作用：由进程单调时钟定位当前统计桶，隔离墙钟调整。
// 参数说明: 无。
// 返回：相对原窗口起点的已过整秒。
func (r *rolling) nowSec() uint64 {
	return uint64(time.Since(r.start).Seconds())
}

// evict 业务作用：释放过期样本位置以维持当前有效时延窗口。
// 参数说明：
// - floor：持锁调用者计算的允许最早相对秒。
// 返回：无。只移除已滑出窗口的样本。
func (r *rolling) evict(floor uint64) {
	for r.latCount > 0 && r.latencies[r.latHead].sec < floor {
		r.latHead = (r.latHead + 1) % maxLatencySamples
		r.latCount--
	}
}

// record 业务作用：记入一次主请求结局，该结局与随后可能产生的降级响应独立。
// 参数说明：
// - out：主业务、取消、超时或并发拒绝的确切结局。
// - latency：从执行到主结局确定的原时间。
// 返回：更新实际请求和权重，已取消或拒绝的请求不进入延迟统计。
func (r *rolling) record(out outcome, latency time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metrics.record(out, latency, r.weight)

	now := r.nowSec()
	var floor uint64
	if now >= windowSecs-1 {
		floor = now - (windowSecs - 1)
	}
	r.evict(floor)

	b := r.currentBucket(now)

	// 按结局把对应计数器 +1
	switch out {
	case outSuccess:
		b.success++
	case outFailure:
		b.failure++
	case outTimeout:
		b.timeout++
	case outRejected:
		b.rejected++
	case outCanceled:
		b.canceled++
	}
	if out != outRejected && out != outCanceled {
		wIdx := (r.latHead + r.latCount) % maxLatencySamples
		r.latencies[wIdx] = latSample{
			sec: now,
			ms:  uint64(latency.Milliseconds()),
		}
		if r.latCount < maxLatencySamples {
			r.latCount++
		} else {
			r.latHead = (r.latHead + 1) % maxLatencySamples
		}
	}
}

// observeInFlight 业务作用：将本次取得执行额度后的实际并发纳入短时峰值。
// 参数说明：
// - concurrent：本次实际取得额度后的并发计数。
// 返回：保留该秒内最高并发，过期后由窗口边界排除。
func (r *rolling) observeInFlight(concurrent int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	bucket := r.currentBucket(r.nowSec())
	bucket.peak = max(bucket.peak, uint64(concurrent))
}

// markFallback 业务作用：累计由真实执行超时或并发拒绝交给 HTTP 降级链的次数。
// 参数说明: 无。
// 返回：累计值单调增加，业务执行和全局处理器的结果仍各自统计。
func (r *rolling) markFallback() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metrics.fallback = saturatingAdd(r.metrics.fallback, 1)
}

// markGlobalFallback 业务作用：记录实际全局降级处理器的唯一终态。
// 参数说明：
// - result：处理成功、选择内置响应或处理失败。
// 返回：对应生命周期计数单调增加，局部降级不经过本入口。
func (r *rolling) markGlobalFallback(result fallbackOutcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metrics.global[result] = saturatingAdd(r.metrics.global[result], 1)
}

// metricSnapshot 业务作用：取得同一时刻的累计请求与直方图状态，同时裁决哪些并发峰值仍在滚动窗口内。
// 参数说明: 无。
// 返回：固定长度值副本和活动窗口的最高并发，不扫描时延样本或清理累计值。
func (r *rolling) metricSnapshot() (commandMetrics, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.nowSec()
	floor := now - min(now, windowSecs-1)
	var peak uint64
	for _, bucket := range r.buckets {
		if bucket.sec >= floor {
			peak = max(peak, bucket.peak)
		}
	}
	return r.metrics, peak
}

// currentBucket 业务作用：将本次观测归入持锁的活动秒桶，淘汰复用位置上的旧统计。
// 参数说明：
// - second：同一单调时钟得到的本次相对秒。
// 返回：仅可在原统计锁内更新的活动桶。
func (r *rolling) currentBucket(second uint64) *bucket {
	slot := &r.buckets[second%windowSecs]
	if slot.sec != second {
		*slot = bucket{sec: second}
	}
	return slot
}

// recordFallback 业务作用：记入已选择的响应终态，保留与主请求完全独立的成功或失败计数。
// 参数说明：
// - success：业务响应有效或正常选择内置响应时为真，处理器异常为假。
// 返回：无。不会增加主请求数、时延样本或 TPS。
func (r *rolling) recordFallback(success bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	slot := r.currentBucket(r.nowSec())
	if success {
		slot.fallbackSuccess++
	} else {
		slot.fallbackFailure++
	}
}

// windowSum —— 一次窗口汇总的结果（对照 Rust struct WindowSum）。
type windowSum struct {
	success         uint64 // 窗口内成功总数
	failure         uint64 // 窗口内失败(5xx)总数
	timeout         uint64 // 窗口内超时总数
	rejected        uint64 // 窗口内被 bulkhead 拒绝总数
	canceled        uint64 // 窗口内执行已经开始但请求取消的次数。
	fallbackSuccess uint64
	fallbackFailure uint64
	latency         percentiles // 窗口内延迟百分位
}

// snapshot 业务作用：读取滚动窗口内主请求及终态统计的同一时刻事实。
// 参数说明: 无。
// 返回：未过期的主结局、终态计数和时延分位，不改变业务资格。
func (r *rolling) snapshot() windowSum {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.nowSec()
	var floor uint64
	if now >= windowSecs-1 {
		floor = now - (windowSecs - 1)
	}
	r.evict(floor)

	var sum windowSum
	for i := range r.buckets {
		b := &r.buckets[i]
		if b.sec >= floor {
			sum.success += b.success
			sum.failure += b.failure
			sum.timeout += b.timeout
			sum.rejected += b.rejected
			sum.canceled += b.canceled
			sum.fallbackSuccess += b.fallbackSuccess
			sum.fallbackFailure += b.fallbackFailure
		}
	}
	// 延迟百分位：取出窗口内全部延迟样本，排序后算分位
	lat := make([]uint64, r.latCount)
	for i := 0; i < r.latCount; i++ {
		idx := (r.latHead + i) % maxLatencySamples
		lat[i] = r.latencies[idx].ms
	}
	sort.Slice(lat, func(i, j int) bool {
		return lat[i] < lat[j]
	})
	sum.latency = percentilesFromSorted(lat)
	return sum
}

// percentiles —— 延迟百分位（对照 Rust struct Percentiles）。
// Hystrix Dashboard 需要 0/25/50/75/90/95/99/99.5/100 + mean。
type percentiles struct {
	mean uint64 // 平均延迟（ms）
	p0   uint64 // 最小值（0 分位）
	p25  uint64
	p50  uint64 // 中位数
	p75  uint64
	p90  uint64
	p95  uint64
	p99  uint64
	p995 uint64 // 99.5 分位
	p100 uint64 // 最大值（100 分位）
}

// percentilesFromSorted 业务作用：为固定指标协议计算最近秩时延分位。
// 参数说明：
// - sorted：已经升序排序的本窗口全部延迟毫秒样本。
// 返回：无样本时各项为零，有样本时返回实际均值及固定分位。
func percentilesFromSorted(sorted []uint64) percentiles {
	if len(sorted) == 0 {
		return percentiles{}
	}
	n := len(sorted)
	// pick：给一个百分比 p，用最近秩法取对应分位值
	pick := func(p float64) uint64 {
		// idx = round(p% * (n-1))，再夹到合法下标范围 [0, n-1]
		idx := int((p/100.0)*(float64(n)-1.0) + 0.5) // +0.5 后截断 = 四舍五入
		if idx > n-1 {
			idx = n - 1
		}
		return sorted[idx]
	}
	var total uint64
	for _, v := range sorted {
		total += v
	}
	return percentiles{
		mean: total / uint64(n),
		p0:   sorted[0],
		p25:  pick(25.0),
		p50:  pick(50.0),
		p75:  pick(75.0),
		p90:  pick(90.0),
		p95:  pick(95.0),
		p99:  pick(99.0),
		p995: pick(99.5),
		p100: sorted[n-1],
	}
}
