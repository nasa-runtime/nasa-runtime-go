package hystrix

// rolling.go —— 滑动窗口指标统计（对照 Rust hystrix/src/lib.rs 的 Rolling/Bucket/Percentiles/WindowSum）。
//
// 重要前提（务必牢记）：本实现【不做真熔断】。
//   没有 closed/open/half-open 状态机、没有 fallback 降级；isCircuitBreakerOpen 恒 false。
//   这里只是 Hystrix Dashboard 需要的【滚动窗口指标统计】：把最近 10 秒内的
//   success/failure/timeout/rejected 计数聚合成桶，并对延迟样本算百分位，供 SSE 上报。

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
)

// bucket —— 滚动窗口的一个 1 秒桶（对照 Rust struct Bucket）。
// 把一秒内的各类结局计数聚在一个桶里；窗口内最多 windowSecs 个桶。
type bucket struct {
	sec      uint64 // 这个桶代表的"第几秒"（相对窗口起点，作 key）
	success  uint64 // 这一秒内的成功次数
	failure  uint64 // 这一秒内的失败次数(5xx)
	timeout  uint64 // 这一秒内的超时次数
	rejected uint64 // 这一秒内被 bulkhead 拒绝的次数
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
}

func newRolling() *rolling {
	return &rolling{start: time.Now()}
}

// nowSec —— 当前时间相对窗口起点的"第几秒"。
func (r *rolling) nowSec() uint64 {
	return uint64(time.Since(r.start).Seconds())
}

// evict —— 丢弃滑出窗口的旧样本。
// 参数 floor = 窗口内允许保留的最早一秒。
// 调用方必须已持有 r.mu。
func (r *rolling) evict(floor uint64) {
	for r.latCount > 0 && r.latencies[r.latHead].sec < floor {
		r.latHead = (r.latHead + 1) % maxLatencySamples
		r.latCount--
	}
}

// record —— 记录一次执行结果（对照 Rust Rolling::record）。
// 参数 out = 本次结局；latencyMs = 本次耗时(毫秒)。
func (r *rolling) record(out outcome, latencyMs uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.nowSec()
	var floor uint64
	if now >= windowSecs-1 {
		floor = now - (windowSecs - 1)
	}
	r.evict(floor)

	// 取/建当前秒的桶（利用环形取模）
	idx := now % windowSecs
	if r.buckets[idx].sec != now {
		r.buckets[idx] = bucket{sec: now}
	}
	b := &r.buckets[idx]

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
	}
	// 只有真正执行过的(非 rejected)才有延迟意义
	if out != outRejected {
		wIdx := (r.latHead + r.latCount) % maxLatencySamples
		r.latencies[wIdx] = latSample{sec: now, ms: latencyMs}
		if r.latCount < maxLatencySamples {
			r.latCount++
		} else {
			r.latHead = (r.latHead + 1) % maxLatencySamples
		}
	}
}

// windowSum —— 一次窗口汇总的结果（对照 Rust struct WindowSum）。
type windowSum struct {
	success  uint64      // 窗口内成功总数
	failure  uint64      // 窗口内失败(5xx)总数
	timeout  uint64      // 窗口内超时总数
	rejected uint64      // 窗口内被 bulkhead 拒绝总数
	latency  percentiles // 窗口内延迟百分位
}

// snapshot —— 汇总当前窗口：累加所有未过期桶的计数，并算延迟百分位（对照 Rust Rolling::snapshot）。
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
		}
	}
	// 延迟百分位：取出窗口内全部延迟样本，排序后算分位
	lat := make([]uint64, r.latCount)
	for i := 0; i < r.latCount; i++ {
		idx := (r.latHead + i) % maxLatencySamples
		lat[i] = r.latencies[idx].ms
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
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

// percentilesFromSorted —— 从【已升序排序】的延迟样本算各分位（对照 Rust Percentiles::from_sorted）。
// 空数组直接返回全 0。采用"最近秩法"：idx = round(p% * (n-1))，再夹到合法下标。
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
