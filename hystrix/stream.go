package hystrix

// stream.go —— Hystrix Dashboard SSE 指标流 + TPS 派生 + CostTime 定时日志 + snapshotJSON。
//
// 重申：本实现【不做真熔断】。SSE 推出去的 JSON 里 isCircuitBreakerOpen 恒 false、
//   所有 circuitBreaker*/fallback* 字段都是占位常量 0/false——它们只是为了满足
//   Hystrix Dashboard 前端 validateData() 的字段校验（缺字段会让整页卡在 "Loading..."），
//   并不代表有真熔断/降级逻辑。

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ErrRejected —— Command.Run（非 HTTP 用法）在 bulkhead 满时返回的错误。
var ErrRejected = errors.New("hystrix: bulkhead full, request rejected")

// msToDuration 业务作用：将隔离配置中的毫秒转换为标准持续时间。
// 参数说明：
// - ms：已由调用方限制在 time.Duration 可表示范围内的毫秒值；零表示不限时。
// 返回：对应持续时间；本函数不负责配置范围校验。
func msToDuration(ms uint64) time.Duration {
	if ms == 0 {
		return 0
	}
	return time.Duration(ms) * time.Millisecond
}

// tpsRate 业务作用：从命令窗口派生加权请求速率，复用同一批观测样本。
// 参数说明: 无。
// 返回：每秒加权请求数，包含成功、失败、超时与拒绝，不代表业务事务提交数。
func tpsRate() float64 {
	commands := snapshotRegistry()
	var total uint64
	for _, c := range commands {
		if c.tpsWeight == 0 {
			continue // 只统计标了 TPS(>0) 的命令
		}
		s := c.stats.snapshot()
		// requestCount = 成功+失败+超时+被拒（= 圈上那个数）
		reqCount := s.success + s.failure + s.timeout + s.rejected
		total += reqCount * c.tpsWeight
	}
	return float64(total) / float64(windowSecs)
}

// CurrentTPS 业务作用：读取已注册命令的当前加权请求速率。
// 参数说明: 无。
// 返回：最近滚动窗口的每秒速率。
func CurrentTPS() float64 {
	return tpsRate()
}

// snapshotJSON 业务作用：生成 Dashboard 所需的命令容量和调用结果快照。
// 参数说明: 无。
// 返回：JSON 字节或编码错误；断路器和降级字段只表达未启用状态。
func (c *Command) snapshotJSON() ([]byte, error) {
	c.pathMu.RLock()
	path := c.path
	c.pathMu.RUnlock()
	if path == "" {
		path = c.name
	}
	w := c.stats.snapshot()
	// requestCount = 窗口内全部请求 = 成功+失败+超时+被拒
	requestCount := w.success + w.failure + w.timeout + w.rejected
	// errorCount = 非成功总数 = 失败+超时+被拒
	errorCount := w.failure + w.timeout + w.rejected
	// errorPercentage = error/request*100（无请求时为 0，防除零）
	var errorPct uint64
	if requestCount > 0 {
		errorPct = (errorCount * 100) / requestCount
	}
	nowMs := uint64(time.Now().UnixMilli())
	lat := w.latency
	// 延迟分位 map：execute/total 共用这一份（含 "99.5" 这种带小数点的 key）。
	latJSON := map[string]uint64{
		"0":    lat.p0,
		"25":   lat.p25,
		"50":   lat.p50,
		"75":   lat.p75,
		"90":   lat.p90,
		"95":   lat.p95,
		"99":   lat.p99,
		"99.5": lat.p995,
		"100":  lat.p100,
	}

	timeoutMs := uint64(c.timeout.Milliseconds())

	data := map[string]any{
		"type":                 "HystrixCommand", // 数据类型，Dashboard 据此识别这是一条命令快照
		"name":                 c.name,           // 圈标题
		"group":                c.group,          // 归类（Dashboard 按它分组）
		"path":                 path,
		"ownerId":              c.ownerID,
		"currentTime":          nowMs, // 当前时间戳(ms)
		"isCircuitBreakerOpen": false, // 熔断器是否打开（本实现【不做熔断】，恒 false）

		// 滚动计数（窗口内）
		"errorPercentage":                errorPct,
		"errorCount":                     errorCount,
		"requestCount":                   requestCount,
		"rollingCountSuccess":            w.success,  // 成功数
		"rollingCountFailure":            w.failure,  // 失败数(5xx)
		"rollingCountTimeout":            w.timeout,  // 超时数
		"rollingCountSemaphoreRejected":  w.rejected, // 信号量(bulkhead)拒绝数
		"rollingCountShortCircuited":     0,          // 被熔断短路数（无熔断，恒 0）
		"rollingCountThreadPoolRejected": 0,          // 线程池拒绝数（信号量模式无，恒 0）
		"rollingCountBadRequests":        0,
		"rollingCountExceptionsThrown":   0,
		"rollingCountFallbackFailure":    0, // fallback 失败数（无 fallback，恒 0）
		"rollingCountFallbackRejection":  0,
		"rollingCountFallbackSuccess":    0,
		"rollingCountResponsesFromCache": 0,
		"rollingCountCollapsedRequests":  0,
		"rollingCountEmit":               0,
		"rollingCountFallbackEmit":       0,

		// 两组分位均来自调用等待耗时；超时后仍运行的正文不延长这个已结束的等待样本。
		"latencyExecute_mean": lat.mean,
		"latencyExecute":      latJSON,
		"latencyTotal_mean":   lat.mean,
		"latencyTotal":        latJSON,

		// 并发 gauge
		"currentConcurrentExecutionCount":    c.concurrent.Load(),
		"rollingMaxConcurrentExecutionCount": c.rollingMaxConcurrent.Load(),

		// 静态属性（Dashboard 圈下方显示 + 决定渲染）
		"propertyValue_executionIsolationStrategy":                       "SEMAPHORE",
		"propertyValue_executionIsolationSemaphoreMaxConcurrentRequests": c.maxConcurrent, // 0=不限
		"propertyValue_executionTimeoutInMilliseconds":                   timeoutMs,       // 0=不超时
		// ↓ Dashboard validateData() 强制要求的占位字段，缺了会抛异常导致整页 "Loading..."
		"propertyValue_executionIsolationThreadTimeoutInMilliseconds":   timeoutMs,
		"propertyValue_executionIsolationThreadInterruptOnTimeout":      true,
		"propertyValue_fallbackIsolationSemaphoreMaxConcurrentRequests": 0, // 本实现无 fallback，置 0 不虚标（对齐 Rust）
		"propertyValue_metricsRollingStatisticalWindowInMilliseconds":   windowSecs * 1000,
		"propertyValue_circuitBreakerEnabled":                           false, // 熔断器开关（关）
		"propertyValue_circuitBreakerForceOpen":                         false,
		"propertyValue_circuitBreakerForceClosed":                       false,
		"propertyValue_circuitBreakerErrorThresholdPercentage":          50,
		"propertyValue_circuitBreakerRequestVolumeThreshold":            20,
		"propertyValue_circuitBreakerSleepWindowInMilliseconds":         5000,
		"propertyValue_requestCacheEnabled":                             false,
		"propertyValue_requestLogEnabled":                               false,

		"threadPool":     c.group, // 线程池名（这里复用 group）
		"reportingHosts": 1,       // 上报主机数（单机，恒 1）

		"TPS": tpsRate(), // 全局 TPS（每条 command JSON 都带同一个值）——Dashboard 顶栏 `TPS: X/s`
	}
	return json.Marshal(data)
}

// StreamHandler 业务作用：向观测客户端周期发布命令快照并响应连接取消。
// 参数说明: 无。
// 返回：SSE handler；需要响应目标支持 Flush，不授予管理权限。
func StreamHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// SSE 必备响应头
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		// http.Flusher：把缓冲数据立即推给客户端（SSE 必需）。不支持则降级返回。
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)

		ctx := r.Context()
		ticker := time.NewTicker(1 * time.Second) // 推送节奏：每秒一轮
		defer ticker.Stop()

		// 先立即推一轮，避免 Dashboard 启动后等满 1 秒才见数据。
		writeStreamRound(w, flusher)

		for {
			select {
			case <-ctx.Done():
				// 客户端断开 / 请求取消 → 退出，goroutine 不泄漏。
				return
			case <-ticker.C:
				writeStreamRound(w, flusher)
			}
		}
	}
}

// writeStreamRound 业务作用：在当前观测连接中逐条发布命令快照。
// 参数说明：
// - w：当前指标流的响应写入目标。
// - flusher：与响应目标对应的刷新能力。
// 返回：写入并刷新本轮样本；不可编码的命令跳过并记录错误。
func writeStreamRound(w http.ResponseWriter, flusher http.Flusher) {
	for _, c := range snapshotRegistry() {
		b, err := c.snapshotJSON()
		if err != nil {
			continue
		}
		// SSE 事件格式：`data: {json}\n\n`
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return // 写失败（连接断了）→ 停止本轮
		}
	}
	flusher.Flush()
}

// ── CostTime 风格定时延迟日志（对照 Rust log_cost + build() 里的定时任务）──
//
// 每个 Command 各起一个 10s 周期任务（相位锚定创建时刻 → 不同命令日志自然错开），
//   每拍打一行 `path N次/10s min/avg/max(ms)`。复用滚动窗口 snapshot，不另存计数器。
// 这是"每请求延迟日志"的低开销聚合替代：1 行/10s/路由，可放心在 info 级别常开。

// startCostTimeLogger 业务作用：启动本命令的周期聚合日志，接收 Stop 的关闭通知。
// 参数说明: 无。
// 返回：后台循环开始；日志责任不影响业务并发额度。
func (c *Command) startCostTimeLogger() {
	go func() {
		defer close(c.costDone)
		defer func() {
			<-c.costStopDone
			c.logger.Info("command periodic logging completed", "operation", "logging_complete", "active", c.concurrent.Load(), "wait_suppressed", c.costWaitFault.Snapshot().Suppressed)
		}()
		// 首拍延迟一个完整周期（对齐 Rust 吃掉首拍 → 首打在 t0+10s）。
		ticker := time.NewTicker(windowSecs * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-c.stopTicker:
				return // Stop 调用 → 退出
			case <-ticker.C:
				select {
				case <-c.stopTicker:
					return
				default:
				}
				c.logCost()
			}
		}
	}()
}

// logCost 业务作用：观察当前延迟窗口，不清空指标流使用的累计样本。
// 参数说明: 无。
// 返回：有执行样本时输出聚合日志，无样本时不输出。
func (c *Command) logCost() {
	w := c.stats.snapshot()
	// count = 真正执行过的样本数（成功+失败+超时；被拒没执行、无延迟，不计）。
	count := w.success + w.failure + w.timeout
	if count == 0 {
		return // 窗口内无样本就不打（避免刷空日志）
	}
	lat := w.latency
	args := []any{
		"operation", "latency_window",
		"window_seconds", windowSecs,
		"count", count,
		"min", lat.p0, // min = p0
		"avg", lat.mean, // avg = mean
		"max", lat.p100, // max = p100
	}
	if w.rejected > 0 {
		args = append(args, "rejected", w.rejected) // 被拒 >0 时附带显示
	}
	c.logger.Info("command latency window", args...)
}
