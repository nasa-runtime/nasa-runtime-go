// Package hystrix 提供并发隔离、调用超时与滚动指标，不提供断路器状态机。
// 调用者超时不终止正文；执行额度持续保留到正文真实退出。
package hystrix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

// 命令目录用于指标流观察，不授予请求执行或外部资源关闭权限。
var (
	registryMu sync.Mutex
	registry   []*Command
)

// snapshotRegistry 业务作用：复制命令引用后释放目录锁，避免观测 I/O 占用注册门禁。
// 参数说明: 无。
// 返回：当前命令引用的独立切片。
func snapshotRegistry() []*Command {
	registryMu.Lock()
	out := make([]*Command, len(registry))
	copy(out, registry)
	registryMu.Unlock()
	return out
}

// Options 配置单个命令的执行容量和响应等待策略。
type Options struct {
	Name  string // 固定命令名；用于 Dashboard，调用方应保证业务含义稳定。
	Group string // 归类名（command group / threadPool 名）；空则默认 "default"

	// MaxConcurrent —— 并发上限（信号量许可数）。
	//   0 / 未设 = 不限并发（不建信号量、永不 429），用于"只看监控"。n>0 = bulkhead 容量 n。
	MaxConcurrent int

	// Timeout —— 单请求超时。0 / 未设 = 不限时（跳过超时包裹、永不 504）。
	Timeout time.Duration

	// TPS 为指标计数权重；0 不计入总 TPS，正值按该权重累计。
	TPS uint64

	// RejectBody 是并发拒绝时可选的 HTTP 200 静态响应正文。
	RejectBody string
	// TimeoutBody 是等待超时时可选的 HTTP 200 静态响应正文。
	TimeoutBody string

	// RejectFallback 和 TimeoutFallback 各自优先于本命令对应的静态及全局终态。
	RejectFallback  FallbackHandler
	TimeoutFallback FallbackHandler
}

// Command 是多个调用者共享的执行隔离域和指标来源。
type Command struct {
	managed          *managedRuntimeState
	admissionFailure error
	name             string // Dashboard 圈标题
	group            string // 归类名（圈按 group 分组）

	// bulkhead 信号量本体：用带缓冲 channel 模拟（容量 = maxConcurrent）。
	//   nil = 不限并发（不建信号量）；非 nil = 容量 n 的信号量。
	//   非阻塞获取：select{ case sem<-struct{}{}: ... default: 拒绝 }——满了立即 Rejected，钉死队列长度 0，不排队。
	sem           chan struct{}
	maxConcurrent int // 并发上限原始值（0=不限），用于 Dashboard 展示 / 拒绝消息

	timeout time.Duration // 单请求超时（0=不限时）

	concurrent           atomic.Int64 // 当前并发(gauge)：进入 +1、离开 -1
	rollingMaxConcurrent atomic.Int64 // 观察到的并发峰值（Go 无 fetch_max，用 CAS 循环抬高，见 updateMaxConcurrent）

	stats *rolling // 滚动窗口统计（成功/失败/超时/拒绝 + 延迟）

	// tpsWeight 是本命令对总 TPS 的计数权重，零值不计入。
	tpsWeight uint64

	// path 是指标流展示的路由；组件日志仅使用数值身份，不自动记录原始路径。
	path string

	// rejectBody/timeoutBody —— 自定义限流/超时返回 body（空 = 用默认壳）。
	rejectBody      string
	timeoutBody     string
	rejectFallback  FallbackHandler
	timeoutFallback FallbackHandler

	stopTicker    chan struct{} // 停止该命令的周期延迟日志。
	stopOnce      sync.Once     // 多个关闭调用者共享一次通知。
	pathMu        sync.RWMutex  // 路由展示值可与周期日志并发更新。
	ownerID       uint64
	calls         atomic.Uint64
	logger        *slog.Logger
	rejected      nalog.EventGate
	invalid       nalog.EventGate
	waitFault     [2]nalog.EventGate
	fallbackFault nalog.EventGate
	failures      [5]nalog.EventGate
	costDone      chan struct{}
	costStopDone  chan struct{}
	costWaitFault nalog.EventGate
}

// NewCommand 业务作用：创建共享隔离域并启动该命令的周期延迟日志。
// 参数说明：
// - opts：命令名、并发容量、超时和响应配置；非正容量表示不限制并发。
// 返回：可复用命令；构造后应由应用管理 Stop，零值 Command 不可用。
func NewCommand(opts Options) *Command {
	c, activity := newCommand(opts)
	defer activity.release()
	if c.admissionFailure == nil {
		c.observeCreated()
	}
	return c
}

// newCommand 业务作用：准备命令并登记指标与周期任务，供共享目录在锁内唯一创建。
// 参数说明：
// - opts：宿主提供的原命令配置。
// 返回：原代命令和调用方须于创建日志之后归还的责任。受管期间不满足目录条件时返回只会拒绝的命令。
func newCommand(opts Options) (*Command, *managedActivity) {
	registryMu.Lock()
	defer registryMu.Unlock()
	if owner := managedCommandOwner; owner != nil {
		command, activity, err := owner.register(opts)
		if err == nil {
			return command, activity
		}
		// 无错误返回的独立入口也必须遵守原代目录，禁止失败后另起无需受管的执行域。
		command = allocateCommand(Options{})
		command.managed = owner
		command.admissionFailure = err
		return command, nil
	}
	command := allocateCommand(opts)
	registry = append(registry, command)
	command.startCostTimeLogger()
	return command, nil
}

// allocateCommand 业务作用：建立独立执行容量和指标内存，不提前发布名称或运行周期任务。
// 参数说明：
// - opts：命令原配置。
// 返回：待原归属登记的完整命令。
func allocateCommand(opts Options) *Command {
	group := opts.Group
	if group == "" {
		group = "default"
	}
	ownerID := commandSequence.Add(1)
	c := &Command{
		name:            opts.Name,
		group:           group,
		maxConcurrent:   opts.MaxConcurrent,
		timeout:         opts.Timeout,
		stats:           newRolling(opts.TPS),
		tpsWeight:       opts.TPS,
		path:            opts.Name, // 默认用 name；可由调用方后续覆盖
		rejectBody:      opts.RejectBody,
		timeoutBody:     opts.TimeoutBody,
		rejectFallback:  opts.RejectFallback,
		timeoutFallback: opts.TimeoutFallback,
		stopTicker:      make(chan struct{}),
		ownerID:         ownerID,
		logger:          commandLogger.With("owner_id", ownerID),
		costDone:        make(chan struct{}),
		costStopDone:    make(chan struct{}),
	}
	// 有上限才建信号量(容量=上限)；不限并发(0)则不建，Run 里直接放行。
	if opts.MaxConcurrent > 0 {
		c.sem = make(chan struct{}, opts.MaxConcurrent)
	}
	return c
}

// SetPath 业务作用：设置指标流展示的业务路由，不改变命令身份或日志内容。
// 参数说明：
// - path：展示路由；空值回退到命令名。
// 返回：后续指标快照使用新路由，可与指标读取并发。
func (c *Command) SetPath(path string) {
	c.pathMu.Lock()
	c.path = path
	c.pathMu.Unlock()
}

// Stop 业务作用：通知本命令的周期延迟日志停止。
// 参数说明: 无。
// 返回：可并发重复调用；受管命令的周期观测由其运行时统一停止。
func (c *Command) Stop() {
	if c.managed != nil {
		return
	}
	stopped := false
	c.stopOnce.Do(func() {
		// 先停止后续周期观察，日志不持 Once 的控制锁。
		close(c.stopTicker)
		stopped = true
	})
	if stopped {
		defer close(c.costStopDone)
		c.logger.Info("command periodic logging stopping", "operation", "logging_stop")
	}
}

// ID 业务作用：提供当前进程内命令日志与宿主配置之间的关联身份。
// 参数说明: 无。
// 返回：构造时冻结的数值身份，不作为持久请求或跨进程协议标识。
func (c *Command) ID() uint64 {
	return c.ownerID
}

// WaitLogs 业务作用：等待已请求停止的周期日志任务及其终态输出真实结束。
// 参数说明：
// - ctx：本次观察期限，不撤销业务准入或取消业务正文。
// 返回：周期任务实际退出时为 nil，否则返回原观察结局。受管命令等待原代集中观测，业务排干由运行时负责。
func (c *Command) WaitLogs(ctx context.Context) error {
	if c.managed != nil {
		if ctx == nil {
			return ErrManagedConfiguration
		}
		return waitManagedCompletion(ctx, c.managed.observerDone, func() error {
			return c.managed.observerErr
		})
	}
	select {
	case <-c.costDone:
		return nil
	default:
	}
	select {
	case <-c.costDone:
		return nil
	case <-ctx.Done():
		select {
		case <-c.costDone:
			return nil
		default:
		}
		if decision := c.costWaitFault.Failure(); decision.Emit {
			c.logger.Warn("command periodic logging wait expired", "operation", "logging_wait", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return ctx.Err()
	}
}

// updateMaxConcurrent 业务作用：记录真实执行并发的历史峰值。
// 参数说明：
// - cur：当前已取得额度的实际执行数。
// 返回：只提高峰值，不因观察竞争丢失较大值。
func (c *Command) updateMaxConcurrent(cur int64) {
	for {
		old := c.rollingMaxConcurrent.Load()
		if cur <= old {
			return
		}
		if c.rollingMaxConcurrent.CompareAndSwap(old, cur) {
			return
		}
	}
}

// PanicError 表示业务函数异常退出，不在默认文字中泄漏 panic 材料。
type PanicError struct {
	Value any // 由有权观察该业务的调用方读取的原始 panic 值。
}

// Error 业务作用：提供稳定且不包含业务正文的异常分类。
// 参数说明: 无。
// 返回：任务异常退出的文字。
func (e *PanicError) Error() string {
	return "hystrix: task panicked"
}

// acquire 业务作用：在启动实际执行之前取得并发额度，满载立即拒绝。
// 参数说明: 无。
// 返回：成功后必须由真实执行者调用 release；拒绝时不增加实际并发。
func (c *Command) acquire() error {
	if c.sem != nil {
		select {
		case c.sem <- struct{}{}:
		default:
			c.stats.record(outRejected, 0)
			if decision := c.rejected.Failure(); decision.Emit {
				c.logger.Warn("command admission rejected", "operation", "admit", "reason", "capacity_exhausted", "active", c.concurrent.Load(), "capacity", c.maxConcurrent, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
			return ErrRejected
		}
	}
	active := c.concurrent.Add(1)
	c.updateMaxConcurrent(active)
	c.stats.observeInFlight(active)
	if decision := c.rejected.Recovery(); decision.Emit {
		c.logger.Info("command admission resumed", "operation", "admit", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	return nil
}

// release 业务作用：在正文真实退出后归还一次执行额度。
// 参数说明: 无。
// 返回：实际并发减少，允许后续工作受理。
func (c *Command) release() {
	c.concurrent.Add(-1)
	if c.sem != nil {
		<-c.sem
	}
}

// invoke 业务作用：将正文 panic 变为可观察失败，保持执行收尾。
// 参数说明：
// - ctx：正文的协作取消和期限。
// - fn：本次独占执行的业务函数。
// 返回：业务结果或 PanicError，不把异常记为成功。
func invoke(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &PanicError{Value: value}
		}
	}()
	return fn(ctx)
}

// Run 业务作用：执行一次有并发上限和可选等待期限的业务，并统计调用结果。
// 参数说明：
// - ctx：调用取消与原始期限，由正文继续传递给下游。
// - fn：实际业务函数，不得把未受管后台工作当作正文完成。
// 返回：业务错误、PanicError、ErrRejected 或等待超时；超时不证明正文已经退出或效果未发生。
func (c *Command) Run(ctx context.Context, fn func(context.Context) error) error {
	activity, err := c.admitManaged()
	if err != nil {
		return err
	}
	defer activity.release()
	if ctx == nil || fn == nil {
		if decision := c.invalid.Failure(); decision.Emit {
			c.logger.Warn("command input rejected", "operation", "run", "reason", "invalid_input", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return errors.New("hystrix: nil context or task")
	}
	if decision := c.invalid.Recovery(); decision.Emit {
		c.logger.Info("command input accepted", "operation", "run", "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if err := ctx.Err(); err != nil {
		c.observeWait(err, "before_admission", 0)
		return err
	}
	if err := c.acquire(); err != nil {
		return err
	}
	callID := c.calls.Add(1)
	start := time.Now()
	if c.timeout <= 0 {
		defer c.release()
		err := ErrExecutionExited
		defer func() {
			c.recordResult(ctx, err, time.Since(start))
			c.observeExecution(err, ctx.Err() != nil, "run", callID)
			if err == nil {
				c.observeWaitRecovery(callID)
			}
		}()
		err = invoke(ctx, fn)
		return err
	}
	tctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	done := make(chan error, 1)
	activity.retain()
	go func() {
		defer activity.release()
		err := ErrExecutionExited
		defer func() {
			// 正文与终态日志都持有真实名额，外层取消不能提前放行下一笔副作用。
			c.observeExecution(err, tctx.Err() != nil, "run", callID)
			c.release()
			done <- err
		}()
		err = invoke(tctx, fn)
	}()
	select {
	case err := <-done:
		c.recordResult(ctx, err, time.Since(start))
		if err == nil {
			c.observeWaitRecovery(callID)
		}
		return err
	case <-tctx.Done():
		c.recordWait(ctx, time.Since(start))
		c.observeWait(tctx.Err(), "response_wait", callID)
		return tctx.Err()
	}
}

// recordResult 业务作用：按通用调用的业务结果记录一次终态指标。
// 参数说明：
// - ctx：原调用方上下文，用于区分调用取消和命令期限。
// - err：业务返回的失败或超时；nil 表示成功。
// - latency：本次调用观察到的耗时。
// 返回：同步更新滚动与累计统计，实际执行额度仍由正文收尾归还。
func (c *Command) recordResult(ctx context.Context, err error, latency time.Duration) {
	if ctx.Err() != nil || errors.Is(err, ErrExecutionExited) {
		c.stats.record(outCanceled, 0)
	} else if errors.Is(err, context.DeadlineExceeded) {
		c.stats.record(outTimeout, latency)
	} else if err != nil {
		c.stats.record(outFailure, latency)
	} else {
		c.stats.record(outSuccess, latency)
	}
}

// recordWait 业务作用：在响应等待结束时区分调用方取消和命令自身超时。
// 参数说明：
// - ctx：没有命令局部期限的原调用上下文。
// - latency：已进入执行区后到响应终止的时间。
// 返回：记录命令超时为真，原调用取消为假；不释放仍在运行的实际额度。
func (c *Command) recordWait(ctx context.Context, latency time.Duration) bool {
	if ctx.Err() != nil {
		c.stats.record(outCanceled, 0)
		return false
	}
	c.stats.record(outTimeout, latency)
	return true
}

// runHTTP 业务作用：隔离 HTTP 正文执行并保证只有当前响应路径写入原始 writer。
// 参数说明：
// - w：当前请求的真实响应目标。
// - r：请求及原始期限。
// - next：实际业务 handler；限时模式不支持流式输出。
// 返回：完成或发出拒绝/超时响应；后台正文仍运行时继续持有并发额度。
func (c *Command) runHTTP(w http.ResponseWriter, r *http.Request, next http.Handler) {
	activity, err := c.admitManaged()
	if err != nil {
		// 原代已关闭或目录拒绝，旧路由不能转交给新的隔离域或直接执行。
		http.Error(w, "isolation unavailable", http.StatusServiceUnavailable)
		return
	}
	defer activity.release()
	if err := r.Context().Err(); err != nil {
		c.observeWait(err, "before_admission", 0)
		c.resolveFallback(r.Context(), w, FallbackCause{
			Kind:    ExecutionTimeout,
			Timeout: c.timeout,
		}, false)
		return
	}
	if err := c.acquire(); err != nil {
		c.resolveFallback(r.Context(), w, FallbackCause{
			Kind:            BulkheadRejected,
			MaxConcurrent:   c.maxConcurrent,
			CurrentInFlight: c.concurrent.Load(),
		}, true)
		return
	}
	callID := c.calls.Add(1)
	start := time.Now()
	if c.timeout <= 0 {
		defer c.release()
		sw := &statusRecorder{
			ResponseWriter: w,
			status:         http.StatusOK,
		}
		returned := false
		defer func() {
			value := recover()
			if !returned {
				failure := error(ErrExecutionExited)
				if value != nil {
					failure = &PanicError{Value: value}
				}
				if value == nil {
					c.stats.record(outCanceled, 0)
				} else {
					c.recordHTTP(http.StatusInternalServerError, time.Since(start), false)
				}
				c.observeExecution(failure, r.Context().Err() != nil, "http", callID)
				if value != nil {
					panic(value)
				}
				return
			}
			c.recordHTTP(sw.status, time.Since(start), r.Context().Err() != nil)
			c.observeHTTPExecution(sw.status, r.Context().Err() != nil, callID)
			if sw.status < 500 {
				c.observeWaitRecovery(callID)
			}
		}()
		next.ServeHTTP(sw, r)
		returned = true
		return
	}
	tctx, cancel := context.WithTimeout(r.Context(), c.timeout)
	defer cancel()
	tw := &timeoutWriter{h: make(http.Header)}
	done := make(chan struct{})
	panicCh := make(chan any, 1)
	activity.retain()
	go func() {
		defer activity.release()
		returned := false
		defer func() {
			value := recover()
			// 真实 handler 与日志结束后才归还额度，响应超时路径不拥有释放权。
			if !returned {
				failure := error(&PanicError{Value: value})
				if value == nil {
					failure, value = ErrExecutionExited, ErrExecutionExited
				}
				c.observeExecution(failure, tctx.Err() != nil, "http", callID)
				c.release()
				panicCh <- value
				return
			}
			c.observeHTTPExecution(tw.statusCode(), tctx.Err() != nil, callID)
			c.release()
			close(done)
		}()
		next.ServeHTTP(tw, r.WithContext(tctx))
		returned = true
	}()
	select {
	case value := <-panicCh:
		c.recordHTTP(http.StatusInternalServerError, time.Since(start), value == ErrExecutionExited)
		panic(value)
	case <-done:
		tw.flushTo(w)
		c.recordHTTP(tw.statusCode(), time.Since(start), r.Context().Err() != nil)
		if tw.statusCode() < 500 {
			c.observeWaitRecovery(callID)
		}
	case <-tctx.Done():
		// 关闭缓冲输出资格，只有本路径发送超时响应；正文仍由执行 goroutine 收尾。
		tw.markTimedOut()
		elapsed := time.Since(start)
		countFallback := c.recordWait(r.Context(), elapsed)
		c.resolveFallback(r.Context(), w, FallbackCause{
			Kind:              ExecutionTimeout,
			Timeout:           c.timeout,
			Elapsed:           elapsed,
			ExecutionAdmitted: true,
		}, countFallback)
		c.observeWait(tctx.Err(), "response_wait", callID)
	}
}

// recordHTTP 业务作用：根据已完成 HTTP 响应分类调用结果。
// 参数说明：
// - status：业务响应状态码；5xx 归为失败。
// - latency：调用观察耗时。
// - canceled：原调用取消或真实执行无正常响应退出。
// 返回：更新一次主结局，只有真实响应结局进入延迟统计。
func (c *Command) recordHTTP(status int, latency time.Duration, canceled bool) {
	if canceled {
		c.stats.record(outCanceled, 0)
	} else if status >= 500 {
		c.stats.record(outFailure, latency)
	} else {
		c.stats.record(outSuccess, latency)
	}
}

// Middleware 业务作用：为共享路由建立一个隔离命令并包装 HTTP handler。
// 参数说明：
// - opts：该隔离域的名称、并发上限及响应期限。
// 返回：中间件；限时模式缓冲响应，不支持流式端点。
func Middleware(opts Options) func(http.Handler) http.Handler {
	cmd := NewCommand(opts)
	return cmd.Handler
}

// Handler 业务作用：将 HTTP 处理器接到当前已配置命令的原执行与统计边界。
// 参数说明：
// - next：原业务 HTTP 处理器。限时模式需要完整缓冲其响应。
// 返回：绑定此命令的 HTTP 入口，容量、等待和关闭拒绝沿同一命令生效。
func (c *Command) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.runHTTP(w, r, next)
	})
}

// ── 拒绝/超时响应 ──

// writeBuiltinFallback 业务作用：向终态回复内置的容量拒绝或等待超时结果。
// 参数说明：
// - w：当前唯一响应写入目标。
// - cause：已经明确记录的主业务结局。
// 返回：无。容量拒绝为 429，等待超时为 504，正文实际执行责任仍由原调用持有。
func (c *Command) writeBuiltinFallback(w http.ResponseWriter, cause FallbackKind) {
	status := http.StatusTooManyRequests
	message := "[" + c.name + "] bulkhead full, rejected, try again later"
	if cause == ExecutionTimeout {
		status = http.StatusGatewayTimeout
		message = "[" + c.name + "] execution timed out"
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code":    status,
		"message": message,
		"data":    nil,
	})
}

// statusRecorder 在不限时路径中记录首次响应状态。
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

// WriteHeader 业务作用：记录首次响应状态并向真实 writer 发送。
// 参数说明：
// - code：HTTP 状态码。
// 返回：首次状态用于指标；响应写入语义由底层 writer 决定。
func (s *statusRecorder) WriteHeader(code int) {
	if !s.wroteHeader {
		s.status = code
		s.wroteHeader = true
	}
	s.ResponseWriter.WriteHeader(code)
}

// Write 业务作用：转交不限时路径的响应正文并记录隐式成功状态。
// 参数说明：
// - b：同步写入的正文。
// 返回：底层实际写入字节数与错误。
func (s *statusRecorder) Write(b []byte) (int, error) {
	if !s.wroteHeader {
		s.wroteHeader = true
	}
	return s.ResponseWriter.Write(b)
}

// timeoutWriter 将限时正文与真实响应隔离，超时后拒绝迟到写入。
type timeoutWriter struct {
	h http.Header // handler 看到的 header（独立于真实 w，避免与超时路径并发改 w.Header()）

	mu          sync.Mutex
	wbuf        bytes.Buffer
	code        int
	wroteHeader bool
	timedOut    bool
}

// Header 业务作用：提供 handler 独占的缓冲 header，不暴露真实响应对象。
// 参数说明: 无。
// 返回：当前缓冲 header；正文不得并发修改同一个 header map。
func (tw *timeoutWriter) Header() http.Header {
	return tw.h
}

// WriteHeader 业务作用：在超时前固定缓冲响应的首次状态。
// 参数说明：
// - code：HTTP 状态码。
// 返回：超时或已经写入状态时忽略，不接触真实 writer。
func (tw *timeoutWriter) WriteHeader(code int) {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.timedOut || tw.wroteHeader {
		return
	}
	tw.wroteHeader = true
	tw.code = code
}

// Write 业务作用：在仍有响应资格时缓冲正文。
// 参数说明：
// - b：当前 handler 生成的正文片段。
// 返回：缓冲字节数；超时后返回 ErrHandlerTimeout。
func (tw *timeoutWriter) Write(b []byte) (int, error) {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.timedOut {
		// 超时后 handler 的写入只进黑洞，绝不碰真实 w（与 stdlib 一致，返回 ErrHandlerTimeout）。
		return 0, http.ErrHandlerTimeout
	}
	if !tw.wroteHeader {
		tw.wroteHeader = true
		tw.code = http.StatusOK
	}
	return tw.wbuf.Write(b)
}

// markTimedOut 业务作用：撤销缓冲响应写入资格，使迟到正文不能污染已发送响应。
// 参数说明: 无。
// 返回：后续 Write 返回 ErrHandlerTimeout，不接触真实 writer。
func (tw *timeoutWriter) markTimedOut() {
	tw.mu.Lock()
	tw.timedOut = true
	tw.mu.Unlock()
}

// statusCode 业务作用：读取已完成 handler 的响应状态以归类指标。
// 参数说明: 无。
// 返回：未显式写入状态时为 200。
func (tw *timeoutWriter) statusCode() int {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	if tw.code == 0 {
		return http.StatusOK
	}
	return tw.code
}

// flushTo 业务作用：在 handler 已结束后发布其完整缓冲响应。
// 参数说明：
// - w：由当前响应路径独占的真实 writer。
// 返回：写入 header、状态与正文；不与超时响应路径并行调用。
func (tw *timeoutWriter) flushTo(w http.ResponseWriter) {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	dst := w.Header()
	for k, vv := range tw.h {
		dst[k] = vv
	}
	code := tw.code
	if code == 0 {
		code = http.StatusOK
	}
	w.WriteHeader(code)
	_, _ = w.Write(tw.wbuf.Bytes())
}
