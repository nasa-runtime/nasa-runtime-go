package nadis

// ============================================================================
// autopipeline.go —— F5 自动微批（多生产者并发微批），over go-redis 的 Pipeliner。
// 忠实移植 Rust nedis src/pipeline.rs 的 AutoPipeline 段（MicroBatchCfg /
// estimate_cmd_bytes / auto_pipeline_reject / AutoPipeline / flush_loop / submit）。
//
// 模型（多生产者并发微批，对照 Rust AutoPipeline）：
//   · 多个 goroutine **并发**提交单条命令（Submit）；一个后台 **flush goroutine** 按
//     「时间窗 + 批大小 + 字节软上限」三触发合批，用**一次 pipeline flush** 执行，结果
//     按提交顺序分发回各提交者的结果通道。
//   · 与 PipelineSession 的区别：Session 是**单调用方顺序攒批**（本地 buffer，非并发安全）；
//     AutoPipeline 是**共享设施**供高并发多生产者用——故收紧准入（拒绝阻塞/PubSub/管理命令，
//     它们会拖住共享 flusher 或改变连接语义）。
//   · **背压**：提交队列是 Go **带缓冲 channel**（容量 QueueCapacity）。Rust 用有界 mpsc，
//     满则 send().await 阻塞 = caller-runs 背压。Go 这里实现 **caller-runs**——队列满时
//     **调用方自己同步执行该条命令**（client.Do），绝不无界堆积 OOM，也不无限阻塞 goroutine。
//   · **结果分发**：Rust 用 oneshot；Go 每条命令带一个**容量 1 的结果 channel**（apResult），
//     flush goroutine 把 *redis.Cmd 结果包好后投递；提交方从该 channel 收一次即得结果。
//   · **无 Drop**：Go 无析构。生命周期用 NewAutoPipeline + 显式 **Close()**（停 flush loop，
//     排空在途已入队命令再退出）。不像 Rust 能借 Drop 兜底告警。
//
// Rust→Go 映射：tokio mpsc → 带缓冲 channel；flush loop tokio task → goroutine + ctx；
// oneshot → 每命令一个容量 1 结果 channel；CancellationToken → context.Context + done channel。
// ============================================================================

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// MicroBatchCfg 自动微批配置（对照 Rust MicroBatchCfg，Default 同 Rust）。
type MicroBatchCfg struct {
	// Window 合批时间窗：收到首命令后等这么久收集更多（对照 Rust 1ms 时间轮），默认 1ms。
	Window time.Duration
	// MaxBatch 单批最大命令数：达此立即 flush（不等满窗），默认 1000。
	MaxBatch int
	// QueueCapacity 入队队列容量：满 → caller-runs 背压，默认 4096。
	QueueCapacity int
	// MaxCommandBytes 单命令参数字节上限（0=不限）：超限的命令入队即拒绝（字节级背压）。
	// 与 QueueCapacity 联合给出队列字节上界 ≈ QueueCapacity × MaxCommandBytes，防大 value 撑爆内存。
	MaxCommandBytes int
	// MaxBatchBytes 单批参数字节软上限（0=不限）：累计达此立即 flush（即便未满 MaxBatch/窗口），
	// 防单条巨 pipeline。⚠ **软上限**：检查在收下一条之后，故实际批字节最多超出一条命令的字节。
	MaxBatchBytes int
}

// DefaultMicroBatchCfg 返回与 Rust MicroBatchCfg::default 一致的默认配置。
func DefaultMicroBatchCfg() MicroBatchCfg {
	return MicroBatchCfg{
		Window:          1 * time.Millisecond,
		MaxBatch:        1000,
		QueueCapacity:   4096,
		MaxCommandBytes: 0, // 默认不限（opt-in，避免改变既有行为）
		MaxBatchBytes:   0,
	}
}

// estimateCmdBytes 估算命令参数总字节（用于字节级背压；对照 Rust estimate_cmd_bytes）。
// 只对能拿到字节长度的实参累加：[]byte/string 取 len，其余标量记常量 8（与 Rust 对非 Simple 实参
// 记 8 同思路——数值/游标等极小，按常量计）。
func estimateCmdBytes(args []any) int {
	total := 0
	for _, a := range args {
		switch v := a.(type) {
		case string:
			total += len(v)
		case []byte:
			total += len(v)
		default:
			total += 8
		}
	}
	return total
}

// autoPipelineReject 命令准入控制（对照 Rust auto_pipeline_reject，逐字节照搬命令名清单）。
// 阻塞 / Pub-Sub-MONITOR / 全局管理命令 **不进自动微批**——它们会拖住共享后台 flusher 或改变
// 连接语义。返回非空字符串 = 拒绝原因；空字符串 = 放行。命令名大小写无关。
//
// args[0] 是命令名（与 Submit 入参约定一致）。带 BLOCK 的 XREAD/XREADGROUP 单独识别后拒绝。
func autoPipelineReject(args []any) string {
	if len(args) == 0 {
		return "命令无名字"
	}
	name, ok := args[0].(string)
	if !ok {
		// 命令名按约定应为 string；非 string 视为非法。
		return "命令名必须是 string"
	}
	switch strings.ToUpper(name) {
	// 阻塞命令：会拖住当前 batch 直到连接级 timeout 才恢复。
	case "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BLMPOP", "BZPOPMIN", "BZPOPMAX",
		"BZMPOP", "WAIT", "WAITAOF":
		return "阻塞命令不可进 AutoPipeline(会拖住共享 flusher),请走专门 API"
	// Pub/Sub / MONITOR：改变连接语义，不适合普通 pipeline transport。
	case "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE",
		"SUNSUBSCRIBE", "MONITOR":
		return "Pub/Sub/MONITOR 不可进 AutoPipeline(改变连接语义),请走 pubsub API"
	// 全局/管理：cluster 下只落任意单节点，语义不等价「全节点执行」。
	case "SCRIPT", "FUNCTION", "FLUSHALL", "FLUSHDB", "SHUTDOWN", "FAILOVER",
		"SWAPDB", "RESET":
		return "全局/管理命令不可进 AutoPipeline(cluster 下只落任意单节点,语义不等价),请走专门 API"
	// XREAD/XREADGROUP 仅带 BLOCK 时阻塞——扫描后续实参找 BLOCK token。
	case "XREAD", "XREADGROUP":
		for _, a := range args[1:] {
			if s, ok := a.(string); ok && strings.EqualFold(s, "BLOCK") {
				return "XREAD/XREADGROUP BLOCK 阻塞,不可进 AutoPipeline"
			}
		}
		return ""
	default:
		return ""
	}
}

// apJob 是一条提交命令在队列里的载荷：原始命令实参 + 回执通道 + 估算字节。
// 对照 Rust BatchJob = (Cmd, oneshot::Sender)。
type apJob struct {
	args   []any
	result chan apResult // 容量 1：flush goroutine 投递一次结果，提交方收一次
	bytes  int
}

// apResult 单条命令的结果回执（对照 Rust oneshot 传 Result<Value, TicketErr>）。
// val 是 go-redis *redis.Cmd.Result() 的返回值；err 是命令级 / 传输级错误。
type apResult struct {
	val any
	err error
}

// AutoPipeline 自动微批管道：后台 goroutine 把多生产者的命令合批成一条 pipeline 发出。
// 用 NewAutoPipeline 创建，多 goroutine 并发 Submit，Close 收尾。**并发安全**。
type AutoPipeline struct {
	client redis.UniversalClient
	cfg    MicroBatchCfg
	queue  chan apJob // 提交队列（带缓冲 channel，容量 = QueueCapacity）

	// 生命周期（无 Drop → 显式 Close）：
	//   · done：关闭它通知 flush goroutine 停收新命令并进入 drain（对照 Rust CancellationToken）。
	//   · closeOnce：Close 幂等。
	//   · stopped：flush goroutine 退出后关闭，Close 等它表示 drain 完成。
	done      chan struct{}
	stopped   chan struct{}
	closeOnce sync.Once
	// closed 标记是否已 Close（Submit 之后报错用）；用 mutex 保护与 done 关闭的可见性。
	mu     sync.Mutex
	closed bool
}

// NewAutoPipeline 启动后台合批 goroutine（对照 Rust AutoPipeline::start）。
// cfg 为零值时回落到对应默认（Window/MaxBatch/QueueCapacity 必须 >0 才有意义）。
func NewAutoPipeline(client redis.UniversalClient, cfg MicroBatchCfg) *AutoPipeline {
	// 归一化非法/零配置到默认，保证 flush loop 行为正常。
	if cfg.Window <= 0 {
		cfg.Window = 1 * time.Millisecond
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 1000
	}
	if cfg.QueueCapacity <= 0 {
		cfg.QueueCapacity = 4096
	}
	ap := &AutoPipeline{
		client:  client,
		cfg:     cfg,
		queue:   make(chan apJob, cfg.QueueCapacity),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go ap.flushLoop()
	return ap
}

// Submit 提交一条命令，由后台 flush 执行后拿结果（对照 Rust AutoPipeline::execute）。
// args 形如 ("SET", "k", "v")——args[0] 是命令名。返回 go-redis *Cmd.Result() 的值与错误。
//
// 准入 + 字节预检（对照 Rust precheck）：先 autoPipelineReject 校验（阻塞/PubSub/管理拒绝），
// 再 MaxCommandBytes 校验（超限拒绝入队）——两者均返回 KindConfig 错误，fail-fast。
//
// 背压（caller-runs，对照 Rust 满则阻塞的有意改良）：队列有空位则入队等后台合批；队列**满**则
// **调用方自己同步执行该条命令**（client.Do），不堆积、不阻塞。已 Close 后提交直接报
// KindExecutionUnknown（命令未提交）。
func (ap *AutoPipeline) Submit(ctx context.Context, args ...any) (any, error) {
	// ── 准入控制：拒绝清单命令 fail-fast ──
	if reason := autoPipelineReject(args); reason != "" {
		return nil, newErr(KindConfig, "%s", reason)
	}
	// ── 字节级背压：单命令超 MaxCommandBytes 拒绝入队 ──
	b := estimateCmdBytes(args)
	if ap.cfg.MaxCommandBytes > 0 && b > ap.cfg.MaxCommandBytes {
		return nil, newErr(KindConfig,
			"命令参数 %d 字节超 MaxCommandBytes=%d(AutoPipeline 拒绝大 value 入队)",
			b, ap.cfg.MaxCommandBytes)
	}

	// ── 已 Close 检查：停机后不再接收（对照 Rust send 失败 → ExecutionUnknown）──
	ap.mu.Lock()
	if ap.closed {
		ap.mu.Unlock()
		return nil, newErr(KindExecutionUnknown, "自动微批已停机(Close),命令未提交")
	}
	ap.mu.Unlock()

	job := apJob{args: args, result: make(chan apResult, 1), bytes: b}

	// ── 阻塞入队背压（对齐 Rust 有界 mpsc：队列满则阻塞生产者，所有命令始终经同一队列→同一
	//    flusher，严格 FIFO 保序）。不再用 caller-runs 直发——直发会让队列满时的命令绕过队列、
	//    与在途命令乱序执行（破坏"先 freeze 后 incr"这类跨 Submit 顺序依赖）。
	//    阻塞期间仍监听 ctx 取消与停机以免死等。──
	select {
	case ap.queue <- job:
		// 入队成功，继续等结果。
	case <-ctx.Done():
		// 入队前被取消：命令未入队、必未执行。
		return nil, newErr(KindExecutionUnknown, "Submit 入队等待被 ctx 取消,命令未提交")
	case <-ap.stopped:
		return nil, newErr(KindExecutionUnknown, "自动微批已停机,命令未入队")
	}

	// 等后台 flush 投回结果（同时监听 ctx 取消与停机）。
	select {
	case r := <-job.result:
		return r.val, r.err
	case <-ctx.Done():
		// 调用方 ctx 取消：命令可能已被合批发出 → 结果不确定。
		return nil, newErr(KindExecutionUnknown, "Submit 等待结果被 ctx 取消,命令可能已执行")
	case <-ap.stopped:
		// flush goroutine 已退出但本 job 未被处理（极端竞态）：drain 应已覆盖，兜底再收一次。
		select {
		case r := <-job.result:
			return r.val, r.err
		default:
			return nil, newErr(KindExecutionUnknown, "自动微批已停机,本命令结果未回执")
		}
	}
}

// flushLoop 后台合批 goroutine（对照 Rust flush_loop）：
//
//	· 等首命令（或停机）；收到首命令后开**时间窗**计时。
//	· 窗口内继续收集，直到「批满 MaxBatch」/「字节软上限 MaxBatchBytes」/「窗口到」三触发之一 → flush。
//	· 停机（done 关闭）后进入 **drain**：把队列里已入队的命令一并发出，再退出。
func (ap *AutoPipeline) flushLoop() {
	defer close(ap.stopped) // 退出即广播：Close 据此判定 drain 完成
	for {
		// ── 等首命令或停机 ──
		var first apJob
		select {
		case <-ap.done:
			ap.drain() // 停机：排空在途已入队命令
			return
		case j, ok := <-ap.queue:
			if !ok {
				return
			}
			first = j
		}

		// ── 收到首命令：开窗口，攒批 ──
		batch := []apJob{first}
		batchBytes := first.bytes
		timer := time.NewTimer(ap.cfg.Window)

	collect:
		for len(batch) < ap.cfg.MaxBatch &&
			(ap.cfg.MaxBatchBytes == 0 || batchBytes < ap.cfg.MaxBatchBytes) {
			select {
			case j, ok := <-ap.queue:
				if !ok {
					break collect
				}
				batch = append(batch, j)
				batchBytes += j.bytes
			case <-timer.C:
				// 时间窗到：即便未满批/未达字节上限也立即 flush（少量命令也能及时执行）。
				break collect
			case <-ap.done:
				// 停机：先 flush 已攒的这批，再由外层 drain 收尾剩余。
				break collect
			}
		}
		timer.Stop()
		ap.flushBatch(batch)

		// 停机检查：若窗口收集期间收到 done，flush 完本批后转 drain 退出。
		select {
		case <-ap.done:
			ap.drain()
			return
		default:
		}
	}
}

// drain 停机时排空队列里**已入队**的命令（对照 Rust flush_loop 尾部 try_recv 排空）。
// done 之后才到达的 Submit 在入队前已被 closed 拦截 → 报错，不会进队列。这里非阻塞地把
// 队列现存 job 收齐，合批发出（沿用 MaxBatch 分批，避免一次性巨 pipeline）。
func (ap *AutoPipeline) drain() {
	rest := make([]apJob, 0, ap.cfg.MaxBatch)
	for {
		select {
		case j, ok := <-ap.queue:
			if !ok {
				if len(rest) > 0 {
					ap.flushBatch(rest)
				}
				return
			}
			rest = append(rest, j)
			if len(rest) >= ap.cfg.MaxBatch {
				ap.flushBatch(rest)
				rest = rest[:0]
			}
		default:
			// 队列已空：发出残余批后结束。
			if len(rest) > 0 {
				ap.flushBatch(rest)
			}
			return
		}
	}
}

// flushBatch 把一批 job 用**一次 pipeline flush** 执行，结果按提交顺序分发回各 job 的结果通道
// （对照 Rust send_one_pipe + dispatch_jobs 的 standalone 路径：单条 pipeline 保序）。
//
// 结果分发：为每条命令在 pipe 上 Do 出对应 *redis.Cmd（与底层 pipeline 绑定），Exec 后 go-redis
// 已就地填好各 Cmd；逐 Cmd 调 .Result() 取该命令的强类型结果/命令级 error，投回其结果通道。
//
// 失败语义（对照 isTransportFailure / 显式 session）：
//
//	· 传输层失败（连接断/超时）→ 整批所有命令结果统一 KindExecutionUnknown（命令可能已执行）。
//	· 单命令确定性服务端错误（WRONGTYPE/redis.Nil 等）→ 只污染该命令自己的回执，不影响同批其它命令
//	  （由各 Cmd.Result() 各自返回，redis.Nil 等也原样回传给提交方）。
func (ap *AutoPipeline) flushBatch(batch []apJob) {
	if len(batch) == 0 {
		return
	}
	ctx := context.Background()
	pipe := ap.client.Pipeline()
	cmds := make([]*redis.Cmd, len(batch))
	for i, j := range batch {
		// pipe.Do 入队任意命令，返回的 *redis.Cmd 与本段 pipeline 绑定，Exec 后就地填结果。
		cmds[i] = pipe.Do(ctx, j.args...)
	}
	_, execErr := pipe.Exec(ctx)

	// 传输层失败：整批判 Unknown（命令可能已执行，不区分单条）。
	// redis.Nil（如某条 GET 未命中）不算传输失败——属正常单命令结果，下面逐条回传。
	if execErr != nil && isTransportFailure(execErr) {
		unknown := newErr(KindExecutionUnknown,
			"AutoPipeline 批传输失败,整批命令可能已执行: %v", execErr)
		for _, j := range batch {
			ap.deliver(j, apResult{err: unknown})
		}
		return
	}

	// 逐条按提交顺序分发：各 Cmd 已就地填好成功值或自身命令级 error（含 redis.Nil）。
	for i, j := range batch {
		val, err := cmds[i].Result()
		ap.deliver(j, apResult{val: val, err: err})
	}
}

// deliver 把结果投回某 job 的结果通道（容量 1，非阻塞）。提交方放弃接收（如 ctx 取消已返回）
// 时 select-default 丢弃，绝不阻塞 flush goroutine。
func (ap *AutoPipeline) deliver(j apJob, r apResult) {
	select {
	case j.result <- r:
	default:
		// 接收方已离开（ctx 取消 / 停机兜底返回）：结果无人接收，丢弃即可。
	}
}

// Close 停机（对照 Rust shutdown，无 Drop 故显式调用）：停收新命令 + 后台 drain 完已入队命令再返回。
// **幂等**（closeOnce）：多次 Close 安全，重复调用直接等同一 stopped 信号。Close 返回后保证后台
// goroutine 已退出（drain 完成）。之后 Submit 报 KindExecutionUnknown。
func (ap *AutoPipeline) Close() {
	ap.closeOnce.Do(func() {
		ap.mu.Lock()
		ap.closed = true // 先标记：在途 Submit 入队前会被拦下
		ap.mu.Unlock()
		close(ap.done) // 通知 flush goroutine 进入 drain
	})
	<-ap.stopped // 等后台 drain 完成（幂等：并发 Close 都等同一 channel 关闭）
}
