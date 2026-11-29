package nadis

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// MicroBatchCfg 限制单个共享 Redis 队列的合批时间、命令数和参数字节。
type MicroBatchCfg struct {
	Window          time.Duration
	MaxBatch        int
	QueueCapacity   int
	MaxCommandBytes int
	// MaxBatchBytes 是软上限。合批累计达到或越过该值后立即发送。
	MaxBatchBytes int
}

// DefaultMicroBatchCfg 业务作用：提供独立自动微批入口的默认等待窗口和有界队列。
// 参数说明：无。
// 返回：默认等待一毫秒并限制条数，两个参数字节额度由调用方设置。
func DefaultMicroBatchCfg() MicroBatchCfg {
	return MicroBatchCfg{
		Window:        time.Millisecond,
		MaxBatch:      1000,
		QueueCapacity: 4096,
	}
}

// AutoPipelineState 是后台任务的本地状态。排干代表回执已处理，单条成功仍由回执判断。
type AutoPipelineState uint8

const (
	AutoPipelineRunning AutoPipelineState = iota
	AutoPipelineDrained
	AutoPipelineFailed
)

// AutoPipelineObservation 描述准入、实际排队、回执和物理批次。本地完成数包含失败回执。
type AutoPipelineObservation struct {
	State         AutoPipelineState
	Accepting     bool
	Queued        int
	QueuedBytes   uint64
	InFlight      int
	Accepted      uint64
	Completed     uint64
	Batches       uint64
	FailedBatches uint64
}

type apJob struct {
	args    []any
	result  chan apResult
	bytes   int
	barrier bool
}

type apResult struct {
	val any
	err error
}

// AutoPipeline 将并发提交的 Redis 命令合批发送。持有者须在释放 Redis 来源前等待任务退出。
type AutoPipeline struct {
	client redis.UniversalClient
	cfg    MicroBatchCfg
	queue  chan apJob
	done   chan struct{}
	exited chan struct{}
	cancel context.CancelFunc
	// 集群命令目录与本批探测标记只由唯一 flusher 读取和更新。
	commandInfo        map[string]*redis.CommandInfo
	commandInfoChecked bool

	mu       sync.Mutex
	data     chan struct{}
	space    chan struct{}
	progress AutoPipelineObservation
}

// NewAutoPipeline 业务作用：保留独立入口的默认配置和可选字节额度，借用给定 Redis 来源启动自动微批。
// 参数说明：
// - client：调用方持有的 Redis 客户端，实际排干以前必须保持可用。
// - cfg：窗口、批次、队列与可选字节额度，非正窗口和条数使用默认值。
// 返回：已运行的微批句柄。调用方负责调用 Close 或 CloseContext。
func NewAutoPipeline(client redis.UniversalClient, cfg MicroBatchCfg) *AutoPipeline {
	defaults := DefaultMicroBatchCfg()
	if cfg.Window <= 0 {
		cfg.Window = defaults.Window
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = defaults.MaxBatch
	}
	if cfg.QueueCapacity <= 0 {
		cfg.QueueCapacity = defaults.QueueCapacity
	}
	return startAutoPipeline(client, cfg)
}

// StartAutoPipeline 业务作用：使用明确的资源边界启动自动微批，供固定来源的宿主接管生命周期。
// 参数说明：
// - client：借用的 Redis 客户端，实际排干以前必须保持可用。
// - cfg：窗口与完整的容量限制，零窗口只合并当前可取的命令。
// 返回：配置有效时启动任务。配置拒绝时不会创建队列或发布任务。
func StartAutoPipeline(client redis.UniversalClient, cfg MicroBatchCfg) (*AutoPipeline, error) {
	if client == nil || cfg.Window < 0 || cfg.Window > time.Hour*24*365 ||
		cfg.MaxBatch < 1 || cfg.MaxBatch > 65536 || cfg.QueueCapacity < 1 || cfg.QueueCapacity > 65536 ||
		cfg.MaxCommandBytes < 1 || cfg.MaxCommandBytes > 16<<20 ||
		cfg.MaxBatchBytes < 1 || cfg.MaxBatchBytes > 64<<20 {
		return nil, newErr(KindConfig, "微批的 Redis 来源、等待窗口或容量无效")
	}
	return startAutoPipeline(client, cfg), nil
}

// startAutoPipeline 业务作用：为确定的 Redis 来源建立唯一合批与退出责任。
// 参数说明：
// - client：后台任务持有的 Redis 来源。
// - cfg：已准备完成的微批配置。
// 返回：已交给后台任务的共享句柄，任务终态通过 Wait 取得。
func startAutoPipeline(client redis.UniversalClient, cfg MicroBatchCfg) *AutoPipeline {
	ctx, cancel := context.WithCancel(context.Background())
	ap := &AutoPipeline{
		client: client,
		cfg:    cfg,
		queue:  make(chan apJob, cfg.QueueCapacity),
		done:   make(chan struct{}),
		exited: make(chan struct{}),
		cancel: cancel,
		data:   make(chan struct{}),
		space:  make(chan struct{}),
		progress: AutoPipelineObservation{
			State:     AutoPipelineRunning,
			Accepting: true,
		},
	}
	go ap.flushLoop(ctx)
	return ap
}

// Submit 业务作用：兼容原有提交并等待单条回执的调用入口。
// 参数说明：
// - ctx：限制调用方的接纳和回执等待。
// - args：完整 Redis 命令，首个参数须为命令名。
// 返回：成功返回原单条 Redis 回执；为兼容旧调用，停止或取消引起的未接纳使用原有未知错误。
func (ap *AutoPipeline) Submit(ctx context.Context, args ...any) (any, error) {
	val, err := ap.execute(ctx, false, args)
	var failure *NedisError
	if errors.As(err, &failure) && failure.Kind == KindNotExecuted {
		return nil, &NedisError{
			Kind:    KindExecutionUnknown,
			Msg:     failure.Msg,
			Wrapped: failure.Wrapped,
		}
	}
	return val, err
}

// Execute 业务作用：接纳一条命令并等待独立回执，精确区分接纳前取消与接纳后的未知。
// 参数说明：
// - ctx：限制接纳及调用者等待，成功移交后后台继续承担命令责任。
// - args：完整 Redis 命令，首个参数须为命令名。
// 返回：单条命令的 Redis 结果、配置拒绝、确定未执行或结果未知。
func (ap *AutoPipeline) Execute(ctx context.Context, args ...any) (any, error) {
	return ap.execute(ctx, false, args)
}

// Enqueue 业务作用：仅把命令交给微批队列，供允许放弃逐命令回执的调用方使用。
// 参数说明：
// - ctx：限制等待容量的时间。
// - args：完整 Redis 命令，首个参数须为命令名。
// 返回：成功只表示已经接纳，远端返回及逐命令失败不会交给调用者。
func (ap *AutoPipeline) Enqueue(ctx context.Context, args ...any) error {
	return ap.accept(ctx, args, nil, false)
}

// Barrier 业务作用：等待此前接纳的命令经过后台处理，再独立发送顺序屏障。
// 参数说明：
// - ctx：限制屏障的接纳与回执等待。
// 返回：本次 PING 的结果，先前各命令的实际结果仍由各自回执决定。
func (ap *AutoPipeline) Barrier(ctx context.Context) error {
	_, err := ap.execute(ctx, true, []any{"PING"})
	return err
}

// execute 业务作用：在独立回执与调用方等待结束之间保留已接纳责任。
// 参数说明：
// - ctx：接纳及回执观察的期限。
// - barrier：要求在此前命令都完成处理后单独发送。
// - args：待接纳的完整命令。
// 返回：优先选择已经产生的回执；接纳后尚无回执时取消等待返回未知。
func (ap *AutoPipeline) execute(ctx context.Context, barrier bool, args []any) (any, error) {
	result := make(chan apResult, 1)
	if err := ap.accept(ctx, args, result, barrier); err != nil {
		return nil, err
	}
	select {
	case reply := <-result:
		return reply.val, reply.err
	case <-ctx.Done():
		select {
		case reply := <-result:
			return reply.val, reply.err
		default:
			return nil, &NedisError{
				Kind:    KindExecutionUnknown,
				Msg:     "微批已接纳命令，等待回执结束",
				Wrapped: ctx.Err(),
			}
		}
	}
}

// accept 业务作用：冻结命令，并在线程安全的准入点移交队列责任。
// 参数说明：
// - ctx：调用者接纳期限。
// - args：调用者交付的原命令。
// - result：供逐条回执使用的单槽频道，可为空。
// - barrier：是否需要单独发送以建立顺序屏障。
// 返回：进入队列时成功；配置错误、已关闭、容量等待取消均发生在接纳前。
func (ap *AutoPipeline) accept(ctx context.Context, args []any, result chan apResult, barrier bool) error {
	select {
	case <-ap.done:
		return newErr(KindNotExecuted, "微批准入已关闭")
	default:
	}
	frozen, size, err := freezeAutoPipelineArgs(args, ap.cfg.MaxCommandBytes)
	if err != nil {
		return err
	}
	if _, clustered := ap.client.(*redis.ClusterClient); clustered && len(frozen) == 1 &&
		strings.EqualFold(frozen[0].(string), "PING") {
		barrier = true
	}
	job := apJob{
		args:    frozen,
		result:  result,
		bytes:   size,
		barrier: barrier,
	}
	for {
		ap.mu.Lock()
		// 与关闭共用短锁复验，确保排干完成后不会出现迟到的移交。
		if !ap.progress.Accepting {
			ap.mu.Unlock()
			return newErr(KindNotExecuted, "微批准入已关闭")
		}
		if err := ctx.Err(); err != nil {
			ap.mu.Unlock()
			return &NedisError{
				Kind:    KindNotExecuted,
				Msg:     "微批命令未接纳",
				Wrapped: err,
			}
		}
		if len(ap.queue) < cap(ap.queue) {
			ap.queue <- job
			ap.progress.Accepted++
			ap.progress.Queued++
			ap.progress.QueuedBytes += uint64(size)
			close(ap.data)
			ap.data = make(chan struct{})
			ap.mu.Unlock()
			return nil
		}
		space := ap.space
		ap.mu.Unlock()
		select {
		case <-space:
		case <-ap.done:
		case <-ctx.Done():
		}
	}
}

// Observation 业务作用：取得同一时刻的本地队列和后台退出证据。
// 参数说明：无。
// 返回：瞬时状态；完成计数涵盖逐条错误和未知回执。
func (ap *AutoPipeline) Observation() AutoPipelineObservation {
	ap.mu.Lock()
	defer ap.mu.Unlock()
	return ap.progress
}

// WithRunning 业务作用：在唯一后台责任仍有效时串行化宿主的同步接流动作。
// 参数说明：
// - publish：短小、不阻塞且不重入当前微批的同步发布动作。
// 返回：存在有效且开放的后台任务时执行并返回其错误；其它状态拒绝发布。
func (ap *AutoPipeline) WithRunning(publish func() error) error {
	ap.mu.Lock()
	defer ap.mu.Unlock()
	// 开放必须和撤销在同一把锁下裁决，否则宿主可能发布已经关闭的队列。
	if !ap.progress.Accepting || ap.progress.State != AutoPipelineRunning {
		return newErr(KindNotExecuted, "微批任务无法接纳命令")
	}
	return publish()
}

// BeginShutdown 业务作用：永久关闭新命令准入并通知后台立即排干。
// 参数说明：无。
// 返回：新命令已无法接纳，已入队责任由原任务继续处理。
func (ap *AutoPipeline) BeginShutdown() {
	ap.mu.Lock()
	defer ap.mu.Unlock()
	if ap.progress.Accepting {
		// 先收口再唤醒生产者和 flusher，待处理队列始终只有原任务持有。
		ap.progress.Accepting = false
		close(ap.done)
	}
}

// Abort 业务作用：关闭准入并取消后台正在使用的 Redis 传输上下文。
// 参数说明：无。
// 返回：已请求停止。原传输可能尚未退出，仍须通过 Wait 读取终态。
func (ap *AutoPipeline) Abort() {
	ap.BeginShutdown()
	ap.cancel()
}

// Wait 业务作用：观测唯一后台任务的实际完成，观察者提前结束不移交退出责任。
// 参数说明：
// - ctx：限制当前观察者的等待期限。
// 返回：排干正常时为 nil；任务异常或观察期限到达时报告错误。
func (ap *AutoPipeline) Wait(ctx context.Context) error {
	select {
	case <-ap.exited:
	case <-ctx.Done():
		select {
		case <-ap.exited:
		default:
			return ctx.Err()
		}
	}
	if ap.Observation().State == AutoPipelineFailed {
		return newErr(KindExecutionUnknown, "微批任务异常退出")
	}
	return nil
}

// CloseContext 业务作用：开始排干并以给定期限等待原后台任务退出。
// 参数说明：
// - ctx：本次等待期限，超时后可继续等待同一个任务。
// 返回：任务正常排干、异常退出或等待期限到达。
func (ap *AutoPipeline) CloseContext(ctx context.Context) error {
	ap.BeginShutdown()
	return ap.Wait(ctx)
}

// Close 业务作用：保留独立入口的同步关闭，直到原微批真正退出。
// 参数说明：无。
// 返回：退出后返回。需要检查异常终态的调用方使用 CloseContext。
func (ap *AutoPipeline) Close() {
	_ = ap.CloseContext(context.Background())
}
