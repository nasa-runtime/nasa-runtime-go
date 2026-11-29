package natelemetry

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

const (
	DefaultSpanQueueCapacity = 2048
	MaxSpanQueueCapacity     = 1_000_000
	MaxPendingSpanTextBytes  = 64 << 20
	spanBatchSize            = 128
	spanFlushInterval        = 200 * time.Millisecond
)

var (
	ErrSpanExporterInvalid = errors.New("natelemetry: invalid span exporter declaration")
	ErrSpanSinkExited      = errors.New("natelemetry: span sink exited abnormally")
)

// SpanSink 业务作用：同步提交本轮完整跨度，持有批次直到实际网络和派生工作退出。
// 参数说明：
// - ctx：导出任务的原取消范围，停止接纳后仍可用于正常尾批。显式 Abort 会取消。
// - batch：当前只读批次，回调返回后不可继续使用。需要异步处理时必须在返回前等到真实结果。
// 返回：批次完整确认后返回 nil。其它结果按未确认批次计入丢弃，不创建重试。
type SpanSink func(ctx context.Context, batch []SpanRecord) error

// SpanExporterConfig 冻结一个导出责任域的队列容量、根采样和实际提交入口。
type SpanExporterConfig struct {
	QueueCapacity   int
	RootSampleRatio float64
	Sink            SpanSink
}

// SpanExporterSnapshot 汇总已经接纳的真实未决工作及累计确认、丢弃数量。
type SpanExporterSnapshot struct {
	AdmissionStopped bool
	Closed           bool
	Pending          uint64
	PendingTextBytes int
	Exported         uint64
	Dropped          uint64
}

// SpanExporter 拥有唯一队列、真实导出任务及停机责任。记录侧通过 Recorder 借用。
type SpanExporter struct {
	state *spanExporterState
}

type spanExporterState struct {
	rootSampleRatio float64
	sink            SpanSink
	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	mu              sync.Mutex
	queue           chan *queuedSpan
	snapshot        SpanExporterSnapshot
	terminal        error
}

type queuedSpan struct {
	record SpanRecord
	bytes  int
}

// StartSpanExporter 业务作用：建立独立有界导出队列及唯一批处理任务，不让业务线程等待外部提交。
// 参数说明：
// - config：正队列容量、0 到 1 的有限根采样率，以及完整同步提交批次的 Sink。
// 返回：持有停止、排干及真实计数的宿主句柄。只有排入跨度后才调用 Sink。
func StartSpanExporter(config SpanExporterConfig) (*SpanExporter, error) {
	if config.QueueCapacity < 1 || config.QueueCapacity > MaxSpanQueueCapacity || config.Sink == nil ||
		math.IsNaN(config.RootSampleRatio) || config.RootSampleRatio < 0 || config.RootSampleRatio > 1 {
		return nil, ErrSpanExporterInvalid
	}
	ctx, cancel := context.WithCancel(context.Background())
	queue := make(chan *queuedSpan, config.QueueCapacity)
	state := &spanExporterState{
		rootSampleRatio: config.RootSampleRatio,
		sink:            config.Sink,
		ctx:             ctx,
		cancel:          cancel,
		done:            make(chan struct{}),
		queue:           queue,
	}
	go state.run(queue)
	return &SpanExporter{state: state}, nil
}

// Recorder 业务作用：从真实导出责任域借出只写记录及根采样入口。
// 参数说明: 无。
// 返回：同一队列的可复制记录器。空导出句柄返回空记录器。
func (e *SpanExporter) Recorder() SpanRecorder {
	if e == nil {
		return SpanRecorder{}
	}
	return SpanRecorder{state: e.state}
}

// Snapshot 业务作用：读取同一控制时刻的入队、确认、丢弃及实际退出状态。
// 参数说明: 无。
// 返回：独立摘要，含已移交给 Sink 且仍在途的记录。空句柄返回零值。
func (e *SpanExporter) Snapshot() SpanExporterSnapshot {
	if e == nil || e.state == nil {
		return SpanExporterSnapshot{}
	}
	s := e.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshot
}

// StopAdmission 业务作用：同步撤销新跨度的入队权限，允许原任务继续排干全部已经接纳的记录。
// 参数说明: 无。
// 返回：停止新入队后返回，不等待或取消实际的 Sink。
func (e *SpanExporter) StopAdmission() {
	if e == nil || e.state == nil {
		return
	}
	s := e.state
	s.mu.Lock()
	s.stopAdmission()
	s.mu.Unlock()
}

// stopAdmission 业务作用：在原控制锁内把关闭生产资格线性化到队列终止之前，避免并发写入关闭的管道。
// 参数说明: 无。
// 返回：队列停止接纳，已有项目继续归原消费者，重复调用无外部副作用。
func (s *spanExporterState) stopAdmission() {
	if !s.snapshot.AdmissionStopped {
		// 先撤销生产者资格再结束入站流，已经持有队列项目的消费者仍有尾批责任。
		s.snapshot.AdmissionStopped = true
		close(s.queue)
	}
}

// Abort 业务作用：请求中断未确认导出并撤销新增入队，保留正在执行的 Sink 直到它真实退出。
// 参数说明: 无。
// 返回：取消已传递。是否真实退出仍由 Wait 确认，不能由请求取消代替。
func (e *SpanExporter) Abort() {
	if e == nil || e.state == nil {
		return
	}
	e.state.cancel()
	e.StopAdmission()
}

// Close 业务作用：先停止接纳，再等待原消费者送完尾批及真实退出。
// 参数说明：
// - ctx：本次等待预算，供独立观察者控制等待，不用来截断外部副作用。
// 返回：实际结束时返回终态。等待超时仍保有原排干责任，可再次观察。
func (e *SpanExporter) Close(ctx context.Context) error {
	if ctx == nil || e == nil || e.state == nil {
		return ErrSpanExporterInvalid
	}
	e.StopAdmission()
	return e.Wait(ctx)
}

// Wait 业务作用：跟踪唯一导出任务的实际返回，避免取消调用方误释放 Sink 依赖。
// 参数说明：
// - ctx：本次独立等待范围。
// 返回：正常排干返回 nil，意外退出提供固定错误，预算结束且任务仍在途时返回原等待错误。
func (e *SpanExporter) Wait(ctx context.Context) error {
	if ctx == nil || e == nil || e.state == nil {
		return ErrSpanExporterInvalid
	}
	s := e.state
	select {
	case <-s.done:
		return s.terminal
	case <-ctx.Done():
		// 等待预算与真实退出同时发生时，以已可观察的实际终态为准。
		select {
		case <-s.done:
			return s.terminal
		default:
			return ctx.Err()
		}
	}
}

// enqueue 业务作用：在不等待消费者的条件下裁决同一次跨度的完整非阻塞入队。
// 参数说明：
// - record：已冻结且受单条容量约束的跨度。
// - bytes：与原记录一致的文字总字节数。
// 返回：采样、关闭、容量或入队结局，接纳才新增真实未决工作。
func (s *spanExporterState) enqueue(record SpanRecord, bytes int) SpanExportOutcome {
	if !record.Context.Sampled() {
		return SpanDroppedUnsampled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapshot.AdmissionStopped {
		s.snapshot.Dropped = sumSpanCount(s.snapshot.Dropped, 1)
		return SpanDroppedClosed
	}
	if bytes <= MaxPendingSpanTextBytes-s.snapshot.PendingTextBytes {
		select {
		case s.queue <- &queuedSpan{
			record: record,
			bytes:  bytes,
		}:
			// 记账与消费者结算共用控制锁，批次不能在未决量登记之前被报告确认。
			s.snapshot.Pending++
			s.snapshot.PendingTextBytes += bytes
			return SpanEnqueued
		default:
		}
	}
	s.snapshot.Dropped = sumSpanCount(s.snapshot.Dropped, 1)
	return SpanDroppedQueueFull
}

// run 业务作用：由唯一同步消费任务按固定数量、独立周期和尾批依次提交跨度。
// 参数说明：
// - queue：尚未关闭的原入队流，其关闭表示停止新增并执行尾批。
// 返回：所有真实的 Sink 责任结束后发布终态。异常退出关闭准入并结算全部存量。
func (s *spanExporterState) run(queue <-chan *queuedSpan) {
	normal := false
	defer close(s.done)
	defer func() {
		_ = recover()
		s.finishWorker(normal)
	}()
	ticker := time.NewTicker(spanFlushInterval)
	defer ticker.Stop()
	batch := make([]*queuedSpan, 0, spanBatchSize)
	for s.ctx.Err() == nil {
		select {
		case <-s.ctx.Done():
			normal = true
			return
		case span, open := <-queue:
			if !open {
				// 确认原生产者已封口后才送尾批，未退出的外部提交仍包含在终态等待中。
				s.ship(batch)
				normal = true
				return
			}
			batch = append(batch, span)
			if len(batch) == spanBatchSize {
				s.ship(batch)
				clear(batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			s.ship(batch)
			clear(batch)
			batch = batch[:0]
		}
	}
	normal = true
}

// ship 业务作用：在不持队列锁时交付一次完整批次，以真实返回结算确认或丢弃。
// 参数说明：
// - batch：原消费者独占且不超过固定条数的批次。
// 返回：单批只提交一次。取消后不开始新的批次，剩余记录由任务终态统一结算。
func (s *spanExporterState) ship(batch []*queuedSpan) {
	if len(batch) == 0 || s.ctx.Err() != nil {
		return
	}
	records := make([]SpanRecord, len(batch))
	var bytes int
	for index, span := range batch {
		records[index] = span.record
		bytes += span.bytes
	}
	err := s.sink(s.ctx, records)
	s.mu.Lock()
	defer s.mu.Unlock()
	count := uint64(len(batch))
	// 真实提交退出后才归还未决责任，超时观察者不能把任务提前记为完成。
	s.snapshot.Pending -= count
	s.snapshot.PendingTextBytes -= bytes
	if err == nil {
		s.snapshot.Exported = sumSpanCount(s.snapshot.Exported, count)
	} else {
		s.snapshot.Dropped = sumSpanCount(s.snapshot.Dropped, count)
	}
}

// finishWorker 业务作用：在原 Sink 栈已退回后撤销队列并结算所有未获得回执的剩余责任。
// 参数说明：
// - normal：任务沿尾批或显式取消路径退出时为真。
// 返回：真实关闭状态以及稳定的异常类别，由完成通道在该函数退出后交付。
func (s *spanExporterState) finishWorker(normal bool) {
	s.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	// 关闭状态先于释放队列引用，旧 recorder 只能看到拒绝，不能向后来生命周期写入。
	s.stopAdmission()
	s.snapshot.Dropped = sumSpanCount(s.snapshot.Dropped, s.snapshot.Pending)
	s.snapshot.Pending = 0
	s.snapshot.PendingTextBytes = 0
	s.snapshot.Closed = true
	s.queue = nil
	if !normal {
		s.terminal = ErrSpanSinkExited
	}
}

// sumSpanCount 业务作用：保护长寿命导出器的累计计数不会因溢出回到更小的值。
// 参数说明：
// - total：先前的原累计值。
// - count：本次实际确认或丢弃的数量。
// 返回：按无符号计数上限饱和的实际累计。
func sumSpanCount(total, count uint64) uint64 {
	if count > math.MaxUint64-total {
		return math.MaxUint64
	}
	return total + count
}
