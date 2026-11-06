package nalog

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
)

var (
	ErrLogClosed      = errors.New("log writer admission closed")
	ErrLogFull        = errors.New("log writer capacity exhausted")
	ErrLogRecord      = errors.New("log record exceeds byte limit")
	ErrLogContext     = errors.New("log wait context missing")
	ErrLogWritePanic  = errors.New("log writer panicked")
	ErrLogWriteExited = errors.New("log writer exited without returning")
	ErrLogClosePanic  = errors.New("log close panicked")
	ErrLogCloseExited = errors.New("log close exited without returning")
)

// 默认数量限制涵盖排队及正在写入的完整记录，字节限制不包含格式化临时空间和调用方输入。
const (
	asyncBufSize     = 128_000
	asyncByteLimit   = 64 << 20
	asyncRecordLimit = 1 << 20
)

// FileWriterSnapshot 区分受理、真实写入、拒绝和最终关闭，Accepted = Written + Failed + Pending。
type FileWriterSnapshot struct {
	// WaitingForPredecessor 表示已受理记录仍等待上一代全部文件真实关闭，记录继续占用容量。
	WaitingForPredecessor bool
	Stopped               bool
	Drained               bool
	Pending               int
	PendingBytes          int64
	Capacity              int
	ByteCapacity          int64
	Accepted              uint64
	Written               uint64
	Failed                uint64
	RejectedFull          uint64
	RejectedSize          uint64
	RejectedClosed        uint64
	Err                   error
}

// asyncWriter 在同一准入锁内冻结字节副本与关闭裁决，唯一循环承担磁盘写入和收尾。
type asyncWriter struct {
	mu           sync.Mutex
	ch           chan []byte
	done         chan struct{}
	dst          io.WriteCloser
	maxBytes     int64
	maxRecord    int
	stats        FileWriterSnapshot
	source       string
	admission    EventGate
	writeFault   EventGate
	predecessors []*asyncWriter
}

// newAsyncWriter 业务作用：为文件日志创建默认有界异步写入责任，满载不阻塞业务等待磁盘。
// 参数说明：
// - dst：构造成功且只交给本 writer 关闭的日志文件。
// 返回：未停止的唯一写入循环；宿主必须停止准入并等待真实关闭。
func newAsyncWriter(dst io.WriteCloser) *asyncWriter {
	return newAsyncWriterWithLimits(dst, asyncBufSize, asyncByteLimit, asyncRecordLimit)
}

// newAsyncWriterWithLimits 业务作用：建立固定容量的记录通道，容量同时覆盖排队和实际写入。
// 参数说明：
// - dst：本循环独占的写入和关闭目标。
// - records：最多尚未裁决的记录数，内部装配必须为正。
// - bytes：最多尚未裁决的正文字节数，内部装配必须为正。
// - record：单条正文上限，内部装配必须为正。
// 返回：已启动的写入循环，配置冻结后不允许动态扩大。
func newAsyncWriterWithLimits(dst io.WriteCloser, records int, bytes int64, record int) *asyncWriter {
	return newAsyncWriterAfter(dst, records, bytes, record, nil)
}

// newAsyncWriterAfter 业务作用：在固定队列内受理新记录，将首次实际写入串行排在旧文件全部关闭之后。
// 参数说明：
// - dst：本循环独占的新文件写入及关闭目标。
// - records：排队和实际执行共同使用的记录额度。
// - bytes：全部未裁决记录的字节额度。
// - record：单条记录字节上限。
// - predecessor：上一代文件责任，nil表示无需交接；调用方负责在发布锁外停止它。
// 返回：唯一循环；未受理记录时可直接关闭，受理后不能跳过旧文件真实关闭而提前写入。
func newAsyncWriterAfter(dst io.WriteCloser, records int, bytes int64, record int, predecessor *Guard) *asyncWriter {
	w := &asyncWriter{
		ch:        make(chan []byte, records),
		done:      make(chan struct{}),
		dst:       dst,
		maxBytes:  bytes,
		maxRecord: record,
		source:    "file",
		stats: FileWriterSnapshot{
			Capacity:     records,
			ByteCapacity: bytes,
		},
	}
	if rolling, ok := dst.(*rollingFile); ok {
		w.source = rolling.base
	}
	if predecessor != nil && predecessor.state != nil {
		w.predecessors = append([]*asyncWriter(nil), predecessor.state.writers...)
	}
	go w.run()
	return w
}

// Write 业务作用：原子受理完整日志副本，关闭或过载时明确拒绝且不创建队列外等待责任。
// 参数说明：
// - p：调用期间保持稳定的完整编码记录，成功返回后可复用。
// 返回：成功仅证明已受理；拒绝返回零和稳定错误，磁盘结果由快照与关闭等待观察。
func (w *asyncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// 准入和通道关闭共用锁，禁止已完成排干之后再有发送者把记录留在无人读取的队列。
	if w.stats.Stopped {
		w.stats.RejectedClosed++
		return 0, ErrLogClosed
	}
	if len(p) > w.maxRecord {
		w.stats.RejectedSize++
		return 0, ErrLogRecord
	}
	if w.stats.Pending == cap(w.ch) || int64(len(p)) > w.maxBytes-w.stats.PendingBytes {
		w.stats.RejectedFull++
		return 0, ErrLogFull
	}
	owned := bytes.Clone(p)
	w.stats.Pending++
	w.stats.PendingBytes += int64(len(owned))
	w.stats.Accepted++
	// Pending 包含实际写入，因此通过额度检查后通道必有空间；不在锁内等待磁盘。
	w.ch <- owned
	return len(p), nil
}

// recordFailure 业务作用：在状态锁内保留首个写入原因，避免失败记录形成无界错误链。
// 参数说明：
// - err：实际写入或异常退出原因。
// 返回：无返回值；后续失败仍由计数与限频诊断观察，不扩展错误链。
func (w *asyncWriter) recordFailure(err error) {
	if err == nil || w.stats.Err != nil {
		return
	}
	w.stats.Err = err
}

// run 业务作用：唯一串行处理已受理记录，实际写入返回后才释放记录及字节额度。
// 参数说明: 无。
// 返回：停止后持续排干并关闭文件；异常退出停止准入，不遗失队列和关闭责任。
func (w *asyncWriter) run() {
	returned := false
	defer func() {
		var failure error
		if recover() != nil {
			failure = ErrLogWritePanic
		} else if !returned {
			failure = ErrLogWriteExited
		}
		w.stopAdmission()
		w.mu.Lock()
		w.recordFailure(failure)
		w.mu.Unlock()
		if failure != nil {
			// 文件循环不能递归投递到自身；异常正文不进入独立诊断。
			_ = Diagnostic(LevelError, "nalog", "writer_exit", logFailureReason(failure), slog.String("source", w.source))
		}
		w.finish()
	}()
	for body := range w.ch {
		// 同目录的滚动与清理不能与上一代并行；等待仍占原队列额度，不创建额外转发任务。
		w.awaitPredecessors()
		n, err := w.dst.Write(body)
		if err == nil && n != len(body) {
			err = io.ErrShortWrite
		}
		w.mu.Lock()
		w.stats.Pending--
		w.stats.PendingBytes -= int64(len(body))
		if err == nil {
			w.stats.Written++
		} else {
			w.stats.Failed++
		}
		w.recordFailure(err)
		w.mu.Unlock()
		reportLogCondition(&w.writeFault, "file_write", w.source, LevelError, err)
	}
	returned = true
}

// awaitPredecessors 业务作用：保留新一代首次写入责任，直到全部旧文件的真实关闭及终态诊断结束。
// 参数说明: 无。
// 返回：前代实际退出后解除写入门禁；不以停止请求或调用方等待超时代替真实完成。
func (w *asyncWriter) awaitPredecessors() {
	if len(w.predecessors) == 0 {
		return
	}
	w.mu.Lock()
	w.stats.WaitingForPredecessor = true
	w.mu.Unlock()
	for _, predecessor := range w.predecessors {
		<-predecessor.done
	}
	w.predecessors = nil
	w.mu.Lock()
	w.stats.WaitingForPredecessor = false
	w.mu.Unlock()
}

// finish 业务作用：保留底层关闭真实执行，异常路径也裁决残余记录并发布最终结果。
// 参数说明: 无。
// 返回：只有 Close 实际返回或异常退出后发布 Drained；失败可见且不报告全部记录写入成功。
func (w *asyncWriter) finish() {
	returned := false
	var closeErr error
	defer func() {
		if recover() != nil {
			closeErr = ErrLogClosePanic
		} else if !returned {
			closeErr = ErrLogCloseExited
		}
		if closeErr != nil {
			_ = Diagnostic(LevelError, "nalog", "file_close", logFailureReason(closeErr), slog.String("source", w.source))
		}
		// 异常执行已经退出；丢弃尚未执行的副本并计为失败，不能留下已受理但无 owner 的记录。
		for range w.ch {
		}
		// 无记录的候选也可能持有前代引用；退出时断开它，避免静默代际形成保留链。
		w.predecessors = nil
		w.mu.Lock()
		w.stats.Failed += uint64(w.stats.Pending)
		w.stats.Pending = 0
		w.stats.PendingBytes = 0
		w.stats.WaitingForPredecessor = false
		w.stats.Err = errors.Join(w.stats.Err, closeErr)
		w.stats.Drained = true
		close(w.done)
		w.mu.Unlock()
	}()
	closeErr = w.dst.Close()
	returned = true
}

// stopAdmission 业务作用：永久关闭发送准入，由唯一读取循环继续处理已经接纳的记录。
// 参数说明: 无。
// 返回：幂等关闭通道，不等待；所有生产者在同一把锁下判断，不能向关闭通道发送。
func (w *asyncWriter) stopAdmission() {
	w.mu.Lock()
	if !w.stats.Stopped {
		w.stats.Stopped = true
		close(w.ch)
	}
	w.mu.Unlock()
}

// wait 业务作用：观察文件写入及关闭是否真实完成，不因调用方等待超时丢弃后台责任。
// 参数说明：
// - ctx：当前等待期限，可在超时后再次调用。
// 返回：排干后的首个写入与关闭错误，或当前等待错误；成功只在全部真实收尾且无已知失败时成立。
func (w *asyncWriter) wait(ctx context.Context) error {
	if ctx == nil {
		return ErrLogContext
	}
	select {
	case <-w.done:
		return w.snapshot().Err
	default:
	}
	select {
	case <-w.done:
		return w.snapshot().Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// snapshot 业务作用：提供同一锁下的受理、容量、写入结果和关闭事实。
// 参数说明: 无。
// 返回：值副本；Drained 仅表示责任退出，须同时检查 Err 和 Failed 判断输出是否成功。
func (w *asyncWriter) snapshot() FileWriterSnapshot {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

// Close 业务作用：停止准入并等待同一异步文件责任真实排干。
// 参数说明: 无。
// 返回：已知写入或关闭错误；不将失败记录报告为完整输出。
func (w *asyncWriter) Close() error {
	w.stopAdmission()
	return w.wait(context.Background())
}

var _ io.WriteCloser = (*asyncWriter)(nil)
