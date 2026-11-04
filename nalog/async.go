package nalog

import (
	"io"
	"sync"
)

// ────────────────────────────────────────────────────────────────────────────
// 后台非阻塞刷盘（对照 Rust tracing-appender non_blocking + WorkerGuard）
// ────────────────────────────────────────────────────────────────────────────
// Rust 用 tracing-appender 的单一后台线程独占写入底层文件，前台只把字节丢进队列，
// 返回的 WorkerGuard drop 时 flush + join 线程。
// Go 这里自建：一个带缓冲 channel + 一个 goroutine 独占调用底层 writer（rollingFile）。
// 这样保证 rollingFile.Write 只被单 goroutine 调用（与 Rust 一样无需在 rollingFile 内加锁），
// 同时前台日志调用不阻塞在磁盘 IO 上。
//
// 关键：必须返回一个 Guard（见 nlog.go），其 Close() 关闭 channel 并等 goroutine flush 完底层文件，
// 否则进程退出时缓冲里的日志会丢失（对照 Rust WorkerGuard drop 语义）。

// asyncWriter 是包了一层异步队列的 io.Writer。
type asyncWriter struct {
	ch     chan []byte
	done   chan struct{} // goroutine 退出信号
	dst    *rollingFile  // 底层滚动文件，仅 worker goroutine 触碰
	once   sync.Once
	closed chan struct{} // 标记已 Close，Write 不再投递
}

// asyncBufSize 队列容量。满了时 Write 退化为阻塞投递（保证不丢日志，代价是偶发背压），
// 这与 tracing-appender 默认的有损/无损模式取舍不同——这里选不丢日志（对照本仓库重视落库完整性）。
const asyncBufSize = 8192

// newAsyncWriter 启动后台 worker goroutine，独占写 dst。
func newAsyncWriter(dst *rollingFile) *asyncWriter {
	w := &asyncWriter{
		ch:     make(chan []byte, asyncBufSize),
		done:   make(chan struct{}),
		dst:    dst,
		closed: make(chan struct{}),
	}
	go w.run()
	return w
}

func (w *asyncWriter) run() {
	defer close(w.done)
	for {
		select {
		case buf := <-w.ch:
			_, _ = w.dst.Write(buf)
		case <-w.closed:
			// 收到关闭信号：把队列里剩余的字节 drain 完再退出（对照 WorkerGuard drop 时 flush 缓冲，不丢日志）。
			for {
				select {
				case buf := <-w.ch:
					_, _ = w.dst.Write(buf)
				default:
					_ = w.dst.Close()
					return
				}
			}
		}
	}
}

// Write 把字节投递到队列（复制一份，因为调用方的 buffer 可能被复用）。对照 non_blocking 的入队。
//
// 注意：这里**不 close(w.ch)**——若 Close 关闭了 w.ch，而 Write 正好在 `w.ch <- cp` 上，select
// 可能选中向已关闭 channel 发送而 panic。改为只 close 一个独立的 w.closed 信号；Write 见 closed 即丢弃，
// worker 见 closed 即 drain 剩余后退出，从而避免 send-on-closed-channel 竞态。
func (w *asyncWriter) Write(p []byte) (int, error) {
	select {
	case <-w.closed:
		// 已关闭：直接丢弃（对照 writer 槽被清空后该 guard 不再接收新日志）。
		return len(p), nil
	default:
	}
	cp := make([]byte, len(p))
	copy(cp, p)
	select {
	case <-w.closed:
		return len(p), nil
	case w.ch <- cp:
		return len(p), nil
	}
}

// Close 发出关闭信号并等 worker drain + flush 完底层文件。对照 WorkerGuard drop。
// 幂等（多次 Close 安全）。
func (w *asyncWriter) Close() error {
	w.once.Do(func() {
		close(w.closed)
	})
	<-w.done
	return nil
}

// 编译期断言：asyncWriter 实现 io.WriteCloser。
var _ io.WriteCloser = (*asyncWriter)(nil)
