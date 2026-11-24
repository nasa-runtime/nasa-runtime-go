package nagrpc

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultStreamIdleTimeout = 5 * time.Minute

type streamIdleWindow struct {
	ctx         context.Context
	terminate   context.CancelCauseFunc
	timeout     time.Duration
	mu          sync.Mutex
	timer       *time.Timer
	progressDue time.Time
	receiveDue  time.Time
	sendDue     time.Time
	stopped     bool
}

type streamDeadlineContext struct {
	context.Context
}

// Err 业务作用：把真实空闲期限交给只读 Context.Err 的 grpc-go I/O 层。
// 参数说明: 无。
// 返回：实际空闲到期使用 context.DeadlineExceeded；发起方取消或其它原因保留原上下文错误。
func (ctx streamDeadlineContext) Err() error {
	err := ctx.Context.Err()
	if err == context.Canceled && status.Code(context.Cause(ctx.Context)) == codes.DeadlineExceeded {
		// 底层 RecvMsg 和 SendMsg 会直接发布终态，需在它们观察取消时同时提供正确的期限分类。
		return context.DeadlineExceeded
	}
	return err
}

// newStreamIdleWindow 业务作用：从原流取得准入时开始计量完整消息的实际进展。
// 参数说明：
// - ctx：原流已经包含绝对期限的上下文。
// - terminate：有首个原因保护的原流取消入口。
// - timeout：没有完整消息进展的最长间隔。
// 返回：已经开始计时的受管窗口，等待双向 I/O 或终态通知。
func newStreamIdleWindow(ctx context.Context, terminate context.CancelCauseFunc, timeout time.Duration) *streamIdleWindow {
	window := &streamIdleWindow{
		ctx:         ctx,
		terminate:   terminate,
		timeout:     timeout,
		progressDue: time.Now().Add(timeout),
	}
	window.mu.Lock()
	window.timer = time.AfterFunc(timeout, window.onTimer)
	window.mu.Unlock()
	return window
}

// begin 业务作用：为即将进行的读或写保留独立的等待边界，另一方向不能刷新此边界。
// 参数说明：
// - receive：本次传输是否接收一条消息。
// 返回：期限内开始一次完整消息的 I/O，已经失去资格时交付确定的取消状态。
func (w *streamIdleWindow) begin(receive bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	if err := w.checkLocked(now); err != nil {
		return err
	}
	due := now.Add(w.timeout)
	if receive {
		w.receiveDue = due
	} else {
		w.sendDue = due
	}
	w.scheduleLocked(now)
	return nil
}

// end 业务作用：结束一次实际 I/O 等待，并只在完整有效消息交付后推进流的空闲窗口。
// 参数说明：
// - receive：刚结束的操作是否从原流接收。
// - progress：传输并经过预算校验的完整业务消息是否成功交付。
// - aggregating：客户端流已读到 EOF 且正在按绝对期限聚合最终结果。
// 返回：记录允许的进展，或者保留已经到期、取消或超限的原状态。
func (w *streamIdleWindow) end(receive, progress, aggregating bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	// 定时回调可能尚未执行。完整消息也必须在当前窗口到期前才能刷新下一次期限。
	if err := w.checkLocked(now); err != nil {
		return err
	}
	if receive {
		w.receiveDue = time.Time{}
	} else {
		w.sendDue = time.Time{}
	}
	if aggregating {
		w.progressDue = time.Time{}
	} else if progress && !w.progressDue.IsZero() {
		w.progressDue = now.Add(w.timeout)
	}
	w.scheduleLocked(now)
	return nil
}

// checkLocked 业务作用：在同一锁内检查当前流的绝对期限、业务预算和最早空闲期限。
// 参数说明：
// - now：当前单调时刻。
// 返回：允许继续时返回 nil。到期先终止原流，保留先发生的取消原因。
func (w *streamIdleWindow) checkLocked(now time.Time) error {
	if err := callContextError(w.ctx); err != nil {
		return err
	}
	if w.stopped {
		return status.Error(codes.Canceled, "gRPC stream ended")
	}
	due := w.nextLocked()
	if due.IsZero() || now.Before(due) {
		return nil
	}
	err := status.Error(codes.DeadlineExceeded, "gRPC stream idle timeout exceeded")
	w.terminate(err)
	return err
}

// scheduleLocked 业务作用：复用原流的定时器等待当前最早仍然有效的空闲边界。
// 参数说明：
// - now：当前单调时刻。
// 返回：存在活动窗口时安排下一次检查，否则暂时撤销空闲计时。
func (w *streamIdleWindow) scheduleLocked(now time.Time) {
	due := w.nextLocked()
	if due.IsZero() {
		w.timer.Stop()
		return
	}
	w.timer.Reset(due.Sub(now))
}

// nextLocked 业务作用：综合流的整体进展和两个已经开始的独立 I/O 等待。
// 参数说明: 无。
// 返回：最早的活动期限，没有剩余空闲责任时返回零时刻。
func (w *streamIdleWindow) nextLocked() time.Time {
	earliest := w.progressDue
	for _, due := range [2]time.Time{w.receiveDue, w.sendDue} {
		if !due.IsZero() && (earliest.IsZero() || due.Before(earliest)) {
			earliest = due
		}
	}
	return earliest
}

// onTimer 业务作用：处理本流自己的到期通知并核对是否已有真实进展。
// 参数说明: 无。
// 返回：只有当前到期才结束原流，已刷新窗口继续使用同一个计时器。
func (w *streamIdleWindow) onTimer() {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	if err := w.checkLocked(now); err == nil {
		w.scheduleLocked(now)
	}
}

// stop 业务作用：真实退役时关闭空闲时钟，并隔离已经调度的迟到回调。
// 参数说明: 无。
// 返回：原流不再接受新的计时，不产生新的取消原因。
func (w *streamIdleWindow) stop() {
	w.mu.Lock()
	w.stopped = true
	w.timer.Stop()
	w.mu.Unlock()
}
