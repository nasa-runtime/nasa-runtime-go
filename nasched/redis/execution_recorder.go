package redis

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"

	client "github.com/redis/go-redis/v9"

	"nasa/nalog"
	"nasa/nasched"
)

const (
	defaultRunLogMaxLen = 10_000
	defaultRunLogQueue  = 8192
	maxRunLogQueue      = 65_536
	maxRunLogEventBytes = 8 << 10
	maxRunLogQueueBytes = 64 << 20
)

var ErrExecutionRecorder = errors.New("nasched/redis: invalid execution recorder")

// ExecutionRecorderOptions 控制原 Stream 保留目标和本地等待容量。
type ExecutionRecorderOptions struct {
	MaxLen        int64 // 近似裁剪目标，零值使用 10000。
	QueueCapacity int   // 等待写入的事件数，零值使用 8192。
}

// ExecutionRecorderSnapshot 观察本地排干与 Redis 写入结局。
type ExecutionRecorderSnapshot struct {
	AdmissionStopped bool
	Closed           bool
	Pending          int
	PendingTextBytes int
	Written          uint64
	Dropped          uint64
	WriteFailures    uint64
	TrimFailures     uint64
}

// ExecutionRecorder 独占有界队列及后台 Stream 写入工作，借用宿主已有的 Redis 客户端。
type ExecutionRecorder struct {
	state *executionRecorderState
}

type executionRecorderState struct {
	commands client.Cmdable
	key      string
	maxLen   int64
	queue    chan runLogEvent
	done     chan struct{}
	logger   *slog.Logger
	writeLog nalog.EventGate
	trimLog  nalog.EventGate
	mu       sync.Mutex
	snapshot ExecutionRecorderSnapshot
}

// NewExecutionRecorder 业务作用：创建单一后台写入责任，为业务提供同步且有界的记录入口。
// 参数说明：
// - commands：宿主保持活动并负责关闭的原 Redis 命令入口。
// - key：用于运行事件的确切 Stream 键。
// - options：近似裁剪目标和本地队列容量。
// 返回：可开始记录的 owner；非法选项拒绝，构造过程不读写 Redis。
func NewExecutionRecorder(commands client.Cmdable, key string, options ExecutionRecorderOptions) (*ExecutionRecorder, error) {
	if !validCommands(commands) || options.MaxLen < 0 || options.QueueCapacity < 0 || options.QueueCapacity > maxRunLogQueue {
		return nil, ErrExecutionRecorder
	}
	if options.MaxLen == 0 {
		options.MaxLen = defaultRunLogMaxLen
	}
	if options.QueueCapacity == 0 {
		options.QueueCapacity = defaultRunLogQueue
	}
	state := &executionRecorderState{
		commands: commands,
		key:      key,
		maxLen:   options.MaxLen,
		queue:    make(chan runLogEvent, options.QueueCapacity),
		done:     make(chan struct{}),
		logger:   nalog.For("nasched").With("runtime", "redis-execution-recorder"),
	}
	go state.run()
	return &ExecutionRecorder{state: state}, nil
}

// Record 业务作用：把合法运行阶段交付给有界本地队列，不在调度正文调用栈执行 Redis 请求。
// 参数说明：
// - event：原调度的开始、结束或跳过事实。
// 返回：无返回值。容量不足、事件超限或队列已关闭时计为丢弃；进入队列不代表已经持久化。
func (r *ExecutionRecorder) Record(event nasched.RunEvent) {
	if r == nil || r.state == nil {
		return
	}
	record, valid := encodeRunLogEvent(event)
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if !valid || state.snapshot.AdmissionStopped || len(state.queue) == cap(state.queue) ||
		record.textBytes > maxRunLogQueueBytes-state.snapshot.PendingTextBytes {
		incrementRunLogCount(&state.snapshot.Dropped)
		return
	}
	// 只复制已经取得额度的文字，避免队列从短值引用宿主的无关大字段。
	record.task = strings.Clone(record.task)
	record.id = strings.Clone(record.id)
	record.node = strings.Clone(record.node)
	state.snapshot.Pending++
	state.snapshot.PendingTextBytes += record.textBytes
	state.queue <- record
}

// StopAdmission 业务作用：固定已接纳队列，阻止关闭过程中无限追加。
// 参数说明: 无。
// 返回：无返回值；队列中的事件仍由原 worker 按顺序写入。
func (r *ExecutionRecorder) StopAdmission() {
	if r == nil || r.state == nil {
		return
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	// 关闭和入队使用同一把锁，已经受理的事件不因关闭而丢失或引发非法发送。
	if !state.snapshot.AdmissionStopped {
		state.snapshot.AdmissionStopped = true
		close(state.queue)
	}
}

// Wait 业务作用：等待后台 Redis 操作、排队事件和终态观察真正退出。
// 参数说明：
// - ctx：本次等待期限，调用者可重复观察同一实际责任。
// 返回：真实结束时成功。等待超时保留后台和来源依赖。
func (r *ExecutionRecorder) Wait(ctx context.Context) error {
	if ctx == nil || r == nil || r.state == nil {
		return ErrExecutionRecorder
	}
	select {
	case <-r.state.done:
		return nil
	case <-ctx.Done():
		select {
		case <-r.state.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// Close 业务作用：结束新采集并等待同一后台写入和裁剪真正结束。
// 参数说明：
// - ctx：本次等待期限，不取消之前接纳的写入。
// 返回：队列已实际排干时成功；写入或裁剪的错误计入 Snapshot。
func (r *ExecutionRecorder) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrExecutionRecorder
	}
	r.StopAdmission()
	return r.Wait(ctx)
}

// Snapshot 业务作用：读取当前队列、真实回执和丢弃计数供宿主观测。
// 参数说明: 无。
// 返回：同一观测时刻的独立统计，未初始化句柄返回空值。
func (r *ExecutionRecorder) Snapshot() ExecutionRecorderSnapshot {
	if r == nil || r.state == nil {
		return ExecutionRecorderSnapshot{}
	}
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	return r.state.snapshot
}

// run 业务作用：按队列顺序把实际事件写入 Redis，并按成功写入数量裁剪。
// 参数说明: 无。
// 返回：关停后继续处理原队列，全部在途请求和终态日志结束才通知宿主。
func (s *executionRecorderState) run() {
	ctx := context.Background()
	trimEvery := max(int64(1), s.maxLen/10)
	var sinceTrim int64
	for event := range s.queue {
		reply, writeErr := s.commands.XAdd(ctx, &client.XAddArgs{
			Stream: s.key,
			ID:     "*",
			Values: event.fields(),
		}).Result()
		if writeErr == nil && reply == "" {
			writeErr = ErrExecutionRecorder
		}
		s.observeRedisResult(&s.writeLog, "append", writeErr)
		var trimErr error
		if writeErr == nil {
			sinceTrim++
			if sinceTrim == trimEvery {
				sinceTrim = 0
				// 只有确认写入才计入裁剪触发，未知结果不重发本事件。
				trimErr = s.commands.XTrimMaxLenApprox(ctx, s.key, s.maxLen, 0).Err()
				s.observeRedisResult(&s.trimLog, "trim", trimErr)
			}
		}
		s.mu.Lock()
		s.snapshot.Pending--
		s.snapshot.PendingTextBytes -= event.textBytes
		if writeErr == nil {
			incrementRunLogCount(&s.snapshot.Written)
		} else {
			incrementRunLogCount(&s.snapshot.WriteFailures)
		}
		if trimErr != nil {
			incrementRunLogCount(&s.snapshot.TrimFailures)
		}
		s.mu.Unlock()
	}
	s.mu.Lock()
	terminal := s.snapshot
	s.mu.Unlock()
	s.logger.Info("scheduler Redis recorder drained", "operation", "drain", "written", terminal.Written,
		"dropped", terminal.Dropped, "write_failures", terminal.WriteFailures, "trim_failures", terminal.TrimFailures)
	s.mu.Lock()
	s.snapshot.Closed = true
	close(s.done)
	s.mu.Unlock()
}

// observeRedisResult 业务作用：观察当前写入或裁剪结局，避免远端错误或键名进入运行日志。
// 参数说明：
// - gate：当前 Redis 操作的独立限频状态。
// - operation：实际执行的有界操作类别。
// - err：已知的 I/O 结局。
// 返回：无返回值；日志随原 worker 实际收尾，不阻塞调度的 Record 调用。
func (s *executionRecorderState) observeRedisResult(gate *nalog.EventGate, operation string, err error) {
	if err != nil {
		if decision := gate.Failure(); decision.Emit {
			s.logger.Warn("scheduler Redis record operation unavailable", "operation", operation,
				"suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Recovery(); decision.Emit {
		s.logger.Info("scheduler Redis record operation resumed", "operation", operation,
			"suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// incrementRunLogCount 业务作用：保留长期运行的计数单调性。
// 参数说明：
// - count：原队列锁保护下的统计槽。
// 返回：无返回值，达到计数上限后保持原值。
func incrementRunLogCount(count *uint64) {
	*count += min(1, math.MaxUint64-*count)
}
