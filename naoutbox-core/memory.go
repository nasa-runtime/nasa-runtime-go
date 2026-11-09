package naoutbox_core

import (
	"context"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

type MemoryConfig struct {
	MaxEvents       int
	MaxBytes        int64
	MaxOperations   int
	MaxPayloadBytes int
	MaxBatch        int
}

type MemorySnapshot struct {
	Events           int
	Queued           int
	BatchEvents      int
	RetainedBytes    int64
	ActiveOperations int64
	Dispatching      bool
}

// InMemoryOutbox的值副本共享有限队列及唯一投递轮次，不承诺跨进程或数据库事务持久性。
type InMemoryOutbox struct {
	state *memoryState
}

type memoryState struct {
	mu          sync.Mutex
	config      MemoryConfig
	queue       []memoryRecord
	events      int
	bytes       int64
	batch       int
	dispatching bool
	active      atomic.Int64
	faults      [7]nalog.EventGate
}

type memoryRecord struct {
	event OutboxEvent
	bytes int64
}

// NewInMemoryOutbox 业务作用：冻结事件、在途批次和实际操作共同遵守的容量，创建独立进程内FIFO。
// 参数说明：
// - config：事件1至16384、逻辑字节1至256MiB、并行1至1024、正文0至1MiB、单轮1至1024且不超过事件容量。
// 返回：空队列；非法配置返回ErrInvalid，不安装全局实例或创建后台执行者。
func NewInMemoryOutbox(config MemoryConfig) (*InMemoryOutbox, error) {
	if config.MaxEvents < 1 || config.MaxEvents > 16384 || config.MaxBytes < 1 || config.MaxBytes > 256<<20 || config.MaxOperations < 1 || config.MaxOperations > 1024 || config.MaxPayloadBytes < 0 || config.MaxPayloadBytes > MaxPayloadBytes || config.MaxBatch < 1 || config.MaxBatch > 1024 || config.MaxBatch > config.MaxEvents {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	outbox := &InMemoryOutbox{state: &memoryState{config: config}}
	observeConfiguration(true)
	outboxLogger.Info("in-memory outbox created", "operation", "create", "max_events", config.MaxEvents, "max_bytes", config.MaxBytes, "max_operations", config.MaxOperations, "max_batch", config.MaxBatch)
	return outbox, nil
}

// enter 业务作用：为同步正文及最终观察预留真实操作额度，不在内部建立等待队列。
// 参数说明：
// - ctx：原操作期限。
// 返回：有效共享状态；无效、取消或容量不足时拒绝，成功调用方必须在日志退出后归还额度。
func (o *InMemoryOutbox) enter(ctx context.Context) (*memoryState, error) {
	if o == nil || o.state == nil || ctx == nil {
		return nil, ErrInvalid
	}
	state := o.state
	if err := ctx.Err(); err != nil {
		failure := &OutboxPublishError{
			class:    Transient,
			cause:    err,
			canceled: true,
		}
		state.observe(failure, "admission")
		return nil, failure
	}
	for {
		active := state.active.Load()
		if active >= int64(state.config.MaxOperations) {
			state.observe(ErrCapacity, "admission")
			return nil, ErrCapacity
		}
		if state.active.CompareAndSwap(active, active+1) {
			return state, nil
		}
	}
}

// Append 业务作用：按实际接纳顺序追加独立事件副本，未提供受信上下文时固定system归因。
// 参数说明：
// - ctx：本次接纳期限。
// - event：稳定身份及正文；自报Tenant不作为写入权威。
// 返回：nil表示进程内接纳，不表示业务提交或持久化；容量、取消和字段错误不接管事件。
func (o *InMemoryOutbox) Append(ctx context.Context, event OutboxEvent) error {
	return o.AppendWithContext(ctx, OutboxWriteContext{tenant: SystemTenant}, event)
}

// AppendWithContext 业务作用：用受信入口的租户归因接纳事件，队列和正在发布的批次共享记录与字节上限。
// 参数说明：
// - ctx：本次接纳的原期限。
// - writeContext：宿主已经认证的固定租户。
// - event：不重新生成身份的原事件，调用期间不得并发修改。
// 返回：原子追加后nil；失败保留现有队列，不淘汰待投责任。
func (o *InMemoryOutbox) AppendWithContext(ctx context.Context, writeContext OutboxWriteContext, event OutboxEvent) (err error) {
	state, err := o.enter(ctx)
	if err != nil {
		return err
	}
	defer state.active.Add(-1)
	defer func() {
		state.observe(err, "append")
	}()
	event.Tenant = writeContext.tenant
	size, err := eventSize(event, state.config.MaxPayloadBytes)
	if err != nil {
		return err
	}
	err = ErrInterrupted
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return &OutboxPublishError{
			class:    Transient,
			cause:    err,
			canceled: true,
		}
	}
	// 已取出的批次仍保留额度，避免新追加占满后无法恢复未确认后缀。
	if state.events >= state.config.MaxEvents || size > state.config.MaxBytes-state.bytes {
		return ErrCapacity
	}
	state.queue = append(state.queue, memoryRecord{
		event: cloneEvent(event),
		bytes: size,
	})
	state.events++
	state.bytes += size
	return nil
}

// DispatchOnce 业务作用：取得唯一有限批次，等待真实发布后只移除已确认前缀，失败后缀回到新增事件之前。
// 参数说明：
// - ctx：整个轮次共用期限，取消只阻止尚未开始的后缀。
// - publisher：同步发布端，须等待派生工作真正退出后返回。
// 返回：成功前缀、批次总量与首错；忙时立即拒绝，不创建后台工作或自动重投。panic/Goexit恢复整批并原样继续退出。
func (o *InMemoryOutbox) DispatchOnce(ctx context.Context, publisher OutboxPublisher) (report DispatchReport) {
	state, err := o.enter(ctx)
	if err != nil {
		return DispatchReport{FirstError: err}
	}
	defer state.active.Add(-1)
	var batch []memoryRecord
	claimed, confirmed := false, 0
	result := error(ErrInterrupted)
	defer func() {
		if claimed {
			// 先恢复责任再输出；发布正文异常时未交付本轮前缀证据，保守恢复整批允许重复。
			state.restore(batch, confirmed)
			defer func() {
				state.mu.Lock()
				state.dispatching = false
				state.mu.Unlock()
			}()
		}
		state.observe(result, "dispatch")
		if claimed && result == nil {
			outboxLogger.Info("outbox dispatch round confirmed", "operation", "dispatch_complete", "published", report.Published, "total", report.Total)
		}
	}()
	if nilPublisher(publisher) {
		result = ErrInvalid
		return DispatchReport{FirstError: result}
	}
	batch, result = state.claim(ctx)
	if result != nil {
		return DispatchReport{FirstError: result}
	}
	claimed = true
	events := make([]OutboxEvent, len(batch))
	for i := range batch {
		events[i] = batch[i].event
	}
	report = dispatchEvents(ctx, events, publisher)
	confirmed, result = report.Published, report.FirstError
	return report
}

// claim 业务作用：在同一门禁下复验原期限并取得唯一有界批次，所有提前退出均释放控制锁。
// 参数说明：
// - ctx：原轮次context，不延长预算。
// 返回：成功时保留记录及字节额度的批次；取消或忙时不改变队列。
func (s *memoryState) claim(ctx context.Context) ([]memoryRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, &OutboxPublishError{
			class:    Transient,
			cause:    err,
			canceled: true,
		}
	}
	// 唯一轮次持续到最终日志退出，后续调用不能趁前轮尚未真正返回而越过原有顺序。
	if s.dispatching {
		return nil, ErrBusy
	}
	count := min(len(s.queue), s.config.MaxBatch)
	batch := append([]memoryRecord(nil), s.queue[:count]...)
	s.queue = append([]memoryRecord(nil), s.queue[count:]...)
	s.dispatching, s.batch = true, count
	return batch, nil
}

// restore 业务作用：按已确认前缀归还容量，并将未确认批次排回并发追加之前。
// 参数说明：
// - batch：本轮独占持有的原始事件，未交给发布端修改。
// - confirmed：仅正常取得报告后确认的前缀长度，异常退出时为零。
// 返回：保留字节和事件数只扣除成功前缀；投递门禁仍保留到最终日志退出。
func (s *memoryState) restore(batch []memoryRecord, confirmed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range batch[:confirmed] {
		s.events--
		s.bytes -= record.bytes
	}
	remaining := append([]memoryRecord(nil), batch[confirmed:]...)
	s.queue = append(remaining, s.queue...)
	s.batch = 0
}

// Snapshot 业务作用：观察排队、在途批次及真实操作额度，不输出业务身份或正文。
// 参数说明: 无。
// 返回：队列和保留量的同锁快照，活跃数独立采样；零值返回空快照。
func (o *InMemoryOutbox) Snapshot() MemorySnapshot {
	if o == nil || o.state == nil {
		return MemorySnapshot{}
	}
	s := o.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return MemorySnapshot{
		Events:           s.events,
		Queued:           len(s.queue),
		BatchEvents:      s.batch,
		RetainedBytes:    s.bytes,
		ActiveOperations: s.active.Load(),
		Dispatching:      s.dispatching,
	}
}

// String 业务作用：避免诊断格式化展开待投业务材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o InMemoryOutbox) String() string {
	return "naoutbox_core.InMemoryOutbox"
}

// GoString 业务作用：保持详细格式化不暴露事件和租户材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o InMemoryOutbox) GoString() string {
	return o.String()
}
