package partition

import (
	"errors"
	"sync"
)

var errSourceResponseCapacity = errors.New("partition: response exceeds source capacity")

// payloadReservationFactor 覆盖原文与解码字符的保守长度估算；无效 UTF-8 替代字符可能扩张三倍。
const payloadReservationFactor = 4

// SourceLimits 约束共享预算内的读取、执行、重投和确认责任。字节指保留正文估算，不是 RSS。
type SourceLimits struct {
	// MaxBatches 同时保留本地责任的整批数量，不仅统计正在执行的回调。
	MaxBatches int
	// MaxRecords 读取预留、执行、重投与确认共同占用的记录数量。
	MaxRecords int
	// MaxPayloadBytes 按每条四倍线格式上限预留，包含原文与解码字符的保守长度估算。
	MaxPayloadBytes int64
	// MaxRecordBytes 单条原始 Envelope 的字节上限，不包含 RESP 或其它 Stream 字段。
	MaxRecordBytes int
	// MaxACKRecords 读取时预留可能成功的全部记录，不等到业务成功后再竞争确认容量。
	MaxACKRecords int
}

// SourceBudget 的复制句柄共享同一账本；多个消费组使用同一实例才共享来源额度。
type SourceBudget struct {
	state *sourceBudgetState
}

// SourceBudgetSnapshot 包含仍被实际任务、结果事件或分区状态持有的整批最坏预留。
type SourceBudgetSnapshot struct {
	Limits           SourceLimits
	Batches          int
	Records          int
	PayloadBytes     int64
	ACKRecords       int
	ProtectedBatches int
	Rejected         uint64
}

type sourceBudgetState struct {
	mu       sync.Mutex
	snapshot SourceBudgetSnapshot
}

type batchReservation struct {
	state     *sourceBudgetState
	records   int
	bytes     int64
	refs      int
	protected bool
}

// budgetLease 是一份真实责任。不同持有者使用 retain 派生独立、幂等释放的句柄。
type budgetLease struct {
	reservation *batchReservation
	once        sync.Once
}

// DefaultSourceLimits 业务作用：给共享来源提供可容纳默认整批的有限容量。
// 参数说明：无。
// 返回：默认 4096 条记录和确认、256 个批次、512 MiB 正文估算及 1 MiB 单条线格式上限。
func DefaultSourceLimits() SourceLimits {
	return SourceLimits{
		MaxBatches:      256,
		MaxRecords:      4096,
		MaxPayloadBytes: 512 << 20,
		MaxRecordBytes:  1 << 20,
		MaxACKRecords:   4096,
	}
}

// NewSourceBudget 业务作用：冻结多个消费组共同使用的责任容量，不创建连接或后台任务。
// 参数说明：
// - limits：全部字段必须为正；正文预算同时预留原始信封和解码后正文。
// 返回：配置有效时返回共享账本；非法或过大的数量拒绝。复制句柄不会复制额度。
func NewSourceBudget(limits SourceLimits) (*SourceBudget, error) {
	if limits.MaxBatches <= 0 || limits.MaxBatches > 65536 ||
		limits.MaxRecords <= 0 || limits.MaxRecords > 1<<20 ||
		limits.MaxACKRecords <= 0 || limits.MaxACKRecords > 1<<20 ||
		limits.MaxRecordBytes <= 0 || limits.MaxRecordBytes > 64<<20 ||
		limits.MaxPayloadBytes <= 0 || limits.MaxPayloadBytes > 1<<40 ||
		limits.MaxPayloadBytes < payloadReservationFactor*int64(limits.MaxRecordBytes) {
		return nil, errConfig("partition 来源预算必须为正且在支持范围内")
	}
	return &SourceBudget{
		state: &sourceBudgetState{
			snapshot: SourceBudgetSnapshot{Limits: limits},
		},
	}, nil
}

// Snapshot 业务作用：观察共享来源仍未归还的最坏责任容量。
// 参数说明：无。
// 返回：原子快照；数值为整批预留，不能当成实际业务记录数、待确认数或进程内存。
func (b SourceBudget) Snapshot() SourceBudgetSnapshot {
	if b.state == nil {
		return SourceBudgetSnapshot{}
	}
	b.state.mu.Lock()
	defer b.state.mu.Unlock()
	return b.state.snapshot
}

// validateBatch 业务作用：读取前确认一批最坏正文及成功确认都有可登记的容量。
// 参数说明：
// - count：消费组解析后的单批记录上限。
// 返回：整批可容纳时成功；零值句柄或容量不够时拒绝构造，避免消费启动后永久无法准入。
func (b SourceBudget) validateBatch(count int) error {
	if b.state == nil {
		return errConfig("partition 来源预算未初始化")
	}
	l := b.state.snapshot.Limits
	if count <= 0 || count > l.MaxRecords || count > l.MaxACKRecords ||
		int64(count) > l.MaxPayloadBytes/(payloadReservationFactor*int64(l.MaxRecordBytes)) {
		return errConfig("partition 来源预算无法容纳一个完整批次及其确认")
	}
	return nil
}

// reserve 业务作用：在任何读取副作用之前原子预留整批记录、正文和成功确认的最坏责任。
// 参数说明：
// - count：已通过构造校验的批次大小。
// 返回：容量允许时返回唯一初始责任；不足立即拒绝，不新增等待队列或执行任务。
func (b SourceBudget) reserve(count int) *budgetLease {
	s := b.state
	s.mu.Lock()
	defer s.mu.Unlock()
	v := &s.snapshot
	bytes := payloadReservationFactor * int64(count) * int64(v.Limits.MaxRecordBytes)
	if v.Batches >= v.Limits.MaxBatches || count > v.Limits.MaxRecords-v.Records ||
		count > v.Limits.MaxACKRecords-v.ACKRecords || bytes > v.Limits.MaxPayloadBytes-v.PayloadBytes {
		v.Rejected++
		return nil
	}
	v.Batches++
	v.Records += count
	v.ACKRecords += count
	v.PayloadBytes += bytes
	return &budgetLease{
		reservation: &batchReservation{
			state:   s,
			records: count,
			bytes:   bytes,
			refs:    1,
		},
	}
}

// retain 业务作用：让任务或事件独立保留同一批额度，隔离分区移除与真实退出的时间差。
// 参数说明：无。
// 返回：新的幂等责任句柄；无预算的内部空责任返回 nil。调用者必须仍持有本批责任。
func (l *budgetLease) retain() *budgetLease {
	if l == nil {
		return nil
	}
	r := l.reservation
	r.state.mu.Lock()
	r.refs++
	r.state.mu.Unlock()
	return &budgetLease{reservation: r}
}

// release 业务作用：归还一份责任，仅最后一个真实持有者退出时释放整批预留。
// 参数说明：无。
// 返回：无返回值；重复调用无副作用，取消等待或从分区表移除不会替代其它持有者退出。
func (l *budgetLease) release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		r := l.reservation
		r.state.mu.Lock()
		defer r.state.mu.Unlock()
		r.refs--
		if r.refs != 0 {
			return
		}
		v := &r.state.snapshot
		v.Batches--
		v.Records -= r.records
		v.ACKRecords -= r.records
		v.PayloadBytes -= r.bytes
		if r.protected {
			v.ProtectedBatches--
		}
	})
}

// protect 业务作用：遇到超量或超大响应时保留本批责任并记录保护状态，禁止继续执行业务或确认。
// 参数说明：无。
// 返回：无返回值；同一批只计一次，直到全部实际持有者退出才撤销观测。
func (l *budgetLease) protect() {
	if l == nil {
		return
	}
	r := l.reservation
	r.state.mu.Lock()
	defer r.state.mu.Unlock()
	if !r.protected {
		r.protected = true
		r.state.snapshot.ProtectedBatches++
	}
}

// reserveSlot 业务作用：为分区的读取或恢复保留跨重投周期的源级责任。
// 参数说明：
// - slot：当前 coordinator 独占的分区状态。
// 返回：已有责任或成功预留时为 true；容量不足时保持原状态，不执行 Redis 读取。
func (c *PollCoordinator) reserveSlot(slot *claimSlot) bool {
	if slot.reservation == nil {
		slot.reservation = c.sourceBudget.reserve(c.cfgBatch())
	}
	return slot.reservation != nil
}

// releaseSlot 业务作用：结束分区状态保留的本批责任，任务与事件仍通过独立引用继续计量。
// 参数说明：
// - slot：已完成或撤销本地分区责任的状态。
// 返回：无返回值；清空重投 ID 并幂等归还分区持有的一份额度。
func releaseSlot(slot *claimSlot) {
	slot.retryIDs = nil
	slot.reservation.release()
	slot.reservation = nil
}

// protectSlot 业务作用：响应超出合同后冻结该分区，保留远端 PEL 并禁止后续业务和 ACK。
// 参数说明：
// - slot：当前超量响应所属的分区。
// 返回：无返回值；保护状态只随该运行时关闭或真实失权结束，不自动重试超量正文。
func protectSlot(slot *claimSlot) {
	slot.state = stateProtected
	slot.retryIDs = nil
	slot.reservation.protect()
}

// SourceBudgetSnapshot 业务作用：读取本 coordinator 使用的源级共享容量观测。
// 参数说明：无。
// 返回：共享同一预算的全部消费组汇总，而非本组独占统计。
func (c *PollCoordinator) SourceBudgetSnapshot() SourceBudgetSnapshot {
	return c.sourceBudget.Snapshot()
}

// wireBodyWithinBudget 业务作用：在复制 Redis 线格式前拒绝超大正文或不支持的响应类型。
// 参数说明：
// - value：data 字段原始响应，缺失字段由调用方按墓碑处理。
// 返回：有限 string/bytes 或空字段返回 true；拒绝不会自动确认或丢弃远端记录。
func (c *PollCoordinator) wireBodyWithinBudget(value any) bool {
	limit := c.sourceBudget.state.snapshot.Limits.MaxRecordBytes
	return wireBodyFits(value, limit)
}

// wireBodyFits 业务作用：在任何正文复制之前检查驱动返回值是否符合有限线格式合同。
// 参数说明：
// - value：Redis 响应字段。
// - limit：单条线格式字节上限。
// 返回：支持的有限正文返回 true，其余类型或超量正文拒绝。
func wireBodyFits(value any, limit int) bool {
	switch body := value.(type) {
	case string:
		return len(body) <= limit
	case []byte:
		return len(body) <= limit
	case nil:
		return true
	default:
		return false
	}
}

// recordsWithinBudget 业务作用：业务入场前核对记录数、ID 和单条线格式仍在已冻结容量范围。
// 参数说明：
// - records：直接读取或恢复返回的整批记录。
// 返回：全部满足上限才为 true；任意超量拒绝整个批次，不将正文超量解释为毒消息成功。
func (c *PollCoordinator) recordsWithinBudget(records []record) bool {
	if len(records) > c.cfgBatch() {
		return false
	}
	limit := c.sourceBudget.state.snapshot.Limits.MaxRecordBytes
	for _, record := range records {
		if len(record.body) > limit || len(record.id) == 0 || len(record.id) > 41 {
			return false
		}
	}
	return true
}
