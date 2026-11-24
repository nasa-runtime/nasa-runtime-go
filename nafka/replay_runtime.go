package nafka

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	ErrReplayBusy       = errors.New("Kafka replay task already has a local owner")
	ErrReplayProcessing = errors.New("Kafka replay record processing failed")
	ErrReplayCheckpoint = errors.New("Kafka replay checkpoint operation failed")
)

// ReplayIdentityProvider 返回经重新查询的完整运行代次，供已有共享目录的应用继续使用同一合同。
type ReplayIdentityProvider func(ctx context.Context, clusterID string, topics []string) (map[string]string, error)

// ReplayProcessor 处理历史原文并声明覆盖处理规则和成功条件的不可变合同。
type ReplayProcessor interface {
	// Fingerprint 业务作用：在开启业务副作用前核对当前处理规则与计划是否一致。
	// 参数说明: 无。
	// 返回：计划要求的 SHA-256 小写十六进制摘要。
	Fingerprint() string

	// Process 业务作用：同步处理一条独立的真实已提交记录。
	// 参数说明：
	// - ctx：任务取消范围。
	// - record：独立原文以及实际 Kafka 物理坐标。
	// 返回：全部真实业务副作用结束且成功才返回 nil，失败时不确认源位置。
	Process(ctx context.Context, record ReplayRecord) error
}

// ReplayRecord 提供处理器拥有的原文及固定物理坐标，可用于目标操作幂等。
type ReplayRecord struct {
	ClusterID string
	TopicID   [16]byte
	ConsumerPartition
	CommittedRecord
}

// ReplayState 描述任务新准入、关闭与实际资源退出的阶段。
type ReplayState uint8

const (
	ReplayStarting ReplayState = iota
	ReplayRunning
	ReplayPausing
	ReplayPaused
	ReplayStopping
	ReplayCompleted
	ReplayCancelled
	ReplayFailed
)

// ReplayStatus 保存最新实际持久进度、错误和仍承担责任的工作量。
type ReplayStatus struct {
	TaskID          string
	State           ReplayState
	Checkpoint      *ReplayCheckpoint
	Err             error
	CheckpointErr   error
	InFlightRecords int
	InFlightBytes   uint64
	Processed       uint64
	Workers         int
}

// ReplayHandle 管理任务控制和退出等待，复制句柄共享同一真实任务。
type ReplayHandle struct {
	task *replayTask
}

type replayTask struct {
	source      *sourceState
	destination *sourceState
	plan        ReplayPlan
	topics      []string
	store       CheckpointStore
	identity    ReplayIdentityProvider
	processor   ReplayProcessor
	workers     int
	maxBytes    int
	operation   time.Duration
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	nextIndex   atomic.Uint32

	mu          sync.Mutex
	changed     chan struct{}
	status      ReplayStatus
	initialized bool
	paused      bool
	stopping    bool
	finished    bool
	active      int
	nextRecord  time.Time
	nextBytes   time.Time

	persistMu sync.Mutex
	lease     CheckpointLease
	blocked   bool
}

// StartReplay 业务作用：登记一个有界的同源历史回放任务，真实任务在独占 checkpoint 后才处理。
// 参数说明：
// - ctx：本次同步登记的调用上下文。
// - plan：预先冻结的原范围、集群身份、代次及处理合同。
// - store：提供真实独占权的 checkpoint 存储。
// - identity：可选资源目录，省略时从 Kafka TopicID 派生当前代次。
// - processor：等待实际完成的同步处理入口。
// 返回：受来源管理的异步控制句柄，合同冲突、重复任务、关闭或容量耗尽时拒绝。
func (s *Source) StartReplay(ctx context.Context, plan ReplayPlan, store CheckpointStore,
	identity ReplayIdentityProvider, processor ReplayProcessor) (*ReplayHandle, error) {
	return s.startReplay(ctx, plan, store, identity, processor, nil)
}

// startReplay 业务作用：在来源登记回放所有权，并接入可能存在的目标关停登记。
// 参数说明：
// - ctx：本次同步登记范围。
// - plan：原冻结范围与业务成功合同。
// - store：提供实际独占权的 checkpoint 存储。
// - identity：可选的实时来源资源目录。
// - processor：负责实际确认的处理器。
// - destination：转发的目标来源；有目标时调用方持有目标登记锁直到两端全部登记。
// 返回：已登记的唯一任务；关闭、合同冲突或容量不足时拒绝。
func (s *Source) startReplay(ctx context.Context, plan ReplayPlan, store CheckpointStore,
	identity ReplayIdentityProvider, processor ReplayProcessor, destination *sourceState) (*ReplayHandle, error) {
	if s == nil || s.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil || store == nil || processor == nil {
		return nil, ErrReplayConfig
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current, err := replayCall(ErrReplayProcessing, func() (string, error) {
		return processor.Fingerprint(), nil
	})
	if err != nil {
		return nil, err
	}
	source := s.state
	if plan.SourceID != source.name || plan.PipelineFingerprint != current {
		return nil, ErrReplayContractMismatch
	}
	lane := source.lanes[DefaultLane].state
	topics := slices.Sorted(maps.Keys(plan.TopicGenerations))
	for _, topic := range topics {
		if _, allowed := lane.topics[topic]; !allowed {
			return nil, ErrReplayConfig
		}
	}
	workers := min(int(plan.Limits.Concurrency), len(plan.Ranges))
	maxBytes := min(uint64(lane.config.MaxRecordBytes), uint64(maxCommittedPageBytes), plan.Limits.MaxInFlightBytes/uint64(workers))
	if maxBytes == 0 {
		return nil, ErrReplayConfig
	}
	plan.TopicGenerations = maps.Clone(plan.TopicGenerations)
	plan.Ranges = slices.Clone(plan.Ranges)
	// 登记与来源停止共用门禁，确保排干快照之外不能启动新回放。
	source.consumerMu.Lock()
	defer source.consumerMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source.admission.Load() {
		return nil, ErrClosed
	}
	if source.replays[plan.TaskID] != nil {
		return nil, ErrReplayBusy
	}
	if len(source.replays) >= 16 || source.replayWorkers+workers > 64 {
		return nil, ErrCapacity
	}
	lifetime, cancel := context.WithCancel(context.Background())
	task := &replayTask{
		source:      source,
		destination: destination,
		plan:        plan,
		topics:      topics,
		store:       store,
		identity:    identity,
		processor:   processor,
		workers:     workers,
		maxBytes:    int(maxBytes),
		operation:   min(lane.config.RequestTimeout, 10*time.Second),
		ctx:         lifetime,
		cancel:      cancel,
		done:        make(chan struct{}),
		changed:     make(chan struct{}),
		status: ReplayStatus{
			TaskID: plan.TaskID,
		},
	}
	if source.replays == nil {
		source.replays = make(map[string]*replayTask)
	}
	source.replays[plan.TaskID] = task
	source.replayWorkers += workers
	go task.run()
	return &ReplayHandle{task: task}, nil
}

// StartReplay 业务作用：从已绑定来源登记历史回放和独立的持久推进责任。
// 参数说明：
// - ctx：本次同步登记范围。
// - plan：原冻结计划。
// - store：提供独占任务 lease 的持久存储。
// - identity：可选的实时资源目录。
// - processor：有成功确认合同的同步处理入口。
// 返回：实际所属来源的句柄或登记错误。
func (h *SourceHandle) StartReplay(ctx context.Context, plan ReplayPlan, store CheckpointStore,
	identity ReplayIdentityProvider, processor ReplayProcessor) (*ReplayHandle, error) {
	if h == nil {
		return nil, ErrClosed
	}
	return h.source.StartReplay(ctx, plan, store, identity, processor)
}

// run 业务作用：准备同源物理证据和实际独占权，等待全部分区 worker 与持久资源退出。
// 参数说明: 无。
// 返回：无返回值。实际资源全部退出后才将任务置为终态并释放登记。
func (t *replayTask) run() {
	var client *kgo.Client
	defer func() {
		if client != nil {
			client.Close()
		}
		t.releaseLease()
		t.finish()
	}()
	if target := t.destination; target != nil {
		// 目标登记与停止共用门禁。两端登记完成以前不得读取来源或取得持久推进权。
		target.transferMu.Lock()
		closed := target.admission.Load()
		target.transferMu.Unlock()
		if closed {
			t.stop()
			return
		}
	}
	lane := t.source.lanes[DefaultLane].state
	var err error
	client, err = kgo.NewClient(
		kgo.ClientID("nasa-"+t.source.name+"-replay"),
		kgo.SeedBrokers(lane.config.Brokers...),
		kgo.DialTimeout(t.operation),
		kgo.RequestTimeoutOverhead(t.operation),
		kgo.BrokerMaxReadBytes(72<<20),
	)
	if err != nil {
		t.fail(ErrObservation, nil)
		return
	}
	physical, err := t.prepare(client)
	if err != nil {
		if !errors.Is(err, context.Canceled) || t.ctx.Err() == nil && !t.source.admission.Load() {
			t.fail(err, nil)
		}
		return
	}
	if t.ctx.Err() != nil || t.published().Complete() {
		return
	}
	var workers sync.WaitGroup
	t.mu.Lock()
	t.status.Workers = t.workers
	t.mu.Unlock()
	for range t.workers {
		workers.Go(func() {
			t.worker(client, physical.Partitions)
		})
	}
	workers.Wait()
}

// prepare 业务作用：在持久 claim 前后复验物理来源和全分区合同，避免错误接管。
// 参数说明：
// - client：独立的 Kafka 回放客户端。
// 返回：当前执行冻结的物理分区身份，准备失败时不得开放回调。
func (t *replayTask) prepare(client *kgo.Client) (ReplayObservation, error) {
	initial, err := t.plan.InitialCheckpoint()
	if err != nil {
		return ReplayObservation{}, err
	}
	ctx, cancel := context.WithTimeout(t.ctx, t.operation)
	previous, err := replayCall(ErrCheckpointOutcomeUnknown, func() (*ReplayCheckpoint, error) {
		return t.store.Load(ctx, t.plan.TaskID)
	})
	cancel()
	if err != nil {
		return ReplayObservation{}, t.storageFailure(err)
	}
	if previous == nil {
		previous = &initial
	}
	before, err := t.verifySource(client, *previous, nil)
	if err != nil {
		return ReplayObservation{}, err
	}
	if t.ctx.Err() != nil || t.source.admission.Load() {
		return ReplayObservation{}, context.Canceled
	}
	// 只读复验不能替代独占权，claim 的新代次持久化后才具备推进责任。
	ctx, cancel = context.WithTimeout(t.ctx, t.operation)
	t.lease, err = replayCall(ErrCheckpointOutcomeUnknown, func() (CheckpointLease, error) {
		return t.store.Claim(ctx, initial)
	})
	cancel()
	if err != nil {
		return ReplayObservation{}, t.storageFailure(err)
	}
	if t.lease == nil {
		return ReplayObservation{}, t.storageFailure(ErrCheckpointFenced)
	}
	checkpoint, err := replayCall(ErrCheckpointOutcomeUnknown, func() (ReplayCheckpoint, error) {
		return t.lease.Checkpoint(), nil
	})
	if err != nil {
		return ReplayObservation{}, t.storageFailure(err)
	}
	if checkpoint.Generation == 0 || !initial.SameContract(checkpoint) {
		return ReplayObservation{}, t.storageFailure(ErrCheckpointCorrupt)
	}
	t.publishCheckpoint(checkpoint, false)
	after, err := t.verifySource(client, checkpoint, before.Partitions)
	if err != nil {
		return ReplayObservation{}, err
	}
	t.mu.Lock()
	t.initialized = true
	t.signalLocked()
	t.mu.Unlock()
	return after, nil
}

// verifySource 业务作用：使用新 Kafka 和真实资源目录证据检查原冻结历史是否仍可处理。
// 参数说明：
// - client：当前真实 Kafka 来源。
// - checkpoint：最后已经持久确认的完整进度。
// - expected：本次执行已固定的原生 TopicID 与实际分区，可在首次观测时省略。
// 返回：重新观测的完整来源，发生替换、历史缺口或范围回退时拒绝。
func (t *replayTask) verifySource(client *kgo.Client, checkpoint ReplayCheckpoint, expected []ReplayPartition) (ReplayObservation, error) {
	ctx, cancel := context.WithTimeout(t.ctx, t.operation)
	defer cancel()
	observation, err := inspectReplayObservation(ctx, client, t.topics, nil)
	if err != nil {
		if waitErr := ctx.Err(); waitErr != nil {
			return ReplayObservation{}, waitErr
		}
		return ReplayObservation{}, err
	}
	var generations map[string]string
	if t.identity == nil {
		generations, err = observation.TopicGenerations()
	} else {
		generations, err = replayCall(ErrObservation, func() (map[string]string, error) {
			return t.identity(ctx, observation.ClusterID, slices.Clone(t.topics))
		})
	}
	if err != nil {
		return ReplayObservation{}, err
	}
	if err := ctx.Err(); err != nil {
		return ReplayObservation{}, err
	}
	if err := t.plan.ValidateResume(observation, generations, checkpoint); err != nil {
		return ReplayObservation{}, err
	}
	if expected != nil && !slices.EqualFunc(expected, observation.Partitions, func(first, second ReplayPartition) bool {
		return first.TopicID == second.TopicID && first.Topic == second.Topic && first.Partition == second.Partition
	}) {
		return ReplayObservation{}, ErrReplayIdentityChanged
	}
	return observation, nil
}

// replayCall 业务作用：等待外部存储、目录或业务调用实际结束，并封闭异常退出。
// 参数说明：
// - fallback：调用异常退出时可安全报告的固定分类。
// - call：将要承担真实责任的外部同步调用。
// 返回：正常结果或固定失败，调用未退出时保持原任务责任。
func replayCall[T any](fallback error, call func() (T, error)) (T, error) {
	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1)
	go func() {
		out := result{err: fallback}
		defer func() {
			if recover() != nil {
				out.err = fallback
			}
			done <- out
		}()
		out.value, out.err = call()
	}()
	out := <-done
	return out.value, out.err
}
