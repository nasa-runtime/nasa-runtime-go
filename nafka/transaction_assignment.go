package nafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrTransactionInit       = errors.New("Kafka transaction producer initialization was not confirmed")
	errTransactionRebalanced = errors.New("Kafka transaction member lost its assignment")
)

const maxSourceTransactions = 16

type transactionIdentityKey struct {
	cluster string
	id      string
}

var transactionIdentities = struct {
	sync.Mutex
	active map[transactionIdentityKey]struct{}
}{
	active: make(map[transactionIdentityKey]struct{}),
}

// AssignedTransaction 持有受管事务组，只能处理 Kafka 实际分配的输入。
type AssignedTransaction struct {
	state *assignedTransaction
}

// TransactionPosition 记录单个当前分配分区的稳定输入位置。
type TransactionPosition struct {
	ConsumerPartition
	NextOffset int64
}

// AssignedTransactionSnapshot 记录组分配与各分区可使用的稳定起点。
type AssignedTransactionSnapshot struct {
	TransactionalID  string
	Group            string
	Partition        ConsumerPartition
	Assignment       uint64
	Joined           bool
	Assigned         bool
	Ready            bool
	NextOffset       int64
	Positions        []TransactionPosition
	CommittedBatches uint64
	CommittedInputs  uint64
	CommittedOutputs uint64
	Closing          bool
	Closed           bool
	Err              error
}

type assignedTransaction struct {
	source          *sourceState
	evidence        TransactionPlanEvidence
	missing         ConsumerStart
	identity        transactionIdentityKey
	operation       time.Duration
	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	group           *kgo.Client
	processor       TransactionProcessor
	assignmentBound bool
	changed         chan struct{}
	mu              sync.Mutex
	lease           *transactionAssignmentLease
	eager           *transactionNativeProducer
	snapshot        AssignedTransactionSnapshot
}

type transactionAssignmentLease struct {
	transactionNativeProducer
	ctx        context.Context
	cancel     context.CancelFunc
	member     string
	generation int32
	epoch      uint64
	starts     []FixedPartitionPosition
	mu         sync.Mutex
}

type transactionNativeProducer struct {
	producer *kgo.Client
	identity transactionProducerIdentity
}

// StartAssignedTransaction 业务作用：启动等待唯一 Kafka 分区的事务组，候补实例保持真实成员资格。
// 参数说明：
// - ctx：启动前读取完整物理配置的上下文，不支配之后的组生命周期。
// - plan：限定 Kafka 来源、集群、唯一输入主题及输出范围的事务合同。
// - missing：没有稳定组提交时从 ConsumerEarliest 或 ConsumerLatest 开始。
// 返回：受来源管理的句柄。物理配置、组或稳定身份冲突时拒绝启动。
func (s *Source) StartAssignedTransaction(ctx context.Context, plan TransactionPlan, missing ConsumerStart) (*AssignedTransaction, error) {
	return s.startTransaction(ctx, plan, missing, nil, true)
}

// Transact 业务作用：启动在一个 Kafka 集群中原子处理多个分配分区的独占事务组。
// 参数说明：
// - ctx：读取实际来源及完整计划的启动上下文。
// - plan：固定输入主题、组、稳定事务身份及批准输出。
// - missing：缺少稳定组位点时的首次读取规则。
// - processor：同步批次回调，能够处理一个批次中的不同分区。
// 返回：受来源管理的事务组句柄。先初始化稳定生产者，再加入原生组。
func (s *Source) Transact(ctx context.Context, plan TransactionPlan, missing ConsumerStart,
	processor TransactionProcessor) (*AssignedTransaction, error) {
	if processor == nil {
		return nil, ErrTransactionConfig
	}
	return s.startTransaction(ctx, plan, missing, processor, false)
}

// TransactOnAssignment 业务作用：只在实际拥有唯一 Kafka 分区时处理批次及原子提交输出与源组位点。
// 参数说明：
// - ctx：准备物理来源和计划的上下文，成功后生命周期由句柄和来源共同管理。
// - plan：固定输入、组、稳定生产者身份、输出范围及处理预算。
// - missing：缺少稳定组位点时的首次读取规则。
// - processor：同步回调，通过其事务上下文暂存确认和输出。
// 返回：受来源管理的事务组句柄。空回调、拓扑和组冲突会拒绝启动。
func (s *Source) TransactOnAssignment(ctx context.Context, plan TransactionPlan, missing ConsumerStart,
	processor TransactionProcessor) (*AssignedTransaction, error) {
	if processor == nil {
		return nil, ErrTransactionConfig
	}
	return s.startTransaction(ctx, plan, missing, processor, true)
}

// startTransaction 业务作用：让两种事务启动模式共用独占组和稳定身份。
// 参数说明：
// - ctx：完成物理准入的等待范围。
// - plan：固定 Kafka 集群和输入输出的事务合同。
// - missing：没有稳定提交时采用的读取规则。
// - processor：可选同步业务处理器。
// - assignmentBound：只有取得唯一输入分区才启动稳定生产者。
// 返回：成功登记的事务组，关闭或组、身份及容量不符时拒绝。
func (s *Source) startTransaction(ctx context.Context, plan TransactionPlan, missing ConsumerStart,
	processor TransactionProcessor, assignmentBound bool) (*AssignedTransaction, error) {
	if missing != ConsumerEarliest && missing != ConsumerLatest {
		return nil, ErrTransactionConfig
	}
	evidence, err := s.verifyTransactionPlan(ctx, plan, assignmentBound)
	if err != nil {
		return nil, err
	}
	state := s.state
	budget := time.Duration(evidence.Plan.Limits.OperationTimeoutMillis) * time.Millisecond
	// 事务与普通组共用生命周期锁，已关闭的来源或同组普通消费者均不能被事务绕过。
	state.consumerMu.Lock()
	defer state.consumerMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if state.admission.Load() {
		return nil, ErrClosed
	}
	group := evidence.Plan.Group
	if state.consumers[group] != nil || state.transactions[group] != nil {
		return nil, ErrConsumerOwned
	}
	if len(state.transactions) >= maxSourceTransactions {
		return nil, ErrCapacity
	}
	identity := transactionIdentityKey{
		cluster: evidence.Plan.ClusterID,
		id:      evidence.TransactionalID,
	}
	// 同进程的不同来源也不能同时使用同集群稳定身份，否则同进程实例会互相 fencing。
	transactionIdentities.Lock()
	defer transactionIdentities.Unlock()
	if _, exists := transactionIdentities.active[identity]; exists {
		return nil, ErrConsumerOwned
	}
	lifetime, cancel := context.WithCancel(context.Background())
	t := &assignedTransaction{
		source:          state,
		evidence:        evidence,
		missing:         missing,
		identity:        identity,
		operation:       budget,
		ctx:             lifetime,
		cancel:          cancel,
		done:            make(chan struct{}),
		processor:       processor,
		assignmentBound: assignmentBound,
		changed:         make(chan struct{}, 1),
		snapshot: AssignedTransactionSnapshot{
			TransactionalID: identity.id,
			Group:           group,
			NextOffset:      -1,
		},
	}
	if assignmentBound {
		t.snapshot.Partition = ConsumerPartition{Topic: evidence.Plan.InputTopics[0]}
	}
	options := t.clientOptions("group")
	options = append(options,
		kgo.ConsumerGroup(group),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.DisableAutoCommit(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.MetadataMaxAge(5*time.Second),
		kgo.OnPartitionsAssigned(t.onAssigned),
		kgo.OnPartitionsRevoked(t.onRevoked),
		kgo.OnPartitionsLost(t.onRevoked),
	)
	if assignmentBound {
		options = append(options, kgo.ConsumeTopics(evidence.Plan.InputTopics...))
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		cancel()
		return nil, ErrTransactionConfig
	}
	t.group = client
	// 组客户端只维护实际分配。读取必须由事务工作者从 fencing 后确认的稳定位置开始。
	client.PauseFetchTopics(evidence.Plan.InputTopics...)
	if state.transactions == nil {
		state.transactions = make(map[string]*assignedTransaction)
	}
	transactionIdentities.active[identity] = struct{}{}
	state.transactions[group] = t
	go t.run()
	return &AssignedTransaction{state: t}, nil
}

// StartAssignedTransaction 业务作用：通过绑定来源启动真实组候补，限制事务身份的生效范围。
// 参数说明：
// - ctx：启动前物理范围核验的上下文。
// - plan：固定来源内的单输入事务合同。
// - missing：没有稳定组提交时的首读政策。
// 返回：同一来源的原生候补组句柄或配置、范围、容量及所有权错误。
func (h *SourceHandle) StartAssignedTransaction(ctx context.Context, plan TransactionPlan, missing ConsumerStart) (*AssignedTransaction, error) {
	if h == nil {
		return nil, ErrClosed
	}
	return h.source.StartAssignedTransaction(ctx, plan, missing)
}

// Transact 业务作用：使用绑定的 Kafka 来源启动常规多分区原子事务。
// 参数说明：
// - ctx：当前来源和计划的启动校验范围。
// - plan：已明确的事务输入、输出及物理集群身份。
// - missing：组首次读取的缺失位点规则。
// - processor：同步多分区批次回调。
// 返回：同一来源的实际事务组句柄或准入错误。
func (h *SourceHandle) Transact(ctx context.Context, plan TransactionPlan, missing ConsumerStart,
	processor TransactionProcessor) (*AssignedTransaction, error) {
	if h == nil {
		return nil, ErrClosed
	}
	return h.source.Transact(ctx, plan, missing, processor)
}

// TransactOnAssignment 业务作用：使用已绑定来源和 Kafka 实际分配处理单输入原子事务。
// 参数说明：
// - ctx：准备实际来源及计划的等待范围。
// - plan：在当前同一集群处理的单分区事务范围。
// - missing：组首次读取位置。
// - processor：拥有本批原文、确认和暂存输出的同步回调。
// 返回：受原来源关闭控制的原生事务组句柄，来源或参数不符时拒绝。
func (h *SourceHandle) TransactOnAssignment(ctx context.Context, plan TransactionPlan, missing ConsumerStart,
	processor TransactionProcessor) (*AssignedTransaction, error) {
	if h == nil {
		return nil, ErrClosed
	}
	return h.source.TransactOnAssignment(ctx, plan, missing, processor)
}

// Snapshot 业务作用：观察成员分配、fencing 完成状态和稳定组起点。
// 参数说明: 无。
// 返回：当前独立快照。Positions 包含全部当前分区，NextOffset 仅用于单分区候补模式，有效分配缺席时为 -1。
func (t *AssignedTransaction) Snapshot() AssignedTransactionSnapshot {
	if t == nil || t.state == nil {
		return AssignedTransactionSnapshot{NextOffset: -1, Closed: true}
	}
	state := t.state
	state.mu.Lock()
	defer state.mu.Unlock()
	status := state.snapshot
	status.Positions = slices.Clone(status.Positions)
	return status
}

// Close 业务作用：撤销事务资格并等待原生组与生产者实际退出。
// 参数说明：
// - ctx：本次关闭等待范围，可以在超时后继续等待同一关闭过程。
// 返回：两个原生客户端与在途业务回调均已退出后成功，等待提前结束时返回上下文错误。
func (t *AssignedTransaction) Close(ctx context.Context) error {
	if t == nil || t.state == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrTransactionConfig
	}
	t.state.stop(nil)
	return waitDone(ctx, t.state.done)
}

// clientOptions 业务作用：让组与分配绑定的生产者使用同一物理 Kafka 来源。
// 参数说明：
// - role：用于 Kafka 连接标识的内部职责名称。
// 返回：只包含冻结来源和操作时限的客户端选项。
func (t *assignedTransaction) clientOptions(role string) []kgo.Opt {
	lane := t.source.lanes[DefaultLane].state
	network := min(10*time.Second, lane.config.RequestTimeout)
	return []kgo.Opt{
		kgo.ClientID("nasa-" + t.source.name + "-transaction-" + role),
		kgo.SeedBrokers(lane.config.Brokers...),
		kgo.DialTimeout(network),
		kgo.RequestTimeoutOverhead(network),
		kgo.BrokerMaxReadBytes(72 << 20),
	}
}

// run 业务作用：驱动组加入并管理退场，原生资源释放前持续占用组与事务身份。
// 参数说明: 无。
// 返回：无返回值。所有客户端和资源均已归还后关闭等待通道。
func (t *assignedTransaction) run() {
	if !t.assignmentBound && t.ctx.Err() == nil {
		// 通用事务先对稳定身份取得 fencing，再订阅 Kafka 组，避免旧生产者在新实例启动后继续写入。
		if err := t.prepareEagerProducer(); err != nil {
			if t.ctx.Err() == nil {
				t.stop(err)
			}
		} else if t.ctx.Err() == nil {
			t.group.AddConsumeTopics(t.evidence.Plan.InputTopics...)
		}
	}
	var workerDone chan struct{}
	if t.processor != nil {
		workerDone = make(chan struct{})
		go func() {
			defer close(workerDone)
			t.runBatches()
		}()
	}
	for t.ctx.Err() == nil {
		fetches := t.group.PollFetches(t.ctx)
		if t.ctx.Err() == nil && len(fetches.Errors()) != 0 {
			t.stop(ErrConsume)
		}
	}
	// 先确保原生组不再发出分配回调，再回收生产者及身份登记。
	t.group.Close()
	t.retireProducer()
	t.mu.Lock()
	eager := t.eager
	t.eager = nil
	t.mu.Unlock()
	if eager != nil {
		eager.producer.Close()
	}
	if workerDone != nil {
		// 业务回调退出前继续占用组和稳定身份，避免新旧执行者在进程内重叠。
		<-workerDone
	}
	t.source.consumerMu.Lock()
	transactionIdentities.Lock()
	delete(transactionIdentities.active, t.identity)
	delete(t.source.transactions, t.evidence.Plan.Group)
	t.mu.Lock()
	t.snapshot.Closed = true
	close(t.done)
	t.mu.Unlock()
	transactionIdentities.Unlock()
	t.source.consumerMu.Unlock()
}

// stop 业务作用：立即撤销公开事务资格并中断正在等待的原生操作。
// 参数说明：
// - failure：导致事务退出的原因，主动关闭时为空。
// 返回：无返回值。原生客户端退出之前仍保有组和身份登记。
func (t *assignedTransaction) stop(failure error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.snapshot.Closing {
		// 关闭只能撤销新准入，已经发出的原生裁决仍须保留最终的未知或 fencing 状态。
		if t.snapshot.Err == nil && (errors.Is(failure, ErrTransactionCommitUnknown) ||
			errors.Is(failure, ErrTransactionAbortUnknown) || errors.Is(failure, ErrTransactionFenced)) {
			t.snapshot.Err = failure
		}
		return
	}
	t.snapshot.Closing = true
	t.snapshot.Err = failure
	t.snapshot.Joined = false
	t.snapshot.Assigned = false
	t.snapshot.Ready = false
	t.snapshot.NextOffset = -1
	t.snapshot.Positions = nil
	t.cancel()
}

// onAssigned 业务作用：只发布真实分配中每个物理输入的稳定起点，候补模式在这里才取得生产身份。
// 参数说明：
// - client：目前受原生协调器管控的组客户端。
// - partitions：当前调度由 broker 下发的分配。
// 返回：无返回值。候补空分配先发布成员状态，实际拥有分区才初始化生产者。
func (t *assignedTransaction) onAssigned(_ context.Context, client *kgo.Client, partitions map[string][]int32) {
	t.mu.Lock()
	if t.snapshot.Closing {
		t.mu.Unlock()
		return
	}
	t.snapshot.Joined = true
	positions, err := t.assignmentPositions(partitions)
	if err != nil {
		t.mu.Unlock()
		t.stop(err)
		return
	}
	if len(positions) == 0 {
		t.mu.Unlock()
		return
	}
	t.snapshot.Assignment++
	epoch := t.snapshot.Assignment
	t.snapshot.Assigned = true
	eager := t.eager
	t.eager = nil
	t.mu.Unlock()
	member, generation := client.GroupMetadata()
	producer, starts, err := t.initialize(member, generation, positions, eager)
	switch {
	case errors.Is(err, errTransactionRebalanced):
		// 当前分配不再有权打开工作通道，等待原生组报告下一次真实分配。
		t.retireProducer()
	case err != nil:
		t.stop(err)
	default:
		t.mu.Lock()
		if t.snapshot.Closing || t.source.admission.Load() {
			t.mu.Unlock()
			producer.producer.Close()
			return
		}
		// 只在稳定组位点确认后公开这次分配的资格。
		ctx, cancel := context.WithCancel(t.ctx)
		t.lease = &transactionAssignmentLease{
			transactionNativeProducer: producer,
			ctx:                       ctx,
			cancel:                    cancel,
			member:                    member,
			generation:                generation,
			epoch:                     epoch,
			starts:                    starts,
		}
		t.snapshot.Ready = true
		t.snapshot.Positions = make([]TransactionPosition, len(starts))
		for i, position := range starts {
			t.snapshot.Positions[i] = TransactionPosition{
				ConsumerPartition: position.ConsumerPartition,
				NextOffset:        position.Offset,
			}
		}
		if t.assignmentBound {
			t.snapshot.NextOffset = starts[0].Offset
		}
		t.mu.Unlock()
		select {
		case t.changed <- struct{}{}:
		default:
		}
	}
}

// assignmentPositions 业务作用：把原生组实际分配冻结为当前计划内的有序唯一分区。
// 参数说明：
// - partitions：当前实际组回调返回的分配。
// 返回：属于全部批准输入的分区。候补模式拒绝任何超出唯一 0 分区的分配。
func (t *assignedTransaction) assignmentPositions(partitions map[string][]int32) ([]ConsumerPartition, error) {
	var positions []ConsumerPartition
	for topic, entries := range partitions {
		if _, ok := slices.BinarySearch(t.evidence.Plan.InputTopics, topic); !ok {
			return nil, ErrTransactionTopology
		}
		evidence := t.topicEvidence(topic)
		for _, partition := range entries {
			if partition < 0 || partition >= evidence.PartitionCount {
				return nil, ErrTransactionTopology
			}
			positions = append(positions, ConsumerPartition{
				Topic:     topic,
				Partition: partition,
			})
		}
	}
	slices.SortFunc(positions, compareTransactionPartition)
	for i := 1; i < len(positions); i++ {
		if positions[i] == positions[i-1] {
			return nil, ErrTransactionTopology
		}
	}
	if t.assignmentBound && len(positions) > 1 {
		return nil, ErrTransactionTopology
	}
	return positions, nil
}

// compareTransactionPartition 业务作用：使事务分区及组位点使用一致的主题和分区顺序。
// 参数说明：
// - first：待定位的输入或输出分区。
// - second：参与比较的分区。
// 返回：先按主题名，再按实际分区号排序的比较结果。
func compareTransactionPartition(first, second ConsumerPartition) int {
	if diff := cmp.Compare(first.Topic, second.Topic); diff != 0 {
		return diff
	}
	return cmp.Compare(first.Partition, second.Partition)
}

// topicEvidence 业务作用：从已经核验的计划读取主题的固定物理代次。
// 参数说明：
// - topic：已批准的输入或输出主题名。
// 返回：该主题实际代次与分区数量，未登记时返回空证据。
func (t *assignedTransaction) topicEvidence(topic string) TransactionTopicEvidence {
	index, ok := slices.BinarySearchFunc(t.evidence.Topics, topic, func(item TransactionTopicEvidence, name string) int {
		return cmp.Compare(item.Topic, name)
	})
	if !ok {
		return TransactionTopicEvidence{}
	}
	return t.evidence.Topics[index]
}

// onRevoked 业务作用：撤销旧分配的生产资格并归还原生生产者。
// 参数说明: 无。
// 返回：无返回值。新分配必须重新执行 fencing 才能可用。
func (t *assignedTransaction) onRevoked(_ context.Context, _ *kgo.Client, _ map[string][]int32) {
	t.retireProducer()
}

// retireProducer 业务作用：让本地事务状态与已撤销的 Kafka 组代次同步失效。
// 参数说明: 无。
// 返回：无返回值。原生产者关闭后，该实例才能为下一次分配取得新身份。
func (t *assignedTransaction) retireProducer() {
	t.mu.Lock()
	// 先撤销旧代次可见状态，再关闭客户端，避免失权期间继续使用旧生产者。
	t.snapshot.Joined = false
	t.snapshot.Assigned = false
	t.snapshot.Ready = false
	t.snapshot.NextOffset = -1
	t.snapshot.Positions = nil
	lease := t.lease
	t.lease = nil
	if lease != nil {
		lease.cancel()
	}
	t.mu.Unlock()
	if lease != nil {
		lease.mu.Lock()
		lease.producer.Close()
		lease.mu.Unlock()
	}
}

// prepareEagerProducer 业务作用：在通用事务加入组前裁决同一稳定身份的前任事务。
// 参数说明: 无。
// 返回：准备完成后由首个实际分配接管生产者。关闭或原生状态未确认时不启动订阅。
func (t *assignedTransaction) prepareEagerProducer() error {
	ctx, cancel := context.WithTimeout(t.ctx, t.operation)
	defer cancel()
	client, err := t.newTransactionProducer(ctx)
	if err != nil {
		return err
	}
	native, err := loadTransactionProducer(ctx, client)
	if err != nil {
		client.Close()
		return err
	}
	t.mu.Lock()
	t.eager = &native
	t.mu.Unlock()
	return nil
}

// initialize 业务作用：在实际分配上使用新生产身份，并统一核验每个输入的稳定起点。
// 参数说明：
// - member：实际组成员标识。
// - generation：这次真实集群分配的组代次。
// - positions：当前确切输入分区，任一项失权会丢弃全部结果。
// - eager：通用模式初始化阶段生成且尚未被分配使用的生产者。
// 返回：当前代次的生产者与完整稳定起点。身份、组权威或前任裁决不能确认时不发布结果。
func (t *assignedTransaction) initialize(member string, generation int32, positions []ConsumerPartition,
	eager *transactionNativeProducer) (_ transactionNativeProducer, _ []FixedPartitionPosition, result error) {
	ctx, cancel := context.WithTimeout(t.ctx, t.operation)
	defer cancel()
	var client *kgo.Client
	defer func() {
		if result != nil && client != nil {
			client.Close()
		}
	}()
	var native transactionNativeProducer
	if eager != nil {
		client, native = eager.producer, *eager
		if err := t.verifyTransactionTopology(ctx, client); err != nil {
			return transactionNativeProducer{}, nil, err
		}
	} else {
		var err error
		client, err = t.newTransactionProducer(ctx)
		if err != nil {
			return transactionNativeProducer{}, nil, err
		}
		// 空分配不触及前任。候补和后继代次须先让协调器确认当前权威。
		if err := t.checkMember(ctx, client, member, generation); err != nil {
			return transactionNativeProducer{}, nil, err
		}
		native, err = loadTransactionProducer(ctx, client)
		if err != nil {
			return transactionNativeProducer{}, nil, err
		}
	}
	// fencing 可能裁决前任晚到的组提交，必须此时重新读取全部实际稳定位置。
	starts := make([]FixedPartitionPosition, len(positions))
	for i, partition := range positions {
		start, err := t.resolveStart(ctx, client, partition)
		if err != nil {
			return transactionNativeProducer{}, nil, err
		}
		starts[i] = start
	}
	// 原生操作等待期间协调器可能已开始再平衡，失权时不发布不完整的分配。
	if err := t.checkMember(ctx, client, member, generation); err != nil {
		return transactionNativeProducer{}, nil, err
	}
	return native, starts, nil
}

// newTransactionProducer 业务作用：构造仅能在同一批准 Kafka 集群取得事务身份的原生生产者。
// 参数说明：
// - ctx：查询原生物理拓扑的期限。
// 返回：核验范围后的未取得身份客户端；失败时归还连接。
func (t *assignedTransaction) newTransactionProducer(ctx context.Context) (*kgo.Client, error) {
	plan := t.evidence.Plan
	options := t.clientOptions("producer")
	options = append(options,
		kgo.TransactionalID(t.identity.id),
		kgo.TransactionTimeout(time.Duration(plan.Limits.TransactionTimeoutMillis)*time.Millisecond),
		kgo.MaxVersions(transactionAPIVersions()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		// Kafka 批次及每个头的变长编码也占原生空间，避免它们计入业务正文预算。
		kgo.ProducerBatchMaxBytes(int32(max(1<<20, plan.Limits.MaxOutputBytes+(4<<10)))),
	)
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, ErrTransactionConfig
	}
	if err := t.verifyTransactionTopology(ctx, client); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

// verifyTransactionTopology 业务作用：确认原事务合同的实际集群及全部主题代次从启动后未改变。
// 参数说明：
// - ctx：一轮核验的共同原生期限。
// - client：与固定来源相连的 Kafka 客户端。
// 返回：合同完整仍有效时成功，扩容或同名替换后拒绝采用旧合同。
func (t *assignedTransaction) verifyTransactionTopology(ctx context.Context, client *kgo.Client) error {
	plan := t.evidence.Plan
	actual, err := inspectTransactionTopics(ctx, client, plan, transactionPlanTopics(plan), t.assignmentBound)
	if err != nil {
		return err
	}
	if !slices.Equal(actual, t.evidence.Topics) {
		return ErrTransactionTopology
	}
	return nil
}

// loadTransactionProducer 业务作用：由已物理核验的生产者取得当前稳定事务身份的实际 Kafka epoch。
// 参数说明：
// - ctx：InitProducerId 的原生预算。
// - client：通过物理拓扑复验的独立 Kafka 客户端。
// 返回：原生 producer ID 和 epoch，初始化无法确认时拒绝发布。
func loadTransactionProducer(ctx context.Context, client *kgo.Client) (transactionNativeProducer, error) {
	id, epoch, err := client.ProducerID(ctx)
	if err != nil {
		if errors.Is(nativeTransactionError(err), ErrTransactionFenced) {
			return transactionNativeProducer{}, ErrTransactionFenced
		}
		return transactionNativeProducer{}, ErrTransactionInit
	}
	return transactionNativeProducer{
		producer: client,
		identity: transactionProducerIdentity{
			id:    id,
			epoch: epoch,
		},
	}, nil
}

// resolveStart 业务作用：读取当前物理输入分区的稳定组提交及 read_committed 边界。
// 参数说明：
// - ctx：fencing 后剩余的原生操作预算。
// - client：刚完成前任事务裁决的当前来源客户端。
// - partition：当前实际组分配中的一个物理输入。
// 返回：落在保留且已稳定范围内的起点，组缺少提交时采用显式首次政策。
func (t *assignedTransaction) resolveStart(ctx context.Context, client *kgo.Client, partition ConsumerPartition) (FixedPartitionPosition, error) {
	before, err := inspectPartition(ctx, client, partition.Topic, partition.Partition)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	if before.bounds.ClusterID != t.identity.cluster {
		return FixedPartitionPosition{}, ErrTransactionIsolation
	}
	evidence := t.topicEvidence(partition.Topic)
	if before.bounds.PartitionCount != evidence.PartitionCount || before.bounds.TopicID != evidence.TopicID {
		return FixedPartitionPosition{}, ErrTransactionTopology
	}
	offset, err := readFixedCommit(ctx, client, t.evidence.Plan.Group, partition, before.bounds.TopicID)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	after, err := inspectPartition(ctx, client, partition.Topic, partition.Partition)
	if err != nil {
		return FixedPartitionPosition{}, err
	}
	// 组位点的解释依赖物理主题代次，期间重建或扩容不能继承之前的读位置。
	if before.bounds.ClusterID != after.bounds.ClusterID || before.bounds.TopicID != after.bounds.TopicID ||
		before.bounds.PartitionCount != after.bounds.PartitionCount {
		return FixedPartitionPosition{}, ErrTransactionTopology
	}
	if offset == -1 {
		if t.missing == ConsumerEarliest {
			offset = after.bounds.BeginningOffset
		} else {
			// 在末尾启动时仍必须保留尚未裁决的输入，使用 LSO 避免越过它们。
			offset = after.bounds.StableEndOffset
		}
	}
	if offset < after.bounds.BeginningOffset || offset > after.bounds.StableEndOffset {
		return FixedPartitionPosition{}, ErrFixedOffset
	}
	return FixedPartitionPosition{
		ConsumerPartition: partition,
		ClusterID:         after.bounds.ClusterID,
		TopicID:           after.bounds.TopicID,
		PartitionCount:    after.bounds.PartitionCount,
		LeaderEpoch:       after.leader.epoch,
		BeginningOffset:   after.bounds.BeginningOffset,
		Offset:            offset,
	}, nil
}

// checkMember 业务作用：让 Kafka 协调器验证事务组成员及代次仍有权使用当前分配。
// 参数说明：
// - ctx：本次物理验证的上下文。
// - client：已固定来源的原生客户端。
// - member：真实组成员标识。
// - generation：依据组分配取得的代次。
// 返回：协调器接受成员和代次后成功，确定再平衡与未知协调器结果分别返回。
func (t *assignedTransaction) checkMember(ctx context.Context, client *kgo.Client, member string, generation int32) error {
	if t.source.admission.Load() {
		return ErrClosed
	}
	if member == "" || generation < 0 {
		return errTransactionRebalanced
	}
	request := kmsg.NewPtrHeartbeatRequest()
	request.Group = t.evidence.Plan.Group
	request.MemberID = member
	request.Generation = generation
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return ErrTransactionInit
	}
	switch kerr.ErrorForCode(response.ErrorCode) {
	case nil:
		return nil
	case kerr.RebalanceInProgress, kerr.IllegalGeneration, kerr.UnknownMemberID:
		return errTransactionRebalanced
	default:
		return ErrTransactionInit
	}
}
