package nafka

import (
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

// AssignedTransaction 持有受管单分区事务组，只有实际获得分配的实例才拥有事务生产者。
type AssignedTransaction struct {
	state *assignedTransaction
}

// AssignedTransactionSnapshot 记录组分配和完成 fencing 后可使用的稳定起点。
type AssignedTransactionSnapshot struct {
	TransactionalID  string
	Group            string
	Partition        ConsumerPartition
	Assignment       uint64
	Joined           bool
	Assigned         bool
	Ready            bool
	NextOffset       int64
	CommittedBatches uint64
	CommittedInputs  uint64
	CommittedOutputs uint64
	Closing          bool
	Closed           bool
	Err              error
}

type assignedTransaction struct {
	source    *sourceState
	evidence  TransactionPlanEvidence
	missing   ConsumerStart
	identity  transactionIdentityKey
	operation time.Duration
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	group     *kgo.Client
	processor TransactionProcessor
	changed   chan struct{}
	mu        sync.Mutex
	lease     *transactionAssignmentLease
	snapshot  AssignedTransactionSnapshot
}

type transactionAssignmentLease struct {
	ctx        context.Context
	cancel     context.CancelFunc
	producer   *kgo.Client
	identity   transactionProducerIdentity
	member     string
	generation int32
	epoch      uint64
	partition  ConsumerPartition
	mu         sync.Mutex
}

// StartAssignedTransaction 业务作用：启动等待唯一 Kafka 分区的事务组，候补实例保持真实成员资格。
// 参数说明：
// - ctx：启动前读取完整物理配置的上下文，不支配之后的组生命周期。
// - plan：限定 Kafka 来源、集群、唯一输入主题及输出范围的事务合同。
// - missing：没有稳定组提交时从 ConsumerEarliest 或 ConsumerLatest 开始。
// 返回：受来源管理的句柄。物理配置、组或稳定身份冲突时拒绝启动。
func (s *Source) StartAssignedTransaction(ctx context.Context, plan TransactionPlan, missing ConsumerStart) (*AssignedTransaction, error) {
	return s.startAssignedTransaction(ctx, plan, missing, nil)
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
	return s.startAssignedTransaction(ctx, plan, missing, processor)
}

// startAssignedTransaction 业务作用：让受管事务处理与仅等待分配的句柄共用独占组和稳定身份。
// 参数说明：
// - ctx：完成物理准入的等待范围。
// - plan：同集群的单输入事务合同。
// - missing：没有稳定提交时采用的读取规则。
// - processor：可选同步业务处理器。
// 返回：成功登记的事务组，关闭或组、身份及容量不符时拒绝。
func (s *Source) startAssignedTransaction(ctx context.Context, plan TransactionPlan, missing ConsumerStart,
	processor TransactionProcessor) (*AssignedTransaction, error) {
	if missing != ConsumerEarliest && missing != ConsumerLatest {
		return nil, ErrTransactionConfig
	}
	evidence, err := s.VerifyAssignedTransactionPlan(ctx, plan)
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
		source:    state,
		evidence:  evidence,
		missing:   missing,
		identity:  identity,
		operation: budget,
		ctx:       lifetime,
		cancel:    cancel,
		done:      make(chan struct{}),
		processor: processor,
		changed:   make(chan struct{}, 1),
		snapshot: AssignedTransactionSnapshot{
			TransactionalID: identity.id,
			Group:           group,
			Partition:       ConsumerPartition{Topic: evidence.Plan.InputTopics[0]},
			NextOffset:      -1,
		},
	}
	options := t.clientOptions("group")
	options = append(options,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(t.snapshot.Partition.Topic),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.DisableAutoCommit(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.MetadataMaxAge(5*time.Second),
		kgo.OnPartitionsAssigned(t.onAssigned),
		kgo.OnPartitionsRevoked(t.onRevoked),
		kgo.OnPartitionsLost(t.onRevoked),
	)
	client, err := kgo.NewClient(options...)
	if err != nil {
		cancel()
		return nil, ErrTransactionConfig
	}
	t.group = client
	// 组客户端只维护实际分配。读取必须由事务工作者从 fencing 后确认的稳定位置开始。
	client.PauseFetchTopics(t.snapshot.Partition.Topic)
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
// 返回：当前独立快照。没有可用分配时 NextOffset 为 -1。
func (t *AssignedTransaction) Snapshot() AssignedTransactionSnapshot {
	if t == nil || t.state == nil {
		return AssignedTransactionSnapshot{NextOffset: -1, Closed: true}
	}
	state := t.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.snapshot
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
	t.cancel()
}

// onAssigned 业务作用：在 broker 分配唯一输入分区后才尝试取得稳定生产身份。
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
	expected := t.snapshot.Partition
	t.snapshot.Joined = true
	if len(partitions) == 0 {
		t.mu.Unlock()
		return
	}
	actual := partitions[expected.Topic]
	if len(partitions) != 1 || len(actual) != 1 || actual[0] != expected.Partition {
		t.mu.Unlock()
		// 分区扩容或协调器分配与计划不符时，拒绝在分区子集上取得独占事务身份。
		t.stop(ErrTransactionTopology)
		return
	}
	t.snapshot.Assignment++
	epoch := t.snapshot.Assignment
	t.snapshot.Assigned = true
	t.mu.Unlock()
	member, generation := client.GroupMetadata()
	producer, identity, offset, err := t.initialize(member, generation, expected)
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
			producer.Close()
			return
		}
		// 只在稳定组位点确认后公开这次分配的资格。
		ctx, cancel := context.WithCancel(t.ctx)
		t.lease = &transactionAssignmentLease{
			ctx:        ctx,
			cancel:     cancel,
			producer:   producer,
			identity:   identity,
			member:     member,
			generation: generation,
			epoch:      epoch,
			partition:  expected,
		}
		t.snapshot.Ready = true
		t.snapshot.NextOffset = offset
		t.mu.Unlock()
		select {
		case t.changed <- struct{}{}:
		default:
		}
	}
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

// initialize 业务作用：对新分配重建生产者身份，裁决前任事务后读取组稳定位置。
// 参数说明：
// - member：实际组成员标识。
// - generation：这次真实集群分配的组代次。
// - partition：计划中的唯一输入分区。
// 返回：当前代次的生产者与稳定起点。身份、组权威或前任裁决不能确认时不返回生产者。
func (t *assignedTransaction) initialize(member string, generation int32, partition ConsumerPartition) (_ *kgo.Client,
	_ transactionProducerIdentity, _ int64, result error) {
	ctx, cancel := context.WithTimeout(t.ctx, t.operation)
	defer cancel()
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
	invalid := transactionProducerIdentity{}
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, invalid, -1, ErrTransactionConfig
	}
	defer func() {
		if result != nil {
			client.Close()
		}
	}()
	names := transactionPlanTopics(plan)
	actual, err := inspectTransactionTopics(ctx, client, plan, names, true)
	if err != nil {
		return nil, invalid, -1, err
	}
	if !slices.Equal(actual, t.evidence.Topics) {
		return nil, invalid, -1, ErrTransactionTopology
	}
	// 用真实协调器确认分配代次后才发送 InitProducerId，空分配不会触及现任身份。
	if err := t.checkMember(ctx, client, member, generation); err != nil {
		return nil, invalid, -1, err
	}
	id, epoch, err := client.ProducerID(ctx)
	if err != nil {
		return nil, invalid, -1, ErrTransactionInit
	}
	// fencing 可能裁决前任晚到的组提交，必须此时重新读取稳定位置。
	offset, err := t.resolveStart(ctx, client, partition)
	if err != nil {
		return nil, invalid, -1, err
	}
	// 原生操作等待期间协调器可能已开始再平衡，失权时丢弃刚创建的生产者。
	if err := t.checkMember(ctx, client, member, generation); err != nil {
		return nil, invalid, -1, err
	}
	return client, transactionProducerIdentity{id: id, epoch: epoch}, offset, nil
}

// resolveStart 业务作用：读取当前物理输入分区的稳定组提交及 read_committed 边界。
// 参数说明：
// - ctx：fencing 后剩余的原生操作预算。
// - client：刚完成前任事务裁决的当前来源客户端。
// - partition：候补计划唯一的物理输入坐标。
// 返回：落在保留且已稳定范围内的起点，组缺少提交时采用显式首次政策。
func (t *assignedTransaction) resolveStart(ctx context.Context, client *kgo.Client, partition ConsumerPartition) (int64, error) {
	before, err := inspectPartition(ctx, client, partition.Topic, partition.Partition)
	if err != nil {
		return -1, err
	}
	if before.bounds.ClusterID != t.identity.cluster {
		return -1, ErrTransactionIsolation
	}
	if before.bounds.PartitionCount != 1 {
		return -1, ErrTransactionTopology
	}
	for _, topic := range t.evidence.Topics {
		if topic.Topic == partition.Topic && topic.TopicID != before.bounds.TopicID {
			return -1, ErrTransactionTopology
		}
	}
	offset, err := readFixedCommit(ctx, client, t.evidence.Plan.Group, partition, before.bounds.TopicID)
	if err != nil {
		return -1, err
	}
	after, err := inspectPartition(ctx, client, partition.Topic, partition.Partition)
	if err != nil {
		return -1, err
	}
	// 组位点的解释依赖物理主题代次，期间重建或扩容不能继承之前的读位置。
	if before.bounds.ClusterID != after.bounds.ClusterID || before.bounds.TopicID != after.bounds.TopicID ||
		before.bounds.PartitionCount != after.bounds.PartitionCount {
		return -1, ErrTransactionTopology
	}
	if offset == -1 {
		if t.missing == ConsumerEarliest {
			return after.bounds.BeginningOffset, nil
		}
		// 在末尾启动时仍必须保留尚未裁决的输入，使用 LSO 避免越过它们。
		return after.bounds.StableEndOffset, nil
	}
	if offset < after.bounds.BeginningOffset || offset > after.bounds.StableEndOffset {
		return -1, ErrFixedOffset
	}
	return offset, nil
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
