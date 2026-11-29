package nafka

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"nasa/natelemetry"
)

var (
	ErrConsumerOwned = errors.New("Kafka consumer group already has an owner")
	ErrConsume       = errors.New("Kafka group consumption failed")
)

// ConsumerStart 选择消费组没有已提交位置时的起始行为。
type ConsumerStart uint8

const (
	ConsumerLatest ConsumerStart = iota
	ConsumerEarliest
	ConsumerCommitted
)

const defaultConsumerMaxBytes = 8 << 20

// ConsumerConfig 确定当前来源的唯一消费组、订阅范围、起点和原文队列容量。
type ConsumerConfig struct {
	Group         string
	Broadcast     *ConsumerBroadcastConfig
	Topics        []string
	Start         ConsumerStart
	MaxRecords    int
	MaxBytes      int
	MaxPending    int
	Routes        []ConsumerRoute
	DeadLetter    *DeadLetterConfig
	Retry         *ConsumerRetryConfig
	Recovery      *ConsumerRecoveryConfig
	Unmatched     ConsumerRecordPolicy
	InvalidRecord ConsumerRecordPolicy
	Tombstones    ConsumerTombstonePolicy
	// SpanRecorder 为本组的实际回调选择记录器，零值沿用分派上下文内的记录器。
	SpanRecorder natelemetry.SpanRecorder
}

// ConsumerGroup 拥有绑定到单个 Kafka 来源的订阅组。
type ConsumerGroup struct {
	state *consumerState
}

// ConsumerPartition 是当前 Kafka group assignment 中的确切分区。
type ConsumerPartition struct {
	Topic     string
	Partition int32
}

// ConsumerRecord 是当前分配代次交付的原始 Kafka 记录。
type ConsumerRecord struct {
	CommittedRecord
	ConsumerPartition
	Assignment      uint64
	DeliveryAttempt uint32
	RetryAttempt    uint32
	receipt         *processingReceipt
	ack             *consumerAckSlot
	batchDecodeErr  error
}

// ConsumerSnapshot 记录实际分配、缓冲容量及关闭状态。
type ConsumerSnapshot struct {
	Group         string
	Partitions    []ConsumerPartition
	Assignment    uint64
	Records       int
	Bytes         int
	Pending       int
	Handling      int
	RetainedBytes int
	Joined        bool
	Closing       bool
	Closed        bool

	// LastPollAt 是本次实际分配下最近一次正常轮询完成的时刻，尚无证据时为零。
	LastPollAt time.Time
	// PausedPartitions 是当前分配上由调用方暂停的分区。
	PausedPartitions []ConsumerPartition
	// Subscriptions 是普通组已经接受的订阅，实际生效范围由 Partitions 表示。
	Subscriptions []string
}

type queuedConsumerRecord struct {
	record      ConsumerRecord
	size        int
	leaderEpoch int32
	topicID     [16]byte
	order       consumerDispatchOrder
}

type consumerState struct {
	source         *sourceState
	config         ConsumerConfig
	client         *kgo.Client
	ctx            context.Context
	cancel         context.CancelFunc
	done           chan struct{}
	requestTimeout time.Duration
	routes         map[consumerRouteKey]ConsumerRoute
	keyPrefetch    int
	batchPrefetch  int
	fixed          *fixedConsumerPlan
	deadLetter     *deadLetterPlan
	retry          ConsumerRetryConfig
	recovery       ConsumerRecoveryConfig

	mu                  sync.Mutex
	partitions          map[ConsumerPartition]struct{}
	subscriptions       []string
	subscriptionPending bool
	operatorPaused      map[ConsumerPartition]struct{}
	nextPositions       map[ConsumerPartition]consumerPositionProof
	seeking             *consumerSeek
	assignment          uint64
	lastPollAt          time.Time
	queue               []queuedConsumerRecord
	bytes               int
	closing             bool
	closed              bool
	recovering          bool
	retiring            bool
	fixedResume         map[ConsumerPartition]fixedRecoveryPosition
	latestCandidate     *consumerLatestAssignment
	latestFloors        map[ConsumerPartition]consumerLatestFloor
	failure             error
	changed             chan struct{}
	assignmentContext   context.Context
	cancelAssignment    context.CancelFunc
	member              groupGeneration
	progress            map[ConsumerPartition]*partitionProgress
	pending             int
	dispatching         map[ConsumerPartition]map[consumerDispatchOrder]*processingReceipt
	handling            int
	dispatchBytes       int
	batchDecodeRecords  int
	batchDecodeBytes    int
	committing          *offsetCommit
	commitMetrics       consumerCommitMetrics
	lifecycleMetrics    consumerLifecycleMetrics
	traceMetrics        consumerTraceMetrics
	routeMetrics        map[consumerRouteKey]consumerRouteMetrics
	retryMetrics        map[string]uint64
	controlMetrics      map[ConsumerControlOutcome]uint64
	deadLetterJob       *deadLetterWork
	dispatchBlocked     map[ConsumerPartition]map[*processingReceipt]bool
	retained            int
}

// StartConsumer 业务作用：让目录按精确来源登记并拥有一个真实普通消费组。
// 参数说明：
// - name：目录中声明的 Kafka 来源名称。
// - config：该来源允许的组名、订阅范围及消费规则。
// 返回：该来源接管的原消费组；停止、无此来源或已有同名 owner 时拒绝。
func (r *Sources) StartConsumer(name string, config ConsumerConfig) (*ConsumerGroup, error) {
	handle, err := r.Source(name)
	if err != nil {
		return nil, err
	}
	return handle.source.StartConsumer(config)
}

// StartConsumer 业务作用：为固定来源的确切 group.id 建立唯一、独立的 Kafka 物理消费客户端。
// 参数说明：
// - config：所属来源允许的 topic、group.id、首次位点和原文容量。
// 返回：源内唯一组句柄；重复、关闭、配置错配或资源超额时拒绝，分配由实际 broker 协调。
func (s *Source) StartConsumer(config ConsumerConfig) (*ConsumerGroup, error) {
	return s.startConsumer(config, nil)
}

// startConsumer 业务作用：让订阅组和固定组共用实际来源准入、回调和停机责任。
// 参数说明：
// - config：所属来源允许的主题、组和业务配置。
// - fixed：若启用固定消费，为已核对的完整分区及起点。
// 返回：唯一组句柄，固定计划不完整、组冲突或底层构造失败时拒绝。
func (s *Source) startConsumer(config ConsumerConfig, fixed *fixedConsumerPlan) (*ConsumerGroup, error) {
	if s == nil || s.state == nil {
		return nil, ErrClosed
	}
	source := s.state
	lane := source.lanes[DefaultLane].state
	config, err := consumerConfig(config, lane.topics, source.consumerGroups)
	if err != nil {
		return nil, err
	}
	routes, keyOrdered, batched, err := freezeConsumerRoutes(config.Topics, config.Routes)
	if err != nil {
		return nil, err
	}
	if len(routes) == 0 && (config.Unmatched != ConsumerRecordReport ||
		config.InvalidRecord != ConsumerRecordReport || config.Tombstones != ConsumerTombstoneDeliver) {
		return nil, ErrConfig
	}
	keyPrefetch := 0
	if keyOrdered {
		// 给其它分区留出等待量，避免单热点 key 占满已观察队列。
		keyPrefetch = max(1, min(config.MaxRecords, config.MaxPending)/2)
	}
	batchPrefetch := 0
	if batched {
		// 按分区保留有界等待量，为其它分区留下接受交付的空间。
		batchPrefetch = max(1, min(config.MaxRecords, config.MaxPending)/2)
	}
	config.Routes = nil
	retry, err := freezeConsumerRetry(config.Retry, len(routes) != 0)
	if err != nil {
		return nil, err
	}
	config.Retry = nil
	recovery, err := freezeConsumerRecovery(config.Recovery)
	if err != nil {
		return nil, err
	}
	config.Recovery = nil
	deadLetter, err := freezeDeadLetter(source.lanes, config, lane.topics)
	if err != nil {
		return nil, err
	}
	if deadLetter == nil && (retry.DeadLetterOnExhaustion ||
		config.Unmatched == ConsumerRecordDeadLetter || config.InvalidRecord == ConsumerRecordDeadLetter ||
		config.Tombstones == ConsumerTombstoneDeadLetter) {
		return nil, ErrConfig
	}
	config.DeadLetter = nil
	source.consumerMu.Lock()
	defer source.consumerMu.Unlock()
	if source.admission.Load() {
		return nil, ErrClosed
	}
	if source.consumers[config.Group] != nil || source.transactions[config.Group] != nil {
		// 同一组只能由一种提交机制拥有，否则消费位点可能绕过 Kafka 事务。
		return nil, ErrConsumerOwned
	}
	if len(source.consumers) >= 64 {
		return nil, ErrCapacity
	}
	ctx, cancel := context.WithCancel(context.Background())
	state := &consumerState{
		source:         source,
		config:         config,
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
		changed:        make(chan struct{}),
		requestTimeout: lane.config.RequestTimeout,
		routes:         routes,
		keyPrefetch:    keyPrefetch,
		batchPrefetch:  batchPrefetch,
		fixed:          fixed,
		deadLetter:     deadLetter,
		retry:          retry,
		recovery:       recovery,
		subscriptions:  config.Topics,
	}
	client, err := state.newConsumerClient()
	if err != nil {
		cancel()
		return nil, ErrConfig
	}
	if source.admission.Load() {
		// 构造期间来源可能已经关闭准入，无订阅的候选无需入组即可安全退出。
		cancel()
		client.CloseAllowingRebalance()
		return nil, ErrClosed
	}
	if source.consumers == nil {
		source.consumers = make(map[string]*consumerState)
	}
	// 先锁定来源中的组身份，再开放订阅，避免 Kafka 在组 owner 登记之前报告实际分配。
	source.consumers[config.Group] = state
	state.mu.Lock()
	state.client = client
	incrementKafkaMetric(&state.lifecycleMetrics.sessions)
	// 先安装原生句柄。分配回调使用同一组锁复验该句柄，不能读到尚未发布的会话。
	client.AddConsumeTopics(config.Topics...)
	state.mu.Unlock()
	go state.run()
	return &ConsumerGroup{state: state}, nil
}

// newConsumerClient 业务作用：使用同一来源身份建立尚未订阅主题的 Kafka 客户端。
// 参数说明: 无。
// 返回：配置了组身份和分配策略的原生客户端。安装到原 owner 之后才允许启用订阅。
func (s *consumerState) newConsumerClient() (*kgo.Client, error) {
	config := s.config
	lane := s.source.lanes[DefaultLane].state
	start := kgo.NewOffset().AtEnd()
	switch config.Start {
	case ConsumerEarliest:
		start = kgo.NewOffset().AtStart()
	case ConsumerCommitted:
		start = kgo.NewOffset().AtCommitted()
	}
	networkTimeout := min(10*time.Second, lane.config.RequestTimeout)
	fetchBytes, err := config.PartitionFetchLimit()
	if err != nil {
		return nil, err
	}
	options := []kgo.Opt{
		kgo.ClientID("nasa-" + s.source.name + "-consumer"),
		kgo.ConsumerGroup(config.Group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(s.onAssigned),
		kgo.OnPartitionsRevoked(s.onRevoked),
		kgo.OnPartitionsLost(s.onLost),
		kgo.ConsumeStartOffset(start),
		// 一个历史提交位置失效后不得自动跳到其他位置，留给业务决定如何恢复。
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxBytes(int32(fetchBytes)),
		kgo.FetchMaxPartitionBytes(int32(fetchBytes)),
		kgo.FetchMaxWait(200 * time.Millisecond),
		kgo.MaxConcurrentFetches(1),
		kgo.BrokerMaxReadBytes(72 << 20),
		kgo.MaxDecompressBatchBytes(maxCommittedPageBytes),
		kgo.DialTimeout(networkTimeout),
		kgo.RequestTimeoutOverhead(networkTimeout),
	}
	balancer := kgo.RangeBalancer()
	if s.fixed != nil {
		balancer = fixedGroupBalancer{
			GroupBalancer: balancer,
			plan:          s.fixed,
		}
		options = append(options, kgo.AdjustFetchOffsetsFn(s.adjustFixedOffsets))
	} else if config.Start == ConsumerLatest {
		options = append(options, kgo.AdjustFetchOffsetsFn(s.adjustLatestOffsets))
	} else {
		options = append(options, kgo.AdjustFetchOffsetsFn(s.observeConsumerStarts))
	}
	options = append(options, kgo.Balancers(balancer))
	return newKafkaClient(lane.config, options...)
}

// PartitionFetchLimit 业务作用：为消费客户端及上层主题装配提供相同的单次分区拉取字节设置。
// 参数说明: 无。
// 返回：按实际消费缓冲配置计算的原生拉取额度。缓冲容量非法时拒绝；额度不构成消费缓冲或 broker 单批硬上限。
func (c ConsumerConfig) PartitionFetchLimit() (int, error) {
	capacity := c.MaxBytes
	if capacity == 0 {
		capacity = defaultConsumerMaxBytes
	}
	if capacity < 64 || capacity > maxCommittedPageBytes {
		return 0, ErrConfig
	}
	return max(64<<10, min(4<<20, capacity)), nil
}

// consumerConfig 业务作用：冻结来源允许的订阅表和真实 group.id，拒绝可能被原生客户端改写的身份。
// 参数说明：
// - config：业务消费参数。
// - sourceTopics：来源已冻结的主题范围。
// - defaults：来源冻结的默认命名组及广播身份。
// 返回：独立的已核对配置，否则返回 ErrConfig。
func consumerConfig(config ConsumerConfig, sourceTopics map[string]struct{}, defaults consumerGroupDefaults) (ConsumerConfig, error) {
	group, err := config.resolveGroup(defaults)
	if err != nil ||
		len(config.Topics) == 0 || len(config.Topics) > 256 || config.Start > ConsumerCommitted ||
		config.Unmatched > ConsumerRecordDeadLetter || config.InvalidRecord > ConsumerRecordDeadLetter ||
		config.Tombstones > ConsumerTombstoneDeadLetter {
		return ConsumerConfig{}, ErrConfig
	}
	config.Group = group
	config.Broadcast = nil
	if config.MaxRecords == 0 {
		config.MaxRecords = 256
	}
	if config.MaxBytes == 0 {
		config.MaxBytes = defaultConsumerMaxBytes
	}
	if config.MaxPending == 0 {
		config.MaxPending = 256
	}
	if config.MaxRecords < 1 || config.MaxRecords > 4096 || config.MaxBytes < 64 ||
		config.MaxBytes > maxCommittedPageBytes || config.MaxPending < 1 || config.MaxPending > 4096 {
		return ConsumerConfig{}, ErrConfig
	}
	config.Topics = slices.Clone(config.Topics)
	slices.Sort(config.Topics)
	for i, topic := range config.Topics {
		if _, ok := sourceTopics[topic]; !ok || i > 0 && topic == config.Topics[i-1] {
			return ConsumerConfig{}, ErrConfig
		}
	}
	return config, nil
}

// validConsumerGroup 业务作用：让订阅、固定分配及位点查询统一使用确切的 Kafka 组身份。
// 参数说明：
// - group：业务提供的原始组名。
// 返回：可按原文字节使用的合法非空身份。
func validConsumerGroup(group string) bool {
	return group != "" && utf8.ValidString(group) && !blankEvent(group) && len(group) <= 1024 &&
		group[0] > 0x20 && group[len(group)-1] > 0x20 && !strings.ContainsRune(group, 0)
}

// ValidateConsumerGroup 业务作用：为上层管理和启动计划使用消费与位点查询相同的原组身份约束。
// 参数说明：
// - group：业务实际使用的完整组名。
// 返回：可原样交给 Kafka 的组名通过，不改写原文，不构造客户端。
func ValidateConsumerGroup(group string) error {
	if !validConsumerGroup(group) {
		return ErrConfig
	}
	return nil
}

// onAssigned 业务作用：在真实分配后发布新的消费代次，旧代次的原文不能从队列交付。
// 参数说明：
// - client：收到分配的原生会话，用于读取同代初始位置。
// - assignments：Kafka assignor 完整分配的 topic 与分区。
// 返回：无返回值。清理旧分配并通知当前等待方。
func (s *consumerState) onAssigned(_ context.Context, client *kgo.Client, assignments map[string][]int32) {
	s.mu.Lock()
	// 旧物理会话退役时仍可能报告分配，不能用它重新打开已经撤销的订阅。
	if s.closing || s.retiring || s.client != client || s.source.admission.Load() {
		s.mu.Unlock()
		return
	}
	topics := s.subscriptions
	s.mu.Unlock()
	member, generation := client.GroupMetadata()
	if member == "" || generation < 0 {
		s.rejectAssignment(client, ErrConsume)
		return
	}
	partitions := make(map[ConsumerPartition]struct{})
	limit := 4096
	if s.fixed != nil {
		limit = len(s.fixed.positions)
	}
	for topic, partitionIDs := range assignments {
		if _, allowed := slices.BinarySearch(topics, topic); !allowed {
			// 分配信息越过冻结的主题范围时停止新交付，避免其他来源的记录进入本组。
			s.rejectAssignment(client, ErrConsume)
			return
		}
		for _, partition := range partitionIDs {
			coordinate := ConsumerPartition{
				Topic:     topic,
				Partition: partition,
			}
			if _, duplicate := partitions[coordinate]; duplicate || partition < 0 {
				s.rejectAssignment(client, ErrConsume)
				return
			}
			if len(partitions) == limit {
				s.rejectAssignment(client, ErrCapacity)
				return
			}
			partitions[coordinate] = struct{}{}
		}
	}
	if s.fixed != nil {
		if !s.fixed.matches(partitions) {
			// 固定组有竞争成员或实际分配缺少分区时，不能发布一个局部 owner。
			s.rejectAssignment(client, ErrConsumerOwned)
		}
		// 固定组直到起点再次通过物理身份与保留检查才发布分配。
		return
	}
	authority := groupGeneration{
		member:     member,
		generation: generation,
	}
	if s.config.Start == ConsumerLatest && len(partitions) != 0 {
		s.stageLatestAssignment(client, partitions, authority)
		return
	}
	s.replaceAssignment(partitions, authority)
}

// rejectAssignment 业务作用：当原生分配越过消费合同，只允许当前会话触发保护停机。
// 参数说明：
// - client：报告无效分配的原生会话。
// - failure：无法授权该分配的确切原因。
// 返回：无返回值。已退役会话的晚到事件不影响现行的恢复责任。
func (s *consumerState) rejectAssignment(client *kgo.Client, failure error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == client && !s.retiring {
		s.stopLocked(failure)
	}
}

// onRevoked 业务作用：撤销当前交付权，固定组在协调器正常再平衡时交还独占资格。
// 参数说明：
// - client：收到撤销的原生会话，用于忽略已退役会话的收尾回调。
// 返回：无返回值。原代次原文留给仍有权的消费者读取。
func (s *consumerState) onRevoked(_ context.Context, client *kgo.Client, _ map[string][]int32) {
	if s.fixed != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.retiring && s.client == client {
			// 主动再平衡可能已有竞争成员，原固定组不可借自动重建与其争夺分配。
			s.stopLocked(ErrConsumerAssignment)
		}
		return
	}
	s.replaceAssignment(nil, groupGeneration{})
}

// onLost 业务作用：原生会话意外失效时立即撤销分区权威，并阻止旧客户端自行重新发布固定分配。
// 参数说明：
// - client：报告会话失效的原生客户端。
// 返回：无返回值。原会话错误仍交给 poll 区分瞬时与永久失败，固定组不得继续使用旧位点提交。
func (s *consumerState) onLost(_ context.Context, client *kgo.Client, _ map[string][]int32) {
	if s.fixed == nil {
		s.replaceAssignment(nil, groupGeneration{})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.retiring || s.client != client {
		return
	}
	// 只有 owner 完成旧会话排干并构造新会话，才可以解除这里的分配发布门禁。
	s.retiring = true
	s.replaceAssignmentLocked(nil, groupGeneration{})
}

// replaceAssignment 业务作用：同步切换当前分区身份，丢弃对应旧分配尚未交付的原文。
// 参数说明：
// - partitions：新取得的完整分配；nil 表示当前失去全部分区。
// - member：真实 Kafka 组成员与 generation。
// 返回：无返回值。未打开或已经退出的 owner 不重新取得业务路由。
func (s *consumerState) replaceAssignment(partitions map[ConsumerPartition]struct{}, member groupGeneration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.retiring || s.source.admission.Load() {
		return
	}
	s.replaceAssignmentLocked(partitions, member)
}

// replaceAssignmentLocked 业务作用：在原组锁内撤销旧分配，再原子安装新会话可用的真实分配。
// 参数说明：
// - partitions：本次有效的分配；nil 表示撤销全部分区。
// - member：本次的原生权威，撤销时为零值。
// 返回：无返回值。旧分配的任何凭据不能继续授权业务或推进位点。
func (s *consumerState) replaceAssignmentLocked(partitions map[ConsumerPartition]struct{}, member groupGeneration) {
	// 先清理旧分配下的缓冲，再发布新代次，避免已经撤销的分区继续进入业务入口。
	s.revokeDispatch()
	s.latestCandidate = nil
	if partitions != nil && len(s.routes) != 0 {
		s.assignmentContext, s.cancelAssignment = context.WithCancel(s.ctx)
	}
	s.assignment++
	// 新分配必须取得自己的轮询证据，旧代次的时间不能延长本次运行资格。
	s.lastPollAt = time.Time{}
	s.partitions = partitions
	s.nextPositions = nil
	if s.seeking != nil {
		s.finishConsumerSeek(s.seeking, ErrConsumerAssignment)
	}
	if partitions != nil {
		// 临时撤权先保留操作方意图，真实新分配确定后才删去不再归本组的坐标。
		for coordinate := range s.operatorPaused {
			if _, assigned := partitions[coordinate]; !assigned {
				delete(s.operatorPaused, coordinate)
			}
		}
	}
	s.queue = nil
	s.bytes = 0
	s.member = member
	if member.member != "" {
		s.recovering = false
	}
	s.releaseRetiredEvidence()
	s.dispatchBlocked = nil
	s.progress = nil
	s.pending = 0
	s.notify()
}

// run 业务作用：由唯一组 owner 串行持有物理会话并跟随实际拉取，关闭或危险失败时回收组身份。
// 参数说明: 无。
// 返回：无返回值。先回收真实消费者，再释放相同组名的本地占用。
func (s *consumerState) run() {
	failure := s.runConsumerSessions()
	s.stop(failure)
	s.drainConsumerSession()
	s.mu.Lock()
	s.closed = true
	s.notify()
	s.mu.Unlock()
	s.source.consumerMu.Lock()
	// 连接与组会话实际退出后才归还组名，避免新的 owner 与旧 worker 重叠。
	delete(s.source.consumers, s.config.Group)
	close(s.done)
	s.source.consumerMu.Unlock()
}

// pollConsumerSession 业务作用：在当前物理会话内维护消费及原分配的暂停状态。
// 参数说明: 无。
// 返回：当次会话实际退出的原因或应用已请求停止。
func (s *consumerState) pollConsumerSession() error {
	var paused map[ConsumerPartition]struct{}
	for s.ctx.Err() == nil {
		if s.hasPendingSubscription() {
			return errConsumerSubscriptionsChanged
		}
		s.applyPendingConsumerSeek(nil)
		paused = s.syncConsumerFetch(paused)
		if err := s.poll(); err != nil {
			return err
		}
	}
	return nil
}

// drainConsumerSession 业务作用：在物理会话退出前等接管的远端责任，在新分配发布前等旧业务回调真正结束。
// 参数说明: 无。
// 返回：无返回值。仅原组 worker 调用，同一会话接管的确认和回调没有遗留时才返回。
func (s *consumerState) drainConsumerSession() {
	s.mu.Lock()
	committing := s.committing
	deadLetter := s.deadLetterJob
	s.mu.Unlock()
	if committing != nil {
		// 已接管的实际提交必须先收到明确回执或未知结果，再关旧消费者连接。
		<-committing.done
	}
	if deadLetter != nil {
		// 死信的实网投递退出后才释放消费来源，保留原组的确认边界。
		<-deadLetter.done
	}
	if s.client != nil {
		s.client.CloseAllowingRebalance()
	}
	s.mu.Lock()
	for s.handling != 0 {
		// 用户处理函数可能晚于取消退出；离组以后仍保留原 owner，不能让新组重叠处理。
		changed := s.changed
		s.mu.Unlock()
		<-changed
		s.mu.Lock()
	}
	s.client = nil
	s.mu.Unlock()
}

// poll 业务作用：只把一次真实拉取中仍处于当前分配的记录转交给受限原文队列。
// 参数说明: 无。
// 返回：成功或可以继续等待时为 nil；容量或 Kafka 无法继续时返回分类错误。
func (s *consumerState) poll() error {
	wait, cancel := context.WithTimeout(s.ctx, 250*time.Millisecond)
	batch := s.client.PollRecords(wait, 1)
	// 短时间冻结原分配，仅取得记录的真实归属；不允许队列或业务等待阻塞 rebalance。
	var record *kgo.Record
	var topicID [16]byte
	records := batch.Records()
	s.mu.Lock()
	owner := s.assignment
	if len(records) == 1 {
		candidate := records[0]
		key := ConsumerPartition{
			Topic:     candidate.Topic,
			Partition: candidate.Partition,
		}
		if _, ok := s.partitions[key]; ok && !s.closing && !s.source.admission.Load() {
			record = candidate
		}
	}
	s.mu.Unlock()
	if record != nil {
		batch.EachTopic(func(topic kgo.FetchTopic) {
			if topic.Topic == record.Topic {
				topicID = topic.TopicID
			}
		})
	}
	observed := time.Now()
	s.client.AllowRebalance()
	cancel()
	transient := false
	for _, fetchErr := range batch.Errors() {
		if fetchErr.Err != context.Canceled && fetchErr.Err != context.DeadlineExceeded {
			if errors.Is(fetchErr.Err, ErrReadIdentity) {
				return ErrReadIdentity
			}
			if transientConsumerSessionError(fetchErr.Err) {
				transient = true
				continue
			}
			return ErrConsume
		}
	}
	if transient {
		return errConsumerSessionTransient
	}
	if record != nil && s.fixed != nil {
		coordinate := ConsumerPartition{
			Topic:     record.Topic,
			Partition: record.Partition,
		}
		if expected, ok := s.fixed.positions[coordinate]; !ok || expected.TopicID != topicID {
			// Kafka 正文可能来自同名重建主题，拒绝把它交给原固定计划。
			return ErrReadIdentity
		}
	}
	s.observePoll(owner, observed)
	if record == nil {
		return nil
	}
	return s.enqueue(record, owner, topicID)
}

// observePoll 业务作用：将正常轮询的进展归于仍持有该轮分配的原组，不把失权后的返回当成恢复。
// 参数说明：
// - assignment：轮询在放行 rebalance 前观察到的实际分配代次。
// - observed：该轮结束时取得的单调时刻。
// 返回：无返回值。代次变化、回收或空分配时保留无证据状态。
func (s *consumerState) observePoll(assignment uint64, observed time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// AllowRebalance 之后可能已被撤权，必须复验同一代次才可以更新其新鲜度。
	if s.assignment == assignment && len(s.partitions) != 0 && s.member.member != "" && !s.closing && !s.source.admission.Load() {
		s.lastPollAt = observed
	}
}

// enqueue 业务作用：在组内按实际原文字节预留容量，回读者失权后不再占用新的应用额度。
// 参数说明：
// - raw：本次原生 Kafka 拉取返回的业务记录。
// - assignment：拉取时实际持有的分配代次。
// - topicID：实际 Kafka Fetch 返回的物理主题身份。
// 返回：成功、失权或停机时返回；记录无法容纳时停止组以保留可重投位置。
func (s *consumerState) enqueue(raw *kgo.Record, assignment uint64, topicID [16]byte) error {
	size, err := committedRecordSize(raw, s.config.MaxBytes)
	coordinate := ConsumerPartition{
		Topic:     raw.Topic,
		Partition: raw.Partition,
	}
	for {
		s.mu.Lock()
		_, owns := s.partitions[coordinate]
		if s.closing || s.source.admission.Load() || s.assignment != assignment || !owns {
			s.mu.Unlock()
			return nil
		}
		floor, hasFloor := s.latestFloors[coordinate]
		if s.fixed == nil && s.config.Start == ConsumerLatest && (!hasFloor || floor.topicID != topicID) {
			// 原冻结位置只适用于同一物理主题，Fetch 中的同名替换不能进入业务队列。
			s.mu.Unlock()
			return ErrReadIdentity
		}
		position := s.nextPositions[coordinate]
		if position.seekEpoch != 0 && position.topicID != topicID {
			// 定位证据属于已核实的 TopicID，不能在同名物理分区替换后沿用该坐标。
			s.mu.Unlock()
			return ErrReadIdentity
		}
		if err != nil || raw.Offset < 0 {
			s.mu.Unlock()
			if err != nil {
				return err
			}
			return ErrConsume
		}
		if s.seeking != nil {
			// 定位可能在本次入队前已登记。等待下一次通知前接管该命令，避免满队列等不到已发出的唤醒。
			s.mu.Unlock()
			if s.applyPendingConsumerSeek(&coordinate) {
				// 原生游标已经替换，旧游标持有但未入队的原文不能重新进入该分区。
				return nil
			}
			continue
		}
		if len(s.queue)+s.batchDecodeRecords < s.config.MaxRecords &&
			size <= s.config.MaxBytes-s.bytes-s.batchDecodeBytes &&
			(s.keyPrefetch == 0 || s.pending < s.config.MaxPending) {
			// 保有实际分配且额度可用时才复制原文，以防关闭后继续排入业务数据。
			item := queuedConsumerRecord{
				record: ConsumerRecord{
					CommittedRecord:   ownCommittedRecord(raw),
					ConsumerPartition: coordinate,
					Assignment:        assignment,
				},
				size:        size,
				leaderEpoch: raw.LeaderEpoch,
				topicID:     topicID,
			}
			if s.keyPrefetch != 0 {
				item.order = s.dispatchOrder(item.record)
				// 先登记 Kafka 实际观察顺序。后到的独立 key 即使先完成，也不能跨过原前缀。
				if err := s.recordProgress(&item); err != nil {
					s.mu.Unlock()
					return err
				}
			}
			s.queue = append(s.queue, item)
			s.bytes += size
			if raw.Offset < math.MaxInt64 {
				position.offset = raw.Offset + 1
				position.topicID = topicID
				s.rememberConsumerPosition(coordinate, position)
			}
			s.notify()
			s.mu.Unlock()
			return nil
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-s.ctx.Done():
			return nil
		case <-changed:
		}
	}
}

// Next 业务作用：从当前分配获取一个有权交付的原始记录，归还被移出的队列额度。
// 参数说明：
// - ctx：等待一次记录的范围。
// 返回：原文与交付代次；按 key 路由的组只允许通过 DispatchNext 交付。
func (g *ConsumerGroup) Next(ctx context.Context) (ConsumerRecord, error) {
	return g.next(ctx, false)
}

// next 业务作用：在组锁内交付当前记录，类型化派发同时取得该分区的独占处理责任。
// 参数说明：
// - ctx：本次等待原文和处理责任的范围。
// - dispatch：是否必须为回调保留分区直到实际退出。
// 返回：属于当前分配的原文；等待取消、容量已用完或原组退场时返回对应状态。
func (g *ConsumerGroup) next(ctx context.Context, dispatch bool) (ConsumerRecord, error) {
	if g == nil || g.state == nil {
		return ConsumerRecord{}, ErrClosed
	}
	if ctx == nil {
		return ConsumerRecord{}, ErrConfig
	}
	s := g.state
	if !dispatch && (s.keyPrefetch != 0 || s.batchPrefetch != 0) {
		return ConsumerRecord{}, ErrConsumerRoute
	}
	for {
		s.mu.Lock()
		if s.closing || s.source.admission.Load() || s.failure != nil {
			err := s.failure
			s.mu.Unlock()
			if err == nil {
				err = ErrClosed
			}
			return ConsumerRecord{}, err
		}
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return ConsumerRecord{}, err
		}
		if dispatch && s.handling >= s.config.MaxPending {
			s.mu.Unlock()
			return ConsumerRecord{}, ErrCapacity
		}
		if index := s.deliverableIndex(dispatch); index >= 0 {
			next := s.queue[index]
			record, err := s.acceptConsumerDelivery(next, dispatch)
			if err != nil {
				s.stopLocked(err)
				s.mu.Unlock()
				return ConsumerRecord{}, err
			}
			if index == 0 {
				s.queue[0] = queuedConsumerRecord{}
				s.queue = s.queue[1:]
			} else {
				s.queue = slices.Delete(s.queue, index, index+1)
			}
			s.bytes -= next.size
			s.notify()
			s.mu.Unlock()
			return record, nil
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ConsumerRecord{}, ctx.Err()
		case <-changed:
		}
	}
}

// acceptConsumerDelivery 业务作用：在组锁内为原文交付登记实际位置及来源证据，保持单条和批量所有权一致。
// 参数说明：
// - item：仍在当前物理分配队列中的原始 Kafka 记录。
// - dispatch：是否同时取得业务处理的原生分区责任。
// 返回：具有原组凭据和必要原文副本的记录，位置无法排列时返回错误。
func (s *consumerState) acceptConsumerDelivery(item queuedConsumerRecord, dispatch bool) (ConsumerRecord, error) {
	if item.record.receipt == nil {
		if err := s.recordProgress(&item); err != nil {
			return ConsumerRecord{}, err
		}
	}
	receipt := item.record.receipt
	receipt.delivered = true
	s.retainEvidence(&item.record, receipt, item.size)
	if dispatch {
		s.startDispatch(receipt)
	}
	return item.record, nil
}

// Snapshot 业务作用：展示当前 broker 分配、原文队列和组资源的退出状态。
// 参数说明: 无。
// 返回：独立有序分区快照；空句柄返回零值。
func (g *ConsumerGroup) Snapshot() ConsumerSnapshot {
	if g == nil || g.state == nil {
		return ConsumerSnapshot{}
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked()
}

// snapshotLocked 业务作用：为普通观察和就绪裁决读取同一当前分配及实际责任。
// 参数说明: 无。
// 返回：独立的分区和队列状态，调用者已经持有组状态锁。
func (s *consumerState) snapshotLocked() ConsumerSnapshot {
	partitions := make([]ConsumerPartition, 0, len(s.partitions))
	var paused []ConsumerPartition
	var subscriptions []string
	var lastPollAt time.Time
	if s.fixed == nil {
		subscriptions = slices.Clone(s.subscriptions)
	}
	closing := s.closing || s.source.admission.Load()
	if !closing {
		lastPollAt = s.lastPollAt
		for coordinate := range s.partitions {
			partitions = append(partitions, coordinate)
			if _, stopped := s.operatorPaused[coordinate]; stopped {
				paused = append(paused, coordinate)
			}
		}
		slices.SortFunc(partitions, compareKafkaPartition)
		slices.SortFunc(paused, compareKafkaPartition)
	}
	return ConsumerSnapshot{
		Group:         s.config.Group,
		Partitions:    partitions,
		Assignment:    s.assignment,
		Records:       len(s.queue),
		Bytes:         s.bytes,
		Pending:       s.pending,
		Handling:      s.handling,
		RetainedBytes: s.retained,
		Joined:        !closing && s.partitions != nil,
		Closing:       closing,
		Closed:        s.closed,
		LastPollAt:    lastPollAt,

		PausedPartitions: paused,
		Subscriptions:    subscriptions,
	}
}

// Close 业务作用：停止本组交付，并等待原物理客户端完成离组和真实退出。
// 参数说明：
// - ctx：本次关闭等待范围。
// 返回：实际退出时成功，否则返回本次等待错误。
func (g *ConsumerGroup) Close(ctx context.Context) error {
	if g == nil || g.state == nil {
		return ErrClosed
	}
	if ctx == nil {
		return ErrConfig
	}
	g.state.stop(nil)
	return waitDone(ctx, g.state.done)
}

// stop 业务作用：同步撤销当前组的原文交付资格并唤醒 owner 和等待方。
// 参数说明：
// - failure：已经确认阻止组继续工作的错误，无错误时为空。
// 返回：无返回值。实际 Kafka 离组仍由原 owner 完成。
func (s *consumerState) stop(failure error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopLocked(failure)
}

// stopLocked 业务作用：在已经持有组状态锁时撤销交付及未发送的提交资格。
// 参数说明：
// - failure：组的脱敏失败原因，可为空。
// 返回：无返回值。已提交给 Kafka 的实际责任仍由原 owner 等待。
func (s *consumerState) stopLocked(failure error) {
	if s.closing {
		return
	}
	// 先撤销分区和队列，再通知等待方，确保已结束的组不能交付旧数据。
	s.closing = true
	s.failure = failure
	s.partitions = nil
	s.operatorPaused = nil
	s.nextPositions = nil
	if s.seeking != nil {
		s.finishConsumerSeek(s.seeking, ErrClosed)
	}
	s.queue = nil
	s.bytes = 0
	s.member = groupGeneration{}
	s.latestCandidate = nil
	s.releaseRetiredEvidence()
	s.dispatchBlocked = nil
	s.progress = nil
	s.pending = 0
	s.revokeDispatch()
	s.cancel()
	s.notify()
}

// notify 业务作用：在锁内通知正在等待分配、额度或关闭变化的所有本地等待方。
// 参数说明: 无。
// 返回：无返回值。当前通知信号关闭并替换为下一次变化的信号。
func (s *consumerState) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// closeConsumers 业务作用：在来源停止准入后排干普通组、事务组、回放及转发的两端责任，再关闭生产通道。
// 参数说明: 无。
// 返回：无返回值。消费、回放及转发的实际客户端、独占权和在途工作均已退出。
func (s *sourceState) closeConsumers() {
	s.consumerMu.Lock()
	groups := make([]*consumerState, 0, len(s.consumers))
	for _, group := range s.consumers {
		groups = append(groups, group)
	}
	transactions := make([]*assignedTransaction, 0, len(s.transactions))
	for _, transaction := range s.transactions {
		transactions = append(transactions, transaction)
	}
	replays := make([]*replayTask, 0, len(s.replays))
	for _, replay := range s.replays {
		replays = append(replays, replay)
	}
	s.consumerMu.Unlock()
	s.transferMu.Lock()
	incoming := make([]*replayTask, 0, len(s.incoming))
	for task := range s.incoming {
		incoming = append(incoming, task)
	}
	s.transferMu.Unlock()
	// 先撤销全部任务的准入再逐一排干，避免相互转发的两个来源在关闭时等待对方尚未收到的停止请求。
	for _, transaction := range transactions {
		transaction.stop(nil)
	}
	for _, group := range groups {
		group.stop(nil)
	}
	for _, replay := range replays {
		replay.stop()
	}
	for _, task := range incoming {
		task.stop()
	}
	for _, group := range groups {
		<-group.done
	}
	for _, transaction := range transactions {
		<-transaction.done
	}
	for _, replay := range replays {
		<-replay.done
	}
	for _, task := range incoming {
		<-task.done
	}
}
