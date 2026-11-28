package nafka

import (
	"context"
	"errors"
	"slices"

	proto "nasa/naws-proto"
)

var (
	ErrConsumerRoute   = errors.New("Kafka consumer record has no registered route")
	ErrConsumerHandler = errors.New("Kafka consumer handler did not complete successfully")
)

type consumerRouteKey struct {
	topic string
	event string
}

type consumerRouteHandler func(context.Context, ConsumerRecord, WireRoute) error

// ConsumerExecutionMode 固定类型化回调的顺序域。零值按分区保持交付顺序。
type ConsumerExecutionMode uint8

const (
	ConsumerPartitionOrdered ConsumerExecutionMode = iota
	ConsumerKeyOrdered
)

// ConsumerRoute 固定一个业务主题和事件的编码及处理函数。
type ConsumerRoute struct {
	key         consumerRouteKey
	handle      consumerRouteHandler
	batch       *consumerBatchRoute
	tombstone   consumerRouteHandler
	execution   ConsumerExecutionMode
	ackMode     ConsumerAckMode
	passthrough bool
}

// WithExecutionMode 业务作用：为业务路由选择分区或原始 key 的顺序域。
// 参数说明：
// - mode：同分区串行，或同 key 串行且 null key 作为分区屏障。
// 返回：保留原主题、事件及解码的独立路由；非法模式或空路由被拒绝。
func (r ConsumerRoute) WithExecutionMode(mode ConsumerExecutionMode) (ConsumerRoute, error) {
	if r.handle == nil && r.batch == nil || mode > ConsumerKeyOrdered ||
		(r.batch != nil || r.passthrough) && mode != ConsumerPartitionOrdered {
		return ConsumerRoute{}, ErrConfig
	}
	r.execution = mode
	return r, nil
}

// NewPassthroughConsumerRoute 业务作用：按确切主题和事件登记单条原文回调，保持线路正文不变。
// 参数说明：
// - topic：该回调负责的确切 Kafka 主题。
// - event：该回调匹配的精确事件；空值选择 DEFAULT。
// - handle：接收独立原文、key、顺序头及当前组确认槽的业务回调。
// 返回：分区有序路由；无效声明或空回调返回 ErrConfig。
func NewPassthroughConsumerRoute(topic, event string, handle func(context.Context, ConsumerRecord) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	invoke := func(ctx context.Context, record ConsumerRecord, _ WireRoute) error {
		return passthroughConsumerResult(handle(ctx, record))
	}
	route, err := newConsumerRoute(topic, event, invoke)
	if err != nil {
		return ConsumerRoute{}, err
	}
	route.tombstone = invoke
	route.passthrough = true
	return route, nil
}

// WithTombstoneHandler 业务作用：为接收真实 Kafka null 的路由声明独立删除标记处理。
// 参数说明：
// - handle：处理原始 key、头和删除语义的业务回调。
// 返回：独立路由，沿用原确认及顺序域。无常规路由或未提供回调时拒绝。
func (r ConsumerRoute) WithTombstoneHandler(handle func(context.Context, ConsumerRecord) error) (ConsumerRoute, error) {
	if r.handle == nil && (r.batch == nil || r.batch.decode == nil) || handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	r.tombstone = func(ctx context.Context, record ConsumerRecord, _ WireRoute) error {
		return consumerHandlerResult(handle(ctx, record))
	}
	return r, nil
}

// NewRawConsumerRoute 业务作用：登记原始字节路由，保留 null 与空正文。
// 参数说明：
// - topic：此处理器负责的 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - handle：处理已确认原始 bytes 的业务函数。
// 返回：可纳入组配置的冻结路由，非法主题、事件或空处理函数返回 ErrConfig。
func NewRawConsumerRoute(topic, event string, handle func(context.Context, ConsumerRecord, []byte) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	route, err := newConsumerRoute(topic, event, func(ctx context.Context, record ConsumerRecord, route WireRoute) error {
		payload, err := DecodeRaw(route, record.Value)
		if err != nil {
			return err
		}
		return consumerHandlerResult(handle(ctx, record, payload))
	})
	if err != nil {
		return ConsumerRoute{}, err
	}
	return route.WithTombstoneHandler(func(ctx context.Context, record ConsumerRecord) error {
		return handle(ctx, record, nil)
	})
}

// NewJSONConsumerRoute 业务作用：登记使用确切 JSON 业务类型的单条处理路由。
// 参数说明：
// - topic：此处理器负责的 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - handle：处理成功解码后的业务对象。
// 返回：冻结路由，无法验证声明或无处理函数时返回 ErrConfig。
func NewJSONConsumerRoute[T any](topic, event string, handle func(context.Context, ConsumerRecord, T) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	return newConsumerRoute(topic, event, func(ctx context.Context, record ConsumerRecord, route WireRoute) error {
		payload, err := callConsumerDecoder(func() (T, error) {
			return DecodeJSON[T](route, record.Value)
		})
		if err != nil {
			return err
		}
		return consumerHandlerResult(handle(ctx, record, payload))
	})
}

// NewProtocolConsumerRoute 业务作用：登记一个按指定 ProtocolBytes 模式解码的类型化处理路由。
// 参数说明：
// - topic：此处理器负责的 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - mode：处理器固定使用的 naws-proto 模式。
// - decode：业务类型解码器。
// - handle：处理已解出的指定类型。
// 返回：冻结路由；未知模式或缺少处理函数时拒绝。
func NewProtocolConsumerRoute[T any](topic, event string, mode proto.Mode, decode func(proto.Mode, []byte) (T, error),
	handle func(context.Context, ConsumerRecord, T) error) (ConsumerRoute, error) {
	if wireModeName(mode) == "" || decode == nil || handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	return newConsumerRoute(topic, event, func(ctx context.Context, record ConsumerRecord, route WireRoute) error {
		payload, err := callConsumerDecoder(func() (T, error) {
			return DecodeProtocolBytes(route, record.Value, mode, decode)
		})
		if err != nil {
			return err
		}
		return consumerHandlerResult(handle(ctx, record, payload))
	})
}

// newConsumerRoute 业务作用：冻结一个 topic/event 及其处理路径，保持发布和查找使用同一身份规则。
// 参数说明：
// - topic：该处理器的确切主题。
// - event：精确业务事件。
// - handle：已固定编解码的数据面处理入口。
// 返回：可供关闭域内派发的独立路由或 ErrConfig。
func newConsumerRoute(topic, event string, handle consumerRouteHandler) (ConsumerRoute, error) {
	if event == "" {
		event = DefaultEvent
	}
	if !kafkaIdentity(topic, 249) || !validEvent(event) {
		return ConsumerRoute{}, ErrConfig
	}
	return ConsumerRoute{
		key: consumerRouteKey{
			topic: topic,
			event: event,
		},
		handle: handle,
	}, nil
}

// freezeConsumerRoutes 业务作用：在启动组前核对完整路由表，防止同一 Kafka 记录落入多个处理器。
// 参数说明：
// - topics：该组冻结的排序主题范围。
// - routes：当前组声明的全部处理器。
// 返回：按确切 topic/event 的私有索引及预取方式，拒绝重复、越界及冲突的顺序声明。
func freezeConsumerRoutes(topics []string, routes []ConsumerRoute) (map[consumerRouteKey]ConsumerRoute, bool, bool, error) {
	if len(routes) == 0 {
		return nil, false, false, nil
	}
	if len(routes) > 4096 {
		return nil, false, false, ErrCapacity
	}
	frozen := make(map[consumerRouteKey]ConsumerRoute, len(routes))
	var keyOrdered, batched, passthrough bool
	for _, route := range routes {
		_, allowed := slices.BinarySearch(topics, route.key.topic)
		_, duplicate := frozen[route.key]
		if !allowed || duplicate || route.handle == nil && route.batch == nil {
			return nil, false, false, ErrConfig
		}
		if len(frozen) != 0 && passthrough != route.passthrough {
			// 同一组使用一种输入合同，防止无解码路径与类型化处置竞争同组位点。
			return nil, false, false, ErrConfig
		}
		frozen[route.key] = route
		keyOrdered = keyOrdered || route.execution == ConsumerKeyOrdered
		batched = batched || route.batch != nil
		passthrough = route.passthrough
	}
	if keyOrdered && batched {
		return nil, false, false, ErrConfig
	}
	return frozen, keyOrdered, batched, nil
}

// DispatchNext 业务作用：依路由声明保持分区或 key 顺序，只有实际处理成功且仍有分区权限时确认。
// 参数说明：
// - ctx：当前拉取和处理共用的取消范围。
// 返回：已处理并本地确认的原记录；失败时返回原记录和脱敏分类，交付位置保留未确认。
func (g *ConsumerGroup) DispatchNext(ctx context.Context) (ConsumerRecord, error) {
	if g == nil || g.state == nil {
		return ConsumerRecord{}, ErrClosed
	}
	if ctx == nil {
		return ConsumerRecord{}, ErrConfig
	}
	s := g.state
	if len(s.routes) == 0 || s.batchPrefetch != 0 {
		return ConsumerRecord{}, ErrConsumerRoute
	}
	record, err := g.next(ctx, true)
	if err != nil {
		return ConsumerRecord{}, err
	}
	defer s.finishDispatch(record.receipt)
	return g.dispatchRecord(ctx, record)
}

// dispatchRecord 业务作用：执行已取得顺序域的单条路由或输入处置。
// 参数说明：
// - ctx：本次分派的业务取消范围。
// - record：仍由当前分配持有处理权的原文。
// 返回：保留原凭据及实际分派结果，失权时不确认。
func (g *ConsumerGroup) dispatchRecord(ctx context.Context, record ConsumerRecord) (ConsumerRecord, error) {
	s := g.state
	assignment, err := s.dispatchAuthority(record)
	if err != nil {
		return record, err
	}
	handlerContext, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(assignment, cancel)
	defer stop()
	if record.batchDecodeErr != nil {
		return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.InvalidRecord, DeadLetterInvalidRecord, record.batchDecodeErr)
	}
	declaration, err := ParseWireRoute(record.Headers)
	if err != nil {
		return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.InvalidRecord, DeadLetterInvalidRecord, err)
	}
	route := s.routes[consumerRouteKey{
		topic: record.Topic,
		event: declaration.Event(),
	}]
	if route.handle == nil && route.batch == nil {
		return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.Unmatched, DeadLetterUnmatched, ErrConsumerRoute)
	}
	if record.Value == nil {
		if s.config.Tombstones != ConsumerTombstoneDeliver {
			return record, g.applyDispatchPolicy(handlerContext, assignment, record,
				ConsumerRecordPolicy(s.config.Tombstones), DeadLetterTombstone, ErrTombstone)
		}
		if route.tombstone == nil {
			return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.InvalidRecord, DeadLetterInvalidRecord, ErrTombstone)
		}
		// Kafka null 没有编码正文。冻结路由的删除标记处理仍受同一确认和分配约束。
		route.handle = route.tombstone
	}
	if route.batch != nil && route.handle == nil {
		// 可分批的有效原文已经由批入口处理。此处保留无效正文的原输入处置。
		return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.InvalidRecord, DeadLetterInvalidRecord, ErrPayloadFormat)
	}
	record, err = s.invokeConsumerRoute(handlerContext, assignment, record, declaration, route)
	if err != nil {
		switch err {
		case ErrPassthroughSkip:
			// 明确安全跳过由框架在原组权威内处置，回调的临时手动标记已经封存。
			return record, g.applyDispatchPolicy(handlerContext, assignment, record, ConsumerRecordSkip, DeadLetterInvalidRecord, err)
		case ErrPassthroughInvalid:
			return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.InvalidRecord, DeadLetterInvalidRecord, err)
		case ErrPassthroughHalt:
			return record, g.applyDispatchPolicy(handlerContext, assignment, record, ConsumerRecordHalt, DeadLetterInvalidRecord, err)
		case ErrPassthroughFatal:
			return record, s.stopPassthroughGroup(handlerContext, assignment, record)
		}
		if errors.Is(err, ErrPayloadFormat) || errors.Is(err, ErrPayloadDecoding) {
			return record, g.applyDispatchPolicy(handlerContext, assignment, record, s.config.InvalidRecord, DeadLetterInvalidRecord, err)
		}
		var reason DeadLetterReason
		switch {
		case errors.Is(err, ErrConsumerRequestDeadLetter):
			reason = DeadLetterHandlerRequested
		case s.retry.DeadLetterOnExhaustion && errors.Is(err, ErrConsumerRetryExhausted):
			reason = DeadLetterHandlerFailed
		}
		if reason != "" {
			return record, s.resolveDispatchDeadLetter(handlerContext, assignment, record, reason, err)
		}
		return record, err
	}
	return record, g.acknowledge(ctx, record, true, &route)
}

// deliverableIndex 业务作用：在组锁内为原文读取或有序派发选择下一条可交付的原文。
// 参数说明：
// - dispatch：是否选取可开始新回调的分区。
// 返回：选中的队列下标；待确认容量已满或当前没有可交付记录时返回 -1。
func (s *consumerState) deliverableIndex(dispatch bool) int {
	if len(s.queue) == 0 || s.keyPrefetch == 0 && s.pending >= s.config.MaxPending {
		return -1
	}
	if !dispatch {
		for index, item := range s.queue {
			if _, paused := s.operatorPaused[item.record.ConsumerPartition]; paused {
				continue
			}
			if s.canRetain(item.size) {
				return index
			}
			break
		}
		return -1
	}
	for index, item := range s.queue {
		partition := item.record.ConsumerPartition
		if _, paused := s.operatorPaused[partition]; paused {
			continue
		}
		active := s.dispatching[partition]
		if active[item.order] != nil || active[consumerDispatchOrder{}] != nil || !item.order.keyed && len(active) != 0 {
			continue
		}
		if s.dispatchBlocked[partition] != nil ||
			s.deadLetterJob != nil && s.deadLetterJob.automatic && s.deadLetterJob.origin.partition == partition {
			// 自动死信未解决的分区必须保留毒消息位置，直到实际确认或当代责任被撤销。
			continue
		}
		var reserve int
		if s.keyPrefetch != 0 {
			var eligible bool
			reserve, eligible = s.precedingDispatch(item)
			if !eligible {
				continue
			}
		}
		if s.canRetain(item.size+reserve) && item.size+reserve <= s.config.MaxBytes-s.dispatchBytes {
			return index
		}
	}
	return -1
}

// syncConsumerFetch 业务作用：唯一拉取者合并操作方暂停、容量和派发保护，避免任一原因被提前解除。
// 参数说明：
// - paused：上轮已应用到当前 Kafka 客户端的分区集合。
// 返回：本轮应用后的暂停集合，所有暂停原因解除且有容量的分区可继续拉取。
func (s *consumerState) syncConsumerFetch(paused map[ConsumerPartition]struct{}) map[ConsumerPartition]struct{} {
	s.mu.Lock()
	if len(s.routes) == 0 && len(s.operatorPaused) == 0 && len(paused) == 0 {
		s.mu.Unlock()
		return nil
	}
	wanted := s.consumerFetchPausesLocked()
	s.mu.Unlock()

	pause := make(map[string][]int32)
	resume := make(map[string][]int32)
	for partition := range wanted {
		if _, alreadyPaused := paused[partition]; !alreadyPaused {
			pause[partition.Topic] = append(pause[partition.Topic], partition.Partition)
		}
	}
	for partition := range paused {
		if _, stillNeeded := wanted[partition]; !stillNeeded {
			resume[partition.Topic] = append(resume[partition.Topic], partition.Partition)
		}
	}
	// 先应用当前暂停，再恢复已解除所有原因的分区，避免暂停窗口内继续累积原文。
	if len(pause) != 0 {
		s.client.PauseFetchPartitions(pause)
	}
	if len(resume) != 0 {
		s.client.ResumeFetchPartitions(resume)
	}
	return wanted
}

// consumerFetchPausesLocked 业务作用：按分区合并全部当前拉取暂停原因，供原拉取者及观察端复用。
// 参数说明: 无。
// 返回：去重的暂停目标。调用者持有组锁，旧代次尚未收尾的外部责任仍可限制后继拉取。
func (s *consumerState) consumerFetchPausesLocked() map[ConsumerPartition]struct{} {
	wanted := make(map[ConsumerPartition]struct{}, len(s.operatorPaused)+len(s.dispatching)+len(s.dispatchBlocked))
	for partition := range s.operatorPaused {
		// 原生暂停可在分配前登记，先带入保留的操作方意图，防止新会话第一次拉取提前接管原文。
		if _, assigned := s.partitions[partition]; assigned || s.partitions == nil {
			wanted[partition] = struct{}{}
		}
	}
	if len(s.routes) != 0 {
		queuedKeys := make(map[ConsumerPartition]int)
		for _, queued := range s.queue {
			partition := queued.record.ConsumerPartition
			if !queued.order.keyed {
				if s.batchPrefetch == 0 {
					wanted[partition] = struct{}{}
					continue
				}
			}
			queuedKeys[partition]++
			if queuedKeys[partition] >= max(s.keyPrefetch, s.batchPrefetch) {
				wanted[partition] = struct{}{}
			}
		}
	}
	for partition, active := range s.dispatching {
		// 分区屏障仍在运行时保留暂停。同分区其它独立 key 可占用有界等待额度。
		if active[consumerDispatchOrder{}] != nil {
			wanted[partition] = struct{}{}
		}
	}
	for partition := range s.dispatchBlocked {
		wanted[partition] = struct{}{}
	}
	if s.deadLetterJob != nil && s.deadLetterJob.automatic {
		// 本地重新取得分区时仍须等待旧代已经接管的死信真实退出。
		wanted[s.deadLetterJob.origin.partition] = struct{}{}
	}
	return wanted
}

// dispatchAuthority 业务作用：在执行业务处理前复验原始记录仍属于当前物理分配。
// 参数说明：
// - record：刚由组交付的原样记录。
// 返回：随 Kafka 分配失权而取消的上下文，旧成员、关闭或无凭据的记录一律拒绝。
func (s *consumerState) dispatchAuthority(record ConsumerRecord) (context.Context, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return nil, ErrClosed
	}
	if s.assignmentContext == nil || s.currentReceipt(record) == nil {
		return nil, ErrConsumerAssignment
	}
	return s.assignmentContext, nil
}

// revokeDispatch 业务作用：在组锁内先取消旧分配的业务范围，随后才允许新代次路由生效。
// 参数说明: 无。
// 返回：无返回值。旧代次继续运行的处理函数没有确认资格。
func (s *consumerState) revokeDispatch() {
	if s.cancelAssignment != nil {
		// 让正在处理的业务尽快退出；最终确认仍须检查真实代次。
		s.cancelAssignment()
		s.cancelAssignment = nil
		s.assignmentContext = nil
	}
}

// callConsumerRoute 业务作用：把业务 panic 收敛为未成功处理的结果，保留原位点的重投资格。
// 参数说明：
// - ctx：当前来源和分配所允许的处理范围。
// - record：业务元数据及原文。
// - route：已核实的线路声明。
// - handle：冻结的解码及处理入口。
// 返回：业务处理结果或脱敏的 ErrConsumerHandler。
func callConsumerRoute(ctx context.Context, record ConsumerRecord, route WireRoute, handle consumerRouteHandler) (err error) {
	finished := false
	defer func() {
		if !finished {
			recover()
			err = ErrConsumerHandler
		}
	}()
	err = handle(ctx, record, route)
	finished = true
	return err
}
