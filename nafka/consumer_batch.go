package nafka

import (
	"context"
	"errors"
	"math"
	"slices"
)

// ConsumerBatchLimits 限制一次原文批交付的记录数及原生证据字节数。
type ConsumerBatchLimits struct {
	MaxRecords int
	MaxBytes   int
}

// NextBatch 业务作用：一次取得同一物理分区在当前队列中的连续可见原文，由业务决定何时确认。
// 参数说明：
// - ctx：等待当前组、分区及容量的取消范围。
// - limits：本次必须满足的正记录与原文字节额度。
// 返回：第一条可交付记录所属分区的有界批，保留实际顺序和原凭据。首条超过批字节时保留原队列。
func (g *ConsumerGroup) NextBatch(ctx context.Context, limits ConsumerBatchLimits) ([]ConsumerRecord, error) {
	return g.nextConsumerBatch(ctx, limits, false)
}

// nextConsumerBatch 业务作用：等待当前实际分配、容量和执行模式允许领取一批原文。
// 参数说明：
// - ctx：等待原文的取消范围。
// - limits：当前批的记录和字节上限。
// - dispatch：是否同时承担框架回调的顺序责任。
// 返回：已从队列移交的记录或实际关闭、取消、容量等分类。
func (g *ConsumerGroup) nextConsumerBatch(ctx context.Context, limits ConsumerBatchLimits, dispatch bool) ([]ConsumerRecord, error) {
	if g == nil || g.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil || limits.MaxRecords < 1 || limits.MaxRecords > maxReplayPartitions ||
		limits.MaxBytes < 1 || limits.MaxBytes > maxCommittedPageBytes {
		return nil, ErrConfig
	}
	s := g.state
	if s.keyPrefetch != 0 || dispatch != (s.batchPrefetch != 0) {
		// 原文读取不能绕过当前配置声明的框架回调责任。
		return nil, ErrConsumerRoute
	}
	for {
		s.mu.Lock()
		if s.closing || s.source.admission.Load() || s.failure != nil {
			err := s.failure
			s.mu.Unlock()
			if err == nil {
				err = ErrClosed
			}
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		records, err := s.takeConsumerBatch(limits, dispatch)
		changed := s.changed
		s.mu.Unlock()
		if err != nil || len(records) != 0 {
			return records, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

// takeConsumerBatch 业务作用：在组锁内从首个可交付分区选择同分区可见连续批，并一次转移原队列责任。
// 参数说明：
// - limits：调用方已经验证的记录与字节额度。
// - dispatch：是否核对批路由并保留本次回调的分区责任。
// 返回：满足共享确认及死信证据容量的原文批。无当前输入时为空，位置证据矛盾时停止组。
func (s *consumerState) takeConsumerBatch(limits ConsumerBatchLimits, dispatch bool) ([]ConsumerRecord, error) {
	first := s.deliverableIndex(dispatch)
	if first < 0 {
		return nil, nil
	}
	origin := s.queue[first]
	if origin.size > limits.MaxBytes {
		// 保留首条记录及相邻位点，允许业务调整批字节额度后继续交付。
		return nil, ErrCapacity
	}
	limit := min(limits.MaxRecords, s.config.MaxPending-s.pending, len(s.queue)-first)
	var route ConsumerRoute
	if dispatch {
		route = s.batchConsumerRoute(origin.record)
		if route.batch == nil {
			limit = 1
		}
		limits.MaxBytes = min(limits.MaxBytes, s.config.MaxBytes-s.dispatchBytes)
	}
	indexes := make([]int, 0, limit)
	var size int
	for index := first; index < len(s.queue) && len(indexes) < limit; index++ {
		item := s.queue[index]
		if item.record.ConsumerPartition != origin.record.ConsumerPartition {
			continue
		}
		if dispatch && index != first && s.batchConsumerRoute(item.record).key != route.key {
			// 不跨越同分区的下一条异类路由或待处置输入，保持源顺序。
			break
		}
		if item.size > limits.MaxBytes-size || !s.canRetain(size+item.size) {
			// 该分区的下一条记录无法保留时结束当前批，避免跨过它取得后面的记录。
			break
		}
		indexes = append(indexes, index)
		size += item.size
	}
	records := make([]ConsumerRecord, 0, len(indexes))
	for _, index := range indexes {
		record, err := s.acceptConsumerDelivery(s.queue[index], false)
		if err != nil {
			// 当前队列不再能证明顺序，释放已准备的凭据并保护组位点，整批不交给调用方。
			s.stopLocked(err)
			return nil, err
		}
		records = append(records, record)
	}
	if dispatch {
		// 先持有分区并标记每条原凭据，再发布给一个回调，阻止并行单独确认。
		s.startDispatch(records[0].receipt)
		for _, record := range records[1:] {
			record.receipt.dispatching = true
			s.dispatchBytes += record.receipt.size
		}
		if route.batch != nil && route.batch.decode != nil {
			// 解码裁决前为原队列保留整批容量，保证未接管的输入可原位继续交付。
			s.batchDecodeRecords += len(records)
			s.batchDecodeBytes += size
		}
	}
	written, selected := 0, 0
	for index, item := range s.queue {
		if selected < len(indexes) && index == indexes[selected] {
			selected++
			continue
		}
		s.queue[written] = item
		written++
	}
	clear(s.queue[written:])
	s.queue = s.queue[:written]
	s.bytes -= size
	s.notify()
	return records, nil
}

// AcknowledgeBatch 业务作用：核对同一分区批中的全部原凭据后一次确认，保留其它未确认记录之前的安全前缀。
// 参数说明：
// - records：一到四千零九十六条同分区、按实际位置升序的记录。
// 返回：全部符合当前分配和死信约束时本地确认。任一异常不推进批的安全前缀。
func (g *ConsumerGroup) AcknowledgeBatch(records []ConsumerRecord) error {
	return g.acknowledgeBatch(context.Background(), records, false)
}

// acknowledgeBatch 业务作用：在单个组锁内重验同分区批的全部原凭据并更新安全前缀。
// 参数说明：
// - ctx：全批确认必须遵守的执行范围。
// - records：按实际交付顺序排列且没有修改位置的原记录。
// - dispatch：是否由持有整批处理责任的框架发起。
// 返回：确认成功时更新本地进度；任一凭据或期限失效时保留原前缀。
func (g *ConsumerGroup) acknowledgeBatch(ctx context.Context, records []ConsumerRecord, dispatch bool) error {
	if g == nil || g.state == nil {
		return ErrClosed
	}
	if len(records) == 0 || len(records) > maxReplayPartitions {
		return ErrConfig
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.acknowledgeBatchLocked(records, dispatch)
}

// acknowledgeBatchLocked 业务作用：在已持有的组锁中核对整批并登记连续前缀，允许回调计数与确认同时记录。
// 参数说明：
// - records：同分区按实际位置排列的非空原凭据。
// - dispatch：是否由框架持有这批回调责任。
// 返回：只有全部凭据仍可用于确认才推进位点。
func (s *consumerState) acknowledgeBatchLocked(records []ConsumerRecord, dispatch bool) error {
	coordinate := records[0].ConsumerPartition
	if s.progress[coordinate] == nil {
		return ErrConsumerAssignment
	}
	receipts := make([]*processingReceipt, 0, len(records))
	for index, record := range records {
		if record.ConsumerPartition != coordinate || index > 0 && record.Offset <= records[index-1].Offset {
			return ErrRecord
		}
		receipt, err := s.checkAcknowledgement(record, dispatch)
		if err != nil {
			return err
		}
		if receipt.deadLetter {
			// 正在等待真实死信回执的凭据不能被同批其它业务确认替代。
			return ErrDeadLetterBusy
		}
		receipts = append(receipts, receipt)
	}
	// 全部凭据已在同锁内复验。写入安全前缀时没有再分配或死信接管可以插入。
	for _, receipt := range receipts {
		if err := s.acknowledgeReceipt(receipt); err != nil {
			s.stopLocked(err)
			return err
		}
	}
	return nil
}

// NewRawBatchConsumerRoute 业务作用：登记同分区、同事件的有序原文字节批处理。
// 参数说明：
// - topic：此处理器负责的确切 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - handle：一次处理所选连续原文的回调，记录保留 Kafka null 与空正文。
// 返回：自动确认的分区顺序路由；声明无效或回调为空时返回 ErrConfig。
func NewRawBatchConsumerRoute(topic, event string, handle func(context.Context, []ConsumerRecord) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	route, err := newConsumerRoute(topic, event, nil)
	if err != nil {
		return ConsumerRoute{}, err
	}
	route.batch = &consumerBatchRoute{
		format: PayloadFormat{Kind: PayloadRaw},
		handle: func(ctx context.Context, records []ConsumerRecord, _ []any) error {
			return handle(ctx, records)
		},
	}
	return route, nil
}

// DispatchBatch 业务作用：交付一个实际分区上的连续同事件批，或沿用原路由执行下一条单条输入。
// 参数说明：
// - ctx：本次候选等待和业务处理的取消范围。
// - limits：本次可交付的记录及原文证据的上限。
// 返回：实际持有的原文及分类。成功时按确认模式推进有效前缀，未确认原凭据继续保护该分区。
func (g *ConsumerGroup) DispatchBatch(ctx context.Context, limits ConsumerBatchLimits) ([]ConsumerRecord, error) {
	records, err := g.nextConsumerBatch(ctx, limits, true)
	if err != nil {
		return nil, err
	}
	s := g.state
	first := records[0]
	route := s.batchConsumerRoute(first)
	if route.batch == nil {
		defer s.finishDispatch(first.receipt)
		records[0], err = g.dispatchRecord(ctx, first)
		return records, err
	}
	batchHandled := true
	defer func() {
		if batchHandled {
			s.mu.Lock()
			// 读取真实确认凭据，后续尝试即使非正常退出也不能重新阻断已经确认的前缀。
			for _, record := range records {
				if !record.receipt.acknowledged {
					_ = s.holdDispatch(record, false)
				}
			}
			s.mu.Unlock()
		}
		s.finishDispatch(first.receipt, records[1:]...)
	}()
	needsDecode := route.batch.decode != nil
	if needsDecode {
		defer func() {
			if needsDecode {
				_ = s.settleBatchDecode(records, len(records))
			}
		}()
	}
	assignment, err := s.dispatchAuthority(first)
	if err != nil {
		return records, err
	}
	handlerContext, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(assignment, cancel)
	defer stop()
	var decoded []any
	if needsDecode {
		var invalid int
		var decodeErr error
		decoded, invalid, decodeErr = prepareConsumerBatch(handlerContext, records, route.batch.decode)
		if assignment.Err() != nil {
			return records, ErrConsumerAssignment
		}
		if err := handlerContext.Err(); err != nil {
			return records, err
		}
		keep := len(records)
		if invalid >= 0 {
			keep = max(1, invalid)
		}
		if invalid > 0 {
			// 解码已经裁决该条原文。归还队列时保留分类，后续执行输入策略无需再次调用业务解码器。
			records[invalid].batchDecodeErr = decodeErr
		}
		needsDecode = false
		if err := s.settleBatchDecode(records, keep); err != nil {
			return records, err
		}
		records = records[:keep]
		if invalid == 0 {
			batchHandled = false
			// 无效输入只占自己的位点。其后原文仍归原队列，由实际位点顺序控制后续派发。
			return records, g.applyDispatchPolicy(handlerContext, assignment, first, s.config.InvalidRecord, DeadLetterInvalidRecord, decodeErr)
		}
	}
	return records, g.runConsumerBatch(handlerContext, assignment, records, route, decoded)
}

// runConsumerBatch 业务作用：在持有分区顺序域时重试仍未确认的原文，保留已经完成的安全前缀。
// 参数说明：
// - ctx：同时随调用和原分配结束的处理期限。
// - assignment：本次真实分配的独立取消范围。
// - records：本次批回调持有的全部原凭据。
// - route：此主题事件的冻结批回调及确认模式。
// - decoded：初次实际调用需要的独立解码值，原文回调为空。
// 返回：最后处理结果；失败、失权或取消保留尚未确认的原文。
func (g *ConsumerGroup) runConsumerBatch(ctx, assignment context.Context, records []ConsumerRecord, route ConsumerRoute, decoded []any) error {
	s := g.state
	deliveryAttempt, retryAttempt := uint32(1), uint32(1)
	var confirmed int
	for {
		// 每次退避后先复验原分配，再重新开放批回调。
		if assignment.Err() != nil {
			return ErrConsumerAssignment
		}
		current := records[confirmed:]
		if deliveryAttempt != 1 && route.batch.decode != nil {
			var decodeErr error
			// 重试从保留原文重新解码，前次回调修改的对象不能进入下一次业务处理。
			decoded, _, decodeErr = prepareConsumerBatch(ctx, current, route.batch.decode)
			if decodeErr != nil {
				if assignment.Err() != nil {
					return ErrConsumerAssignment
				}
				return decodeErr
			}
		}
		for index := range current {
			if err := s.beginDeliveryAttempt(ctx, current[index], deliveryAttempt); err != nil {
				return err
			}
			current[index].DeliveryAttempt = deliveryAttempt
			current[index].RetryAttempt = retryAttempt
		}
		prefix, afterGap, err := s.callConsumerBatchHandler(ctx, current, route, decoded)
		if assignment.Err() != nil {
			return ErrConsumerAssignment
		}
		if cancelled := ctx.Err(); cancelled != nil {
			return cancelled
		}
		if metricErr := s.recordConsumerHandlerOutcome(ctx, current[0], route, err); metricErr != nil {
			return metricErr
		}
		if err == nil {
			// 回调的临时标记已封存，原组复验权威后在同一锁内登记确认前缀与指标。
			if err := s.completeConsumerBatchHandler(ctx, current, route, prefix, afterGap); err != nil {
				return err
			}
			confirmed += prefix
		}
		if confirmed == len(records) {
			return nil
		}
		if err == nil {
			err = errors.Join(ErrConsumerHandler, ErrConsumerAckMissing)
		}
		if errors.Is(err, ErrConsumerRequestDeadLetter) {
			return s.resolveBatchDeadLetters(ctx, assignment, records[confirmed:], DeadLetterHandlerRequested, err)
		}
		if s.retry.MaxAttempts == 0 {
			return err
		}
		switch {
		case errors.Is(err, ErrConsumerDeferred):
			// 控制态延期保留普通失败额度，下一次仍交付同一未确认批。
		case errors.Is(err, ErrConsumerHandler):
			if retryAttempt >= s.retry.MaxAttempts {
				err = errors.Join(ErrConsumerRetryExhausted, err)
				if s.retry.DeadLetterOnExhaustion {
					return s.resolveBatchDeadLetters(ctx, assignment, records[confirmed:], DeadLetterHandlerFailed, err)
				}
				return err
			}
			retryAttempt++
		default:
			return err
		}
		if deliveryAttempt < math.MaxUint32 {
			deliveryAttempt++
		}
		// 保留本次分区顺序域直到真正退出，等待期间其它分区可继续交付。
		if err := s.markConsumerRetry(ctx, records[0], len(records)-confirmed); err != nil {
			return err
		}
		waitConsumerRetry(ctx, s.retry.Backoff)
	}
}

// resolveBatchDeadLetters 业务作用：保护整个失败后缀，再按原分区顺序逐条取得实际死信确认。
// 参数说明：
// - ctx：本次等待目标回执及继续接管后续原文的期限。
// - assignment：本次 Kafka 分配的取消范围。
// - records：仍由同一次回调独占的未确认原文，已按实际位置排序。
// - reason：用于目标证据的有限业务原因。
// - cause：触发本次批死信的原业务分类。
// 返回：所有实际回执均可用于源确认时追加 ErrConsumerDeadLettered；途中异常时剩余原文保留死信门禁。
func (s *consumerState) resolveBatchDeadLetters(ctx, assignment context.Context, records []ConsumerRecord, reason DeadLetterReason, cause error) error {
	s.mu.Lock()
	// 先保护全部原凭据。等待首条实际发送取消时，同批尾部仍只能凭自己的死信回执解除保护。
	for _, record := range records {
		if err := s.holdDispatch(record, true); err != nil {
			s.mu.Unlock()
			return errors.Join(cause, err)
		}
	}
	s.mu.Unlock()
	for _, record := range records {
		// 每条原文单独确认，已收到的成功回执不会替代更高位点的物理证据。
		err := s.dispatchDeadLetter(ctx, record, reason)
		if !errors.Is(err, ErrConsumerDeadLettered) {
			if assignment.Err() != nil && errors.Is(err, context.Canceled) {
				err = ErrConsumerAssignment
			}
			return errors.Join(cause, err)
		}
	}
	return errors.Join(cause, ErrConsumerDeadLettered)
}

// batchConsumerRoute 业务作用：按确切主题、事件和正文编码判定一条记录能否进入已声明的批处理。
// 参数说明：
// - record：仍保持原头和 Kafka null 状态的候选记录。
// 返回：匹配的已冻结路由，或零值以保留单条分派和输入处置。
func (s *consumerState) batchConsumerRoute(record ConsumerRecord) ConsumerRoute {
	if record.batchDecodeErr != nil {
		return ConsumerRoute{}
	}
	declaration, err := ParseWireRoute(record.Headers)
	if err != nil {
		return ConsumerRoute{}
	}
	route := s.routes[consumerRouteKey{
		topic: record.Topic,
		event: declaration.Event(),
	}]
	if route.batch == nil {
		return ConsumerRoute{}
	}
	if record.Value == nil {
		if s.config.Tombstones == ConsumerTombstoneDeliver && route.batch.format.Kind == PayloadRaw {
			return route
		}
		return ConsumerRoute{}
	}
	if declaration.Validate(route.batch.format) != nil {
		return ConsumerRoute{}
	}
	return route
}

// callConsumerBatchHandler 业务作用：以独立原文、实际批链路和本次临时确认槽执行一个批回调。
// 参数说明：
// - ctx：该回调可使用的执行范围。
// - records：仍由框架持有证据的完整批。
// - route：此主题事件的冻结处理函数和确认方式。
// - decoded：本次调用独立拥有的业务值，原文路由为空。
// 返回：成功时报告连续前缀和缺口后的标记数。失败和 panic 作废该次所有标记，返回脱敏分类。
func (s *consumerState) callConsumerBatchHandler(ctx context.Context, records []ConsumerRecord, route ConsumerRoute, decoded []any) (prefix, afterGap int, err error) {
	parent, links := s.observeBatchConsumerTrace(records)
	ctx, span := s.startConsumerTrace(ctx, parent, links)
	if span != nil {
		defer span.Finish(0)
	}
	input := slices.Clone(records)
	var slots []consumerAckSlot
	if route.ackMode == ConsumerAckManual {
		slots = make([]consumerAckSlot, len(records))
	}
	for index := range input {
		if s.retry.MaxAttempts != 0 {
			input[index] = copyDeliveryAttempt(records[index])
		} else {
			input[index].CommittedRecord = cloneCommittedRecord(input[index].CommittedRecord)
		}
		if slots != nil {
			slots[index] = consumerAckSlot{
				receipt: records[index].receipt,
				ctx:     ctx,
			}
			input[index].ack = &slots[index]
		}
	}
	finished := false
	defer func() {
		if !finished {
			recover()
			err = ErrConsumerHandler
		}
		if slots == nil {
			if err == nil {
				prefix = len(records)
			}
			return
		}
		owner := records[0].receipt.owner
		owner.mu.Lock()
		defer owner.mu.Unlock()
		// 一次封存整组槽，缺口之后的标记及失败回调的全部标记不进入后续位点。
		for index := range slots {
			marked := slots[index].sealLocked()
			if err == nil && marked {
				if index == prefix {
					prefix++
				} else {
					afterGap++
				}
			}
		}
	}()
	err = consumerHandlerResult(route.batch.handle(ctx, input, decoded))
	finished = true
	return 0, 0, err
}
