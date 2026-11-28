package nafka

import (
	"context"

	proto "nasa/naws-proto"
)

// ConsumerBatchRecord 携带本次回调独立拥有的业务值与同一来源的原文及确认槽。
type ConsumerBatchRecord[T any] struct {
	ConsumerRecord
	Payload T
}

type consumerBatchDecoder func(ConsumerRecord, WireRoute) (any, error)

type consumerBatchRoute struct {
	format PayloadFormat
	decode consumerBatchDecoder
	handle func(context.Context, []ConsumerRecord, []any) error
}

type decodedConsumerPayload[T any] struct {
	value T
}

// NewJSONBatchConsumerRoute 业务作用：登记一个使用固定 JSON 业务类型的同分区事件批处理。
// 参数说明：
// - topic：此批回调负责的确切 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - handle：处理已拥有业务值与原文凭据的批回调。
// 返回：冻结路由，保留 JSON 严格解码策略；事件非法或回调为空时拒绝。
func NewJSONBatchConsumerRoute[T any](topic, event string, handle func(context.Context, []ConsumerBatchRecord[T]) error) (ConsumerRoute, error) {
	return newTypedConsumerBatchRoute(topic, event, PayloadFormat{Kind: PayloadJSON}, DecodeJSON[T], handle)
}

// NewProtocolBatchConsumerRoute 业务作用：登记按固定 ProtocolBytes 模式解码的同分区事件批处理。
// 参数说明：
// - topic：此批回调负责的确切 Kafka 主题。
// - event：精确业务事件；空值选择 DEFAULT。
// - mode：此路由固定的 naws-proto 模式。
// - decode：将单条独立正文恢复为业务值的解码器。
// - handle：处理已拥有业务值与原文凭据的批回调。
// 返回：冻结路由；模式、路由声明或必要函数不满足条件时拒绝。
func NewProtocolBatchConsumerRoute[T any](topic, event string, mode proto.Mode, decode func(proto.Mode, []byte) (T, error),
	handle func(context.Context, []ConsumerBatchRecord[T]) error) (ConsumerRoute, error) {
	if wireModeName(mode) == "" || decode == nil {
		return ConsumerRoute{}, ErrConfig
	}
	return newTypedConsumerBatchRoute(topic, event, PayloadFormat{
		Kind: PayloadProtocolBytes,
		Mode: mode,
	}, func(route WireRoute, body []byte) (T, error) {
		return DecodeProtocolBytes(route, body, mode, decode)
	}, handle)
}

// newTypedConsumerBatchRoute 业务作用：固定事件及拥有型解码和 Go 业务类型之间的对应关系。
// 参数说明：
// - topic：处理器声明的确切主题。
// - event：处理器声明的精确事件。
// - format：这条路由统一采用的正文编码。
// - decode：此编码的单条严格解码入口。
// - handle：此解码类型对应的业务批处理入口。
// 返回：保留相同类型的私有装配或 ErrConfig。
func newTypedConsumerBatchRoute[T any](topic, event string, format PayloadFormat, decode func(WireRoute, []byte) (T, error),
	handle func(context.Context, []ConsumerBatchRecord[T]) error) (ConsumerRoute, error) {
	if handle == nil {
		return ConsumerRoute{}, ErrConfig
	}
	route, err := newConsumerRoute(topic, event, nil)
	if err != nil {
		return ConsumerRoute{}, err
	}
	route.batch = &consumerBatchRoute{
		format: format,
		decode: func(record ConsumerRecord, declaration WireRoute) (any, error) {
			payload, err := decode(declaration, record.Value)
			if err != nil {
				return nil, err
			}
			return decodedConsumerPayload[T]{value: payload}, nil
		},
		handle: func(ctx context.Context, records []ConsumerRecord, values []any) error {
			input := make([]ConsumerBatchRecord[T], len(records))
			for index, record := range records {
				input[index] = ConsumerBatchRecord[T]{
					ConsumerRecord: record,
					Payload:        values[index].(decodedConsumerPayload[T]).value,
				}
			}
			return handle(ctx, input)
		},
	}
	return route, nil
}

// prepareConsumerBatch 业务作用：在同一实际分区责任下逐条解码，划定首条无效输入之前的可执行业务前缀。
// 参数说明：
// - ctx：本次分区责任和调用共同允许的取消范围。
// - records：仍由私有路由暂时持有的同分区原文。
// - decode：此路由冻结的单条解码器。
// 返回：前缀业务值、首条无效下标和错误。下标为 -1 表示整批解码完成或该次调用已取消。
func prepareConsumerBatch(ctx context.Context, records []ConsumerRecord, decode consumerBatchDecoder) ([]any, int, error) {
	values := make([]any, 0, len(records))
	for index, record := range records {
		if err := ctx.Err(); err != nil {
			return nil, -1, err
		}
		value, err := decodeBatchPayload(record, decode)
		if err != nil {
			return values, index, err
		}
		values = append(values, value)
	}
	return values, -1, nil
}

// decodeBatchPayload 业务作用：让保留的原文由选定 codec 解码，隔离外部实现的异常。
// 参数说明：
// - record：保持原有正文和头的单条候选。
// - decode：冻结的拥有型解码器。
// 返回：独立业务值或路由、解码错误；解码 panic 使用固定分类。
func decodeBatchPayload(record ConsumerRecord, decode consumerBatchDecoder) (any, error) {
	declaration, err := ParseWireRoute(record.Headers)
	if err != nil {
		return nil, err
	}
	return callConsumerDecoder(func() (any, error) {
		return decode(record, declaration)
	})
}

// callConsumerDecoder 业务作用：隔离单条或批路由的拥有型解码器，让解码异常继续走输入处置。
// 参数说明：
// - decode：对固定线路编码及独立正文的单条解码调用。
// 返回：业务类型或脱敏解码错误，解码 panic 不占用实际业务回调失败计数。
func callConsumerDecoder[T any](decode func() (T, error)) (value T, err error) {
	finished := false
	defer func() {
		if !finished {
			recover()
			err = ErrPayloadDecoding
		}
	}()
	value, err = decode()
	finished = true
	return value, err
}

// settleBatchDecode 业务作用：释放预留的队列容量，并将未接管的后缀按原分区顺序放回队列。
// 参数说明：
// - records：最初领取并保留了解码容量的完整批。
// - keep：首条需处置的无效输入或已成功解码前缀的长度。
// 返回：当前分配中保留正确前缀。失权只归还初始容量，不将旧分区原文送进新分配。
func (s *consumerState) settleBatchDecode(records []ConsumerRecord, keep int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.notify()
	s.batchDecodeRecords -= len(records)
	for _, record := range records {
		s.batchDecodeBytes -= record.receipt.size
	}
	if keep == len(records) {
		return nil
	}
	first := records[0]
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if s.currentReceipt(first) == nil || s.assignmentContext == nil {
		// 新分配可能已经进队。只归还旧解码容量，随后由 broker 按真实位点补发旧记录。
		return ErrConsumerAssignment
	}
	progress := s.progress[first.ConsumerPartition]
	tail := records[keep:]
	if progress == nil || len(progress.pending) < len(tail) ||
		progress.latest != records[len(records)-1].Offset {
		s.stopLocked(ErrConsume)
		return ErrConsume
	}
	start := len(progress.pending) - len(tail)
	for index, record := range tail {
		if progress.pending[start+index] != s.currentReceipt(record) {
			// 矛盾时关闭当前组，不能在真实前缀上制造脱离原位置的后续责任。
			s.stopLocked(ErrConsume)
			return ErrConsume
		}
	}
	queue := make([]queuedConsumerRecord, 0, len(tail)+len(s.queue))
	for _, record := range tail {
		receipt := record.receipt
		if receipt.raw != nil {
			record.CommittedRecord = *receipt.raw
		}
		s.releaseEvidence(receipt)
		receipt.delivered = false
		receipt.dispatching = false
		s.dispatchBytes -= receipt.size
		s.bytes += receipt.size
		record.receipt = nil
		queue = append(queue, queuedConsumerRecord{
			record:      record,
			size:        receipt.size,
			leaderEpoch: receipt.leaderEpoch,
			topicID:     receipt.topicID,
		})
	}
	// 原队列容量一直为此后缀保留。先撤回临时交付凭据，再开放队列供原分区继续读取。
	clear(progress.pending[start:])
	progress.pending = progress.pending[:start]
	progress.latest = records[keep-1].Offset
	s.pending -= len(tail)
	s.queue = append(queue, s.queue...)
	return nil
}
