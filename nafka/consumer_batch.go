package nafka

import "context"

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
	if g == nil || g.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil || limits.MaxRecords < 1 || limits.MaxRecords > maxReplayPartitions ||
		limits.MaxBytes < 1 || limits.MaxBytes > maxCommittedPageBytes {
		return nil, ErrConfig
	}
	s := g.state
	if s.keyPrefetch != 0 {
		// 按 key 的顺序和凭据归框架派发持有，原文批不能绕过该责任。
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
		records, err := s.takeConsumerBatch(limits)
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
// 返回：满足共享确认及死信证据容量的原文批。无当前输入时为空，位置证据矛盾时停止组。
func (s *consumerState) takeConsumerBatch(limits ConsumerBatchLimits) ([]ConsumerRecord, error) {
	first := s.deliverableIndex(false)
	if first < 0 {
		return nil, nil
	}
	origin := s.queue[first]
	if origin.size > limits.MaxBytes {
		// 保留首条记录及相邻位点，允许业务调整批字节额度后继续交付。
		return nil, ErrCapacity
	}
	limit := min(limits.MaxRecords, s.config.MaxPending-s.pending, len(s.queue)-first)
	indexes := make([]int, 0, limit)
	var size int
	for index := first; index < len(s.queue) && len(indexes) < limit; index++ {
		item := s.queue[index]
		if item.record.ConsumerPartition != origin.record.ConsumerPartition {
			continue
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
	coordinate := records[0].ConsumerPartition
	if s.progress[coordinate] == nil {
		return ErrConsumerAssignment
	}
	receipts := make([]*processingReceipt, 0, len(records))
	for index, record := range records {
		if record.ConsumerPartition != coordinate || index > 0 && record.Offset <= records[index-1].Offset {
			return ErrRecord
		}
		receipt, err := s.checkAcknowledgement(record, false)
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
