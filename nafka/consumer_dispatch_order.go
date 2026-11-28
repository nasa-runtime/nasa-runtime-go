package nafka

type consumerDispatchOrder struct {
	key   string
	keyed bool
}

// dispatchOrder 业务作用：按冻结路由和原始 Kafka key 确定分区中的执行顺序域。
// 参数说明：
// - record：属于当前分配、尚未暴露给业务的实际记录。
// 返回：字节精确的 key 顺序域；null key、分区有序路由和无法分类的记录使用分区屏障。
func (s *consumerState) dispatchOrder(record ConsumerRecord) consumerDispatchOrder {
	if record.Key == nil {
		return consumerDispatchOrder{}
	}
	declaration, err := ParseWireRoute(record.Headers)
	if err != nil {
		return consumerDispatchOrder{}
	}
	route := s.routes[consumerRouteKey{
		topic: record.Topic,
		event: declaration.Event(),
	}]
	if route.execution != ConsumerKeyOrdered {
		return consumerDispatchOrder{}
	}
	return consumerDispatchOrder{
		key:   string(record.Key),
		keyed: true,
	}
}

// precedingDispatch 业务作用：在已观察的 Kafka 顺序上检查前置责任和最早输入所需的容量。
// 参数说明：
// - item：已经登记进连续前缀的候选记录。
// 返回：独立 key 可以绕行时返回为先到未交付记录保留的字节，否则必须等待前置确认。
func (s *consumerState) precedingDispatch(item queuedConsumerRecord) (int, bool) {
	progress := s.progress[item.record.ConsumerPartition]
	if progress == nil {
		return 0, false
	}
	var reserve int
	for _, previous := range progress.pending {
		if previous == item.record.receipt {
			return reserve, true
		}
		if previous.acknowledged {
			continue
		}
		// 失败或仍在处理的同 key 继续占有顺序域。分区屏障须等待此前全部安全确认。
		if !item.order.keyed || !previous.order.keyed || previous.order == item.order {
			return 0, false
		}
		if !previous.delivered {
			// 给最早责任留出实际字节，避免后来 key 的失败证据永久挤掉前缀。
			reserve = max(reserve, previous.size)
		}
	}
	return 0, false
}

// startDispatch 业务作用：在交付同一个锁内登记实际回调对它的顺序域和容量的占用。
// 参数说明：
// - receipt：已交付、当前分配持有并获准调用的原凭据。
// 返回：无返回值。直到回调实际结束，该顺序域不允许另一个回调重叠执行。
func (s *consumerState) startDispatch(receipt *processingReceipt) {
	if s.dispatching == nil {
		s.dispatching = make(map[ConsumerPartition]map[consumerDispatchOrder]*processingReceipt)
	}
	active := s.dispatching[receipt.partition]
	if active == nil {
		active = make(map[consumerDispatchOrder]*processingReceipt)
		s.dispatching[receipt.partition] = active
	}
	// 先占有顺序域再交付业务，撤销分配后旧回调未退出时不得由新代重叠执行。
	active[receipt.order] = receipt
	receipt.dispatching = true
	s.handling++
	s.dispatchBytes += receipt.size
}

// finishDispatch 业务作用：在业务函数实际结束后归还对应的顺序域及处理容量。
// 参数说明：
// - receipt：本次回调持有分区或 key 顺序域的原凭据。
// - additional：同一次批回调持有的其余记录。
// 返回：无返回值。唤醒等待该顺序域或等待所有回调退出的调用方。
func (s *consumerState) finishDispatch(receipt *processingReceipt, additional ...ConsumerRecord) {
	s.mu.Lock()
	active := s.dispatching[receipt.partition]
	// 撤销只通知回调停止。结束之前保持旧顺序域的本地占有权。
	delete(active, receipt.order)
	if len(active) == 0 {
		delete(s.dispatching, receipt.partition)
	}
	receipt.dispatching = false
	s.handling--
	s.dispatchBytes -= receipt.size
	for _, record := range additional {
		record.receipt.dispatching = false
		s.dispatchBytes -= record.receipt.size
	}
	s.notify()
	s.mu.Unlock()
}
