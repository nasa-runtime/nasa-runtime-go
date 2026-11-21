package job

import "sort"

// Status 业务作用：分别观察通知许可、所有有效控制和归属本处理域的独立未决，不把共享catalog其它调用归为己有。
// 参数说明: 无。
// 返回：独立标量快照，Resolving为尚未交接的有界Worker寻址，子业务仍属于原通知Active；关闭或诊断恢复不重新开放准入，空处理器拒绝。
func (c *FanoutNotificationConsumer) Status() (FanoutNotificationConsumerStatus, error) {
	if c == nil || c.state == nil {
		return FanoutNotificationConsumerStatus{}, ErrFanoutNotificationConsumer
	}
	s := c.state
	s.mu.Lock()
	value := FanoutNotificationConsumerStatus{
		Accepting:      !s.stopped,
		Capacity:       s.capacity,
		WorkerCapacity: s.workerCapacity,
		Active:         s.active,
		Resolving:      s.resolving,
		ControlActive:  s.controlActive,
	}
	s.mu.Unlock()
	s.executor.mu.Lock()
	closed := s.executor.stopped
	s.executor.mu.Unlock()
	s.catalog.accept.mu.Lock()
	closed = closed || s.catalog.accept.stopped
	s.catalog.accept.mu.Unlock()
	commonClosed := s.executor.runtime != nil && s.executor.runtime.admission.closed()
	value.Accepting = value.Accepting && !closed && !commonClosed && !s.catalog.registry.admission.closed()
	pending, err := c.Pending()
	if err != nil {
		return FanoutNotificationConsumerStatus{}, err
	}
	value.Unsettled = len(pending)
	return value, nil
}

// Pending 业务作用：合并本通知已经实际授权的Raw未知与子业务未收口，日志尚未退出时也交付原已发布责任。
// 参数说明: 无。
// 返回：按FID及seq排序的独立有界元数据，不含正文，不重复计算子执行器同一物理责任，不清账或重放。
func (c *FanoutNotificationConsumer) Pending() ([]FanoutNotificationPendingDescription, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutNotificationConsumer
	}
	s := c.state
	s.mu.Lock()
	values := make(map[fanoutHandlerRunKey]FanoutNotificationPendingDescription, len(s.pending))
	for key, value := range s.pending {
		values[key] = value
	}
	calls := make([]fanoutNotificationCall, 0, len(s.runs))
	for _, call := range s.runs {
		calls = append(calls, fanoutNotificationCall{
			consumer:       s,
			notification:   call.notification,
			key:            call.key,
			description:    call.description,
			capacityKey:    call.capacityKey,
			hasCapacityKey: call.hasCapacityKey,
			acceptSent:     call.acceptSent,
			capacitySent:   call.capacitySent,
		})
	}
	s.mu.Unlock()
	for index := range calls {
		if value, ok := calls[index].publishedPending(); ok {
			values[calls[index].key] = value
		}
	}
	result := make([]FanoutNotificationPendingDescription, 0, len(values))
	for _, value := range values {
		result = append(result, value)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].FanoutID != result[j].FanoutID {
			return result[i].FanoutID < result[j].FanoutID
		}
		return result[i].Seq < result[j].Seq
	})
	return result, nil
}

// publishedPending 业务作用：只按本次真实发送授权和原意图读取独立账，避免把同catalog其它操作的未知当成本通知写入。
// 参数说明: 无。
// 返回：本通知当前已发布的未知或子执行责任；无证据时为false，不从取消或日志阻塞猜测结局。
func (p *fanoutNotificationCall) publishedPending() (FanoutNotificationPendingDescription, bool) {
	s := p.consumer
	value := p.description
	if p.acceptSent {
		n := p.notification.description
		key := fanoutAcceptPendingKey{
			fanoutID: n.FanoutID,
			seq:      n.Seq,
			epoch:    n.AssignmentEpoch,
			message:  n.MessageID,
		}
		s.catalog.accept.mu.Lock()
		raw, exists := s.catalog.accept.unsettled[key]
		s.catalog.accept.mu.Unlock()
		if exists && raw.RequestIntentDigest == value.RequestIntentDigest && value.Stage == "accept" {
			value.Stage = "accept_unknown"
			return value, true
		}
	}
	if p.capacitySent && p.hasCapacityKey {
		s.catalog.capacity.mu.Lock()
		raw, exists := s.catalog.capacity.unsettled[p.capacityKey]
		s.catalog.capacity.mu.Unlock()
		if exists && raw.RequestIntentDigest == value.RequestIntentDigest && value.Stage == "capacity" {
			value.Stage = "capacity_unknown"
			return value, true
		}
	}
	s.executor.mu.Lock()
	child, exists := s.executor.runs[p.key]
	s.executor.mu.Unlock()
	if exists && child.unsettled {
		value.Stage = "execution_unsettled"
		value.RequestIntentDigest = child.description.StartIntentDigest
		value.Attempt = child.description.Attempt
		value.AttemptToken = child.description.AttemptToken
		return value, true
	}
	return FanoutNotificationPendingDescription{}, false
}
