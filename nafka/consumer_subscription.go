package nafka

import (
	"errors"
	"slices"
)

var ErrConsumerSubscription = errors.New("Kafka consumer does not allow subscription change")

var errConsumerSubscriptionsChanged = errors.New("Kafka consumer subscription requires a new session")

type consumerSubscriptionMode uint8

const (
	replaceConsumerSubscriptions consumerSubscriptionMode = iota
	addConsumerSubscriptions
	removeConsumerSubscriptions
)

// ReplaceSubscriptions 业务作用：为原普通消费组接受新的完整订阅，撤销旧分配并保持原组身份。
// 参数说明：
// - topics：同一来源允许的主题集合，无重复项；空集合表示清空订阅。
// 返回：已接受新的订阅，原实际责任退出后进入新分配或无订阅状态。固定组和正在非计划退役的组拒绝。
func (g *ConsumerGroup) ReplaceSubscriptions(topics ...string) error {
	return g.changeSubscriptions(replaceConsumerSubscriptions, topics)
}

// AddSubscriptions 业务作用：在同一普通组控制锁下追加主题，防止并行追加覆盖已经接受的订阅。
// 参数说明：
// - topics：同一来源允许的非空追加主题集合，已订阅项无需重复入组。
// 返回：完整新集合已经接受，原物理会话按新集合过渡。无订阅的原 owner 可以重新开始入组。
func (g *ConsumerGroup) AddSubscriptions(topics ...string) error {
	return g.changeSubscriptions(addConsumerSubscriptions, topics)
}

// RemoveSubscriptions 业务作用：从同一普通组撤销指定主题，保留正受支持的其它订阅和原组身份。
// 参数说明：
// - topics：同一来源允许的非空待删除主题集合。
// 返回：完整新集合已经接受。全部删除后进入无订阅状态，固定分区组拒绝此操作。
func (g *ConsumerGroup) RemoveSubscriptions(topics ...string) error {
	return g.changeSubscriptions(removeConsumerSubscriptions, topics)
}

// ClearSubscriptions 业务作用：撤销普通组全部订阅，保留能够重新入组的原业务 owner。
// 参数说明: 无。
// 返回：已开始撤销。原生离组和回调排干完成后，Readiness 显示 ConsumerReadyUnsubscribed。
func (g *ConsumerGroup) ClearSubscriptions() error {
	return g.changeSubscriptions(replaceConsumerSubscriptions, nil)
}

// changeSubscriptions 业务作用：按当前已接受集合原子追加、撤销或替换，并为原有真实责任保留退出边界。
// 参数说明：
// - mode：本次请求的集合变更方式。
// - topics：调用方本次独立的来源主题集合。
// 返回：新范围已接受或没有实际变化。非法、超限、固定组和不能安全接续时拒绝。
func (g *ConsumerGroup) changeSubscriptions(mode consumerSubscriptionMode, topics []string) error {
	if g == nil || g.state == nil {
		return ErrClosed
	}
	s := g.state
	if len(topics) > 256 || len(topics) == 0 && mode != replaceConsumerSubscriptions {
		return ErrConfig
	}
	requested := slices.Clone(topics)
	slices.Sort(requested)
	allowed := s.source.lanes[DefaultLane].state.topics
	for index, topic := range requested {
		if _, exists := allowed[topic]; !exists || index > 0 && topic == requested[index-1] {
			return ErrConfig
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if s.fixed != nil {
		return ErrConsumerSubscription
	}
	desired := requested
	switch mode {
	case addConsumerSubscriptions:
		desired = slices.Concat(s.subscriptions, requested)
		slices.Sort(desired)
		desired = slices.Compact(desired)
	case removeConsumerSubscriptions:
		desired = slices.DeleteFunc(slices.Clone(s.subscriptions), func(topic string) bool {
			_, removed := slices.BinarySearch(requested, topic)
			return removed
		})
	}
	if len(desired) > 256 {
		return ErrConfig
	}
	if slices.Equal(desired, s.subscriptions) {
		return nil
	}
	if s.retiring && !s.subscriptionPending {
		// 已丢失的会话正在走故障接续。外部变更不能越过原生错误分类或已接管的确认。
		return ErrConsumerAssignment
	}
	if s.deadLetter != nil {
		if err := validateDeadLetterTopics(desired, allowed, s.deadLetter.suffix); err != nil {
			return err
		}
	}
	// 被移除的主题以后重新订阅时需取得新起点，仍在原集合内的主题保留已经冻结的读取证据。
	for coordinate := range s.latestFloors {
		if _, retained := slices.BinarySearch(desired, coordinate.Topic); !retained {
			delete(s.latestFloors, coordinate)
		}
	}
	for coordinate := range s.operatorPaused {
		if _, retained := slices.BinarySearch(desired, coordinate.Topic); !retained {
			delete(s.operatorPaused, coordinate)
		}
	}
	// 先使旧代次的路由、回调确认与定位失效，原 worker 排干已有远端责任后以同一组名重新入组。
	s.subscriptions = desired
	s.subscriptionPending = true
	s.recovering = true
	s.retiring = true
	s.replaceAssignmentLocked(nil, groupGeneration{})
	return nil
}

// hasPendingSubscription 业务作用：让原拉取者观察已接受且还未装配物理会话的订阅变更。
// 参数说明: 无。
// 返回：需要排干、退出并按新订阅重新申请会话时为真。
func (s *consumerState) hasPendingSubscription() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subscriptionPending
}

// waitConsumerSubscriptions 业务作用：在旧会话排干后等待最新可入组的已接受订阅，清空时保持原组所有权。
// 参数说明: 无。
// 返回：可入组的完整主题；来源关闭或组取消时返回 false，从无订阅状态不会产生 Kafka 成员。
func (s *consumerState) waitConsumerSubscriptions() ([]string, bool) {
	for {
		s.mu.Lock()
		if s.closing || s.source.admission.Load() {
			s.mu.Unlock()
			return nil, false
		}
		if len(s.subscriptions) != 0 {
			topics := s.subscriptions
			s.mu.Unlock()
			return topics, true
		}
		if s.subscriptionPending {
			// 旧成员及回调已实际退出，此时才发布无订阅状态，允许利用原 owner 重新装配。
			s.subscriptionPending = false
			s.retiring = false
			s.recovering = false
			s.notify()
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-s.ctx.Done():
			return nil, false
		case <-changed:
		}
	}
}

// openNextConsumerSession 业务作用：只为当前最后接受的完整订阅安装新会话，丢弃还未入组的过期候选。
// 参数说明: 无。
// 返回：安装一个可开始拉取的新客户端时为真。停机返回 false，构造失败交付稳定错误。
func (s *consumerState) openNextConsumerSession() (bool, error) {
	for {
		topics, ready := s.waitConsumerSubscriptions()
		if !ready {
			return false, nil
		}
		client, err := s.newConsumerClient()
		if err != nil {
			return false, ErrConsume
		}
		s.mu.Lock()
		closed := s.closing || s.source.admission.Load()
		current := slices.Equal(topics, s.subscriptions)
		if !closed && current {
			// 同一原 owner 已完成退出，只有仍为当前订阅的候选可以成为下一代实际组客户端。
			s.client = client
			incrementKafkaMetric(&s.lifecycleMetrics.sessions)
			incrementKafkaMetric(&s.lifecycleMetrics.restarts)
			s.retiring = false
			s.subscriptionPending = false
			// 发布新的原生句柄和订阅状态之后再允许实际入组，过期候选始终不订阅主题。
			client.AddConsumeTopics(topics...)
			s.mu.Unlock()
			return true, nil
		}
		s.mu.Unlock()
		// 构造期间已有不同订阅或停机时，回收还未接管拉取的客户端，避免向 broker 发布过期订阅。
		client.CloseAllowingRebalance()
		if closed {
			return false, nil
		}
	}
}
