package nafka

import (
	"errors"
	"slices"
)

var ErrConsumerSubscription = errors.New("Kafka consumer does not allow subscription change")

var errConsumerSubscriptionsChanged = errors.New("Kafka consumer subscription requires a new session")

// ReplaceSubscriptions 业务作用：为原普通消费组接受新的完整订阅，撤销旧分配并保持原组身份。
// 参数说明：
// - topics：同一来源允许的非空主题集合，无重复项。
// 返回：已接受新的订阅，等原实际责任退出后重新入组。可用 WaitReady 等待新分配，固定组或失权组拒绝。
func (g *ConsumerGroup) ReplaceSubscriptions(topics ...string) error {
	if g == nil || g.state == nil {
		return ErrClosed
	}
	s := g.state
	if len(topics) == 0 || len(topics) > 256 {
		return ErrConfig
	}
	desired := slices.Clone(topics)
	slices.Sort(desired)
	allowed := s.source.lanes[DefaultLane].state.topics
	for index, topic := range desired {
		if _, exists := allowed[topic]; !exists || index > 0 && topic == desired[index-1] {
			return ErrConfig
		}
	}
	if s.deadLetter != nil {
		if err := validateDeadLetterTopics(desired, allowed, s.deadLetter.suffix); err != nil {
			return err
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
	if slices.Equal(desired, s.subscriptions) {
		return nil
	}
	if s.partitions == nil || s.recovering || s.retiring || s.member.member == "" {
		return ErrConsumerAssignment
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
