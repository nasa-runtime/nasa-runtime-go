package nafka

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"
)

// ConsumerReadyRequirement 声明消费组必须满足的分配范围，零值只要求真实入组。
type ConsumerReadyRequirement struct {
	MinPartitions int
	Topics        []string
	Partitions    []ConsumerPartition
}

// ConsumerReadyReason 说明同一次真实组观察是否允许视为就绪。
type ConsumerReadyReason uint8

const (
	ConsumerReadyInvalid ConsumerReadyReason = iota
	ConsumerReadyJoining
	ConsumerReadyRecovering
	ConsumerReadyRetrying
	ConsumerReadyDeadLetterPending
	ConsumerReadyProgressFull
	ConsumerReadyProtected
	ConsumerReadyFailed
	ConsumerReadyStopping
	ConsumerReadyStopped
	ConsumerReadyInsufficientPartitions
	ConsumerReadyMissingTopics
	ConsumerReadyMissingPartitions
	ConsumerReadySatisfied
	ConsumerReadyUnsubscribed
)

// ConsumerReadyStatus 保存同一次分配与保护事实，只用于观测。
type ConsumerReadyStatus struct {
	SourceID    string
	Requirement ConsumerReadyRequirement
	Health      ConsumerSnapshot
	Reason      ConsumerReadyReason
	ObservedAt  time.Time
}

// Ready 业务作用：根据同一次真实组状态判定原要求是否满足。
// 参数说明: 无。
// 返回：该观察的条件均已证明时为真，不授予后续分区权威。
func (s ConsumerReadyStatus) Ready() bool {
	return s.Reason == ConsumerReadySatisfied
}

// Validate 业务作用：在启动组或取得观察责任前核对分配要求的结构和固定边界。
// 参数说明: 无。
// 返回：入组、最少分区、主题集合或精确坐标中的一个有效要求通过，不查询 broker。
func (r ConsumerReadyRequirement) Validate() error {
	_, err := r.freeze()
	return err
}

// Readiness 业务作用：按照明确范围读取当前消费组的真实分配和安全保护状态。
// 参数说明：
// - requirement：零值要求入组，可独立选择最少分区数、主题集合或精确分区。
// 返回：独立的当前原因和健康事实。非法要求或无组句柄返回错误，不发起 broker 请求。
func (g *ConsumerGroup) Readiness(requirement ConsumerReadyRequirement) (ConsumerReadyStatus, error) {
	s, requirement, err := g.prepareConsumerReadiness(requirement)
	if err != nil {
		return ConsumerReadyStatus{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readinessLocked(requirement), nil
}

// WaitReady 业务作用：等待当前原生组满足既定要求，按该 owner 实际分配或退出通知反复核对。
// 参数说明：
// - ctx：调用方的总等待范围，取消不会关闭组或改变组位点。
// - requirement：本轮需要满足的固定分配条件。
// 返回：满足要求时交付同次状态。硬保护、退出或失败立即结束，等待取消仍返回最后观察。
func (g *ConsumerGroup) WaitReady(ctx context.Context, requirement ConsumerReadyRequirement) (ConsumerReadyStatus, error) {
	if ctx == nil {
		return ConsumerReadyStatus{}, ErrConfig
	}
	s, requirement, err := g.prepareConsumerReadiness(requirement)
	if err != nil {
		return ConsumerReadyStatus{}, err
	}
	started := time.Now()
	for {
		s.mu.Lock()
		status := s.readinessLocked(requirement)
		failure, changed := s.failure, s.changed
		waitErr := ctx.Err()
		if errors.Is(waitErr, context.DeadlineExceeded) {
			incrementKafkaMetric(&s.lifecycleMetrics.readyTimeouts)
		} else if waitErr == nil && status.Ready() {
			incrementKafkaMetric(&s.lifecycleMetrics.readyWaits)
			s.lifecycleMetrics.lastReadyMillis = time.Since(started).Milliseconds()
		}
		s.mu.Unlock()
		if waitErr != nil {
			return status, waitErr
		}
		switch status.Reason {
		case ConsumerReadySatisfied:
			return status, nil
		case ConsumerReadyProtected:
			return status, ErrConsumerHalted
		case ConsumerReadyFailed:
			return status, failure
		case ConsumerReadyStopping, ConsumerReadyStopped:
			return status, ErrClosed
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// prepareConsumerReadiness 业务作用：冻结要求并检查实际组订阅是否允许所要求的主题。
// 参数说明：
// - requirement：调用方传入的分配范围。
// 返回：原组 owner 和独立读取条件，失败不会跟随同名组的新 owner。
func (g *ConsumerGroup) prepareConsumerReadiness(requirement ConsumerReadyRequirement) (*consumerState, ConsumerReadyRequirement, error) {
	if g == nil || g.state == nil {
		return nil, ConsumerReadyRequirement{}, ErrClosed
	}
	frozen, err := requirement.freeze()
	if err != nil {
		return nil, ConsumerReadyRequirement{}, err
	}
	s := g.state
	for _, topic := range frozen.Topics {
		if !s.allowsReadinessTopic(topic) {
			return nil, ConsumerReadyRequirement{}, ErrConfig
		}
	}
	for _, partition := range frozen.Partitions {
		if !s.allowsReadinessTopic(partition.Topic) {
			return nil, ConsumerReadyRequirement{}, ErrConfig
		}
	}
	return s, frozen, nil
}

// allowsReadinessTopic 业务作用：让普通组可观察同一来源内新订阅或已经退订的主题，仍以真实分配裁决就绪。
// 参数说明：
// - topic：就绪要求中的实际主题。
// 返回：允许在原来源观察时为真，固定组始终限制在原固定计划的主题。
func (s *consumerState) allowsReadinessTopic(topic string) bool {
	if s.fixed != nil {
		_, allowed := slices.BinarySearch(s.config.Topics, topic)
		return allowed
	}
	_, allowed := s.source.lanes[DefaultLane].state.topics[topic]
	return allowed
}

// freeze 业务作用：让每轮就绪检查绑定唯一要求，拒绝重复或互相冲突的范围。
// 参数说明: 无。
// 返回：排序并独立持有的要求，非法类型组合、空显式集合、重复或越界均拒绝。
func (r ConsumerReadyRequirement) freeze() (ConsumerReadyRequirement, error) {
	if r.MinPartitions < 0 || r.MinPartitions > maxReplayPartitions || r.MinPartitions != 0 && (r.Topics != nil || r.Partitions != nil) ||
		r.Topics != nil && r.Partitions != nil {
		return ConsumerReadyRequirement{}, ErrConfig
	}
	if r.Topics != nil {
		if len(r.Topics) == 0 || len(r.Topics) > 1024 {
			return ConsumerReadyRequirement{}, ErrConfig
		}
		r.Topics = slices.Clone(r.Topics)
		slices.Sort(r.Topics)
		for index, topic := range r.Topics {
			if !kafkaIdentity(topic, 249) || index > 0 && r.Topics[index-1] == topic {
				return ConsumerReadyRequirement{}, ErrConfig
			}
		}
	}
	if r.Partitions != nil {
		if len(r.Partitions) == 0 || len(r.Partitions) > maxReplayPartitions {
			return ConsumerReadyRequirement{}, ErrConfig
		}
		r.Partitions = slices.Clone(r.Partitions)
		slices.SortFunc(r.Partitions, compareKafkaPartition)
		for index, partition := range r.Partitions {
			if !kafkaIdentity(partition.Topic, 249) || partition.Partition < 0 || index > 0 && r.Partitions[index-1] == partition {
				return ConsumerReadyRequirement{}, ErrConfig
			}
		}
	}
	return r, nil
}

// readinessLocked 业务作用：一次性观察分区、当前保护及实例身份，避免把不同代次合成为就绪。
// 参数说明：
// - requirement：已验证且冻结的分配要求。
// 返回：持锁期间一致的健康与原因，分区按确定顺序返回。
func (s *consumerState) readinessLocked(requirement ConsumerReadyRequirement) ConsumerReadyStatus {
	health := s.snapshotLocked()
	return ConsumerReadyStatus{
		SourceID:    s.source.name,
		Requirement: requirement,
		Health:      health,
		Reason:      s.readinessReason(health, requirement),
		ObservedAt:  time.Now(),
	}
}

// readinessReason 业务作用：先裁决实际所有权和待处置责任，再比较当前分配范围。
// 参数说明：
// - health：持有同一组锁得到的当前健康事实。
// - requirement：经过校验的就绪范围。
// 返回：首个稳定原因，保留旧代次的诊断信息不能重新开放消费。
func (s *consumerState) readinessReason(health ConsumerSnapshot, requirement ConsumerReadyRequirement) ConsumerReadyReason {
	switch {
	case s.failure != nil:
		return ConsumerReadyFailed
	case health.Closed:
		return ConsumerReadyStopped
	case health.Closing:
		return ConsumerReadyStopping
	case s.recovering:
		return ConsumerReadyRecovering
	case s.client == nil && len(s.subscriptions) == 0:
		return ConsumerReadyUnsubscribed
	case !health.Joined || s.member.member == "":
		return ConsumerReadyJoining
	}
	// 旧分配的实际回调、提交或死信尚未收尾时，新分区快照不能代替原责任退出。
	if s.committing != nil && s.committing.result.Assignment != s.assignment ||
		s.deadLetterJob != nil && s.deadLetterJob.origin.assignment != s.assignment {
		return ConsumerReadyRecovering
	}
	retrying := false
	for _, active := range s.dispatching {
		for _, receipt := range active {
			if receipt.assignment != s.assignment {
				return ConsumerReadyRecovering
			}
			retrying = retrying || receipt.retrying
		}
	}
	switch {
	case s.deadLetterJob != nil:
		return ConsumerReadyDeadLetterPending
	case len(s.dispatchBlocked) != 0:
		return ConsumerReadyProtected
	case retrying:
		return ConsumerReadyRetrying
	case s.pending >= s.config.MaxPending:
		return ConsumerReadyProgressFull
	case len(health.Partitions) < requirement.MinPartitions:
		return ConsumerReadyInsufficientPartitions
	}
	for _, topic := range requirement.Topics {
		_, found := slices.BinarySearchFunc(health.Partitions, topic, func(partition ConsumerPartition, name string) int {
			return strings.Compare(partition.Topic, name)
		})
		if !found {
			return ConsumerReadyMissingTopics
		}
	}
	for _, partition := range requirement.Partitions {
		if _, found := s.partitions[partition]; !found {
			return ConsumerReadyMissingPartitions
		}
	}
	return ConsumerReadySatisfied
}
