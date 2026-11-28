package nafka

import "context"

// Pause 业务作用：暂停已分配分区的新交付，操作方意图由原消费 owner 同步到 Kafka 拉取。
// 参数说明：
// - partitions：当前实际分配中的分区，空列表表示当前全部分区。
// 返回：本地交付已关闭，原文缓冲、既有回调和提交责任得以保留。任一目标未分配时整次拒绝。
func (g *ConsumerGroup) Pause(partitions ...ConsumerPartition) error {
	return g.setOperatorPause(context.Background(), true, partitions, nil)
}

// Resume 业务作用：只解除已分配分区的操作方暂停，使仍满足内部保护条件的原文可以继续交付。
// 参数说明：
// - partitions：当前实际分配中的分区，空列表表示当前全部分区。
// 返回：操作方暂停已移除，背压、重试、死信或失权仍阻止交付。任一目标未分配时整次拒绝。
func (g *ConsumerGroup) Resume(partitions ...ConsumerPartition) error {
	return g.setOperatorPause(context.Background(), false, partitions, nil)
}

// setOperatorPause 业务作用：在分配权威所在的锁内确认目标并变更操作方意图，避免对旧分配开放交付。
// 参数说明：
// - ctx：调用仍能修改原分配的期限。
// - pause：为真时设置操作方暂停，否则解除操作方暂停。
// - partitions：显式当前分区，空列表作用于当前完整分配。
// - owner：逐分区计划已经冻结的原成员，常规操作为空。
// 返回：本次状态已应用。非法坐标、正在重分配或来源关闭时不发布新状态。
func (g *ConsumerGroup) setOperatorPause(ctx context.Context, pause bool, partitions []ConsumerPartition, owner *consumerControlOwner) error {
	if g == nil || g.state == nil {
		return ErrClosed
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
	if s.partitions == nil || s.recovering || s.retiring || !s.matchesControlOwner(owner) {
		// 只有实际当前 owner 能暂停或恢复交付，等待重新分配时拒绝修改原控制意图。
		return ErrConsumerAssignment
	}
	for _, coordinate := range partitions {
		if !kafkaIdentity(coordinate.Topic, 249) || coordinate.Partition < 0 {
			return ErrConfig
		}
		if _, assigned := s.partitions[coordinate]; !assigned {
			return ErrConsumerAssignment
		}
	}
	if len(partitions) == 0 {
		partitions = make([]ConsumerPartition, 0, len(s.partitions))
		for coordinate := range s.partitions {
			partitions = append(partitions, coordinate)
		}
	}
	if pause && len(partitions) != 0 && s.operatorPaused == nil {
		s.operatorPaused = make(map[ConsumerPartition]struct{}, len(partitions))
	}
	// 交付与控制共用这一把锁，成功后新回调不能越过暂停，恢复只修改操作方这一项原因。
	for _, coordinate := range partitions {
		if pause {
			s.operatorPaused[coordinate] = struct{}{}
		} else {
			delete(s.operatorPaused, coordinate)
		}
	}
	s.notify()
	return nil
}
