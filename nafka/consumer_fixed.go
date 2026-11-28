package nafka

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var ErrFixedCommitChanged = errors.New("Kafka fixed group offset changed outside the owner")

type fixedConsumerPlan struct {
	positions map[ConsumerPartition]FixedPartitionPosition
	topics    map[string][]int32
}

type fixedRecoveryPosition struct {
	offset      int64
	committed   int64
	leaderEpoch int32
}

type fixedAssignment struct {
	offsets    map[string]map[int32]kgo.Offset
	partitions map[ConsumerPartition]struct{}
	resume     map[ConsumerPartition]fixedRecoveryPosition
}

// StartFixedConsumer 业务作用：在真实 Kafka 组成员权威之下只处理指定固定分区。
// 参数说明：
// - ctx：初次固定起点解析的共同期限。
// - config：确切组、允许主题和业务配置。Topics 留空时取固定计划的主题，Start 需为零值。
// - starts：实际分区及首次启动的指定位置。
// 返回：只有完整分配通过原生 Fetch 起点检查才可以读取的组句柄。
func (s *Source) StartFixedConsumer(ctx context.Context, config ConsumerConfig, starts []FixedPartitionStart) (*ConsumerGroup, error) {
	if config.Start != ConsumerLatest {
		return nil, ErrConfig
	}
	if s == nil || s.state == nil {
		return nil, ErrClosed
	}
	group, err := config.resolveGroup(s.state.broadcastInstanceID)
	if err != nil {
		return nil, err
	}
	// 先冻结实际组，再查询固定起点。原生建立组时必须继续使用同一份持久提交身份。
	config.Group = group
	config.Broadcast = nil
	positions, err := s.ResolveFixedPartitions(ctx, group, starts)
	if err != nil {
		return nil, err
	}
	plan := &fixedConsumerPlan{
		positions: make(map[ConsumerPartition]FixedPartitionPosition, len(positions)),
		topics:    make(map[string][]int32),
	}
	var topics []string
	for _, position := range positions {
		plan.positions[position.ConsumerPartition] = position
		plan.topics[position.Topic] = append(plan.topics[position.Topic], position.Partition)
		if len(topics) == 0 || topics[len(topics)-1] != position.Topic {
			topics = append(topics, position.Topic)
		}
	}
	if len(config.Topics) != 0 {
		expected := slices.Clone(config.Topics)
		slices.Sort(expected)
		if !slices.Equal(expected, topics) {
			return nil, ErrConfig
		}
	}
	config.Topics = topics
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.startConsumer(config, plan)
}

// StartFixedConsumer 业务作用：在句柄固定的来源建立实际固定分区消费者。
// 参数说明：
// - ctx：解析全部固定起点的期限。
// - config：组范围及业务配置。
// - starts：精确分区和首次读取位置。
// 返回：同源固定组句柄，身份、权限或构造失败时拒绝。
func (h *SourceHandle) StartFixedConsumer(ctx context.Context, config ConsumerConfig, starts []FixedPartitionStart) (*ConsumerGroup, error) {
	if h == nil {
		return nil, ErrClosed
	}
	return h.source.StartFixedConsumer(ctx, config, starts)
}

type fixedGroupBalancer struct {
	kgo.GroupBalancer
	plan *fixedConsumerPlan
}

// ProtocolName 业务作用：使普通订阅成员与固定的独占分配规则使用不同的 Kafka 组协议。
// 参数说明: 无。
// 返回：固定消费者用来协商分配的真实协议名。
func (b fixedGroupBalancer) ProtocolName() string {
	return "nasa-fixed-partitions"
}

// MemberBalancer 业务作用：读取协调器实际列出的成员，并从同一份主题信息构造固定分配规则。
// 参数说明：
// - members：实际 Kafka JoinGroup 的成员和订阅信息。
// 返回：Kafka SDK 可执行的分配器及其需要的主题范围，元数据非法时失败。
func (b fixedGroupBalancer) MemberBalancer(members []kmsg.JoinGroupResponseMember) (kgo.GroupMemberBalancer, map[string]struct{}, error) {
	balance, err := kgo.NewConsumerBalancer(b, members)
	if err != nil {
		return nil, nil, ErrConsume
	}
	return balance, balance.MemberTopics(), nil
}

// Balance 业务作用：仅给唯一且范围完整的 Kafka 成员分配本固定计划的分区。
// 参数说明：
// - members：当前实际协调器看到的分配成员。
// - topics：其中确切主题的原生分区数。
// 返回：完整固定分配。出现竞争或范围不满足时全部为空，防止两名 owner 共享原计划。
func (b fixedGroupBalancer) Balance(members *kgo.ConsumerBalancer, topics map[string]int32) kgo.IntoSyncAssignment {
	plan := members.NewPlan()
	actual := members.Members()
	if len(actual) != 1 {
		return plan
	}
	for topic, partitions := range b.plan.topics {
		if topics[topic] <= partitions[len(partitions)-1] {
			return plan
		}
	}
	// 完整可用才一次性赋权，不能给唯一成员交付一个固定计划的子集。
	for topic, partitions := range b.plan.topics {
		plan.AddPartitions(&actual[0], topic, partitions)
	}
	return plan
}

// matches 业务作用：核对协调器分配与来源冻结的所有分区完全一致。
// 参数说明：
// - actual：已从实际协调器返回的分区集合。
// 返回：没有漏分区或额外分区时为真。
func (p *fixedConsumerPlan) matches(actual map[ConsumerPartition]struct{}) bool {
	if len(actual) != len(p.positions) {
		return false
	}
	for coordinate := range actual {
		if _, ok := p.positions[coordinate]; !ok {
			return false
		}
	}
	return true
}

// adjustFixedOffsets 业务作用：在 SDK 真正开放 Fetch 前验证唯一成员、物理范围和已确认的恢复坐标。
// 参数说明：
// - ctx：当前原生分配被撤销或结束时取消的范围。
// - offsets：由实际消费组获取的待分配分区及其稳定组提交。
// 返回：经重新核对的读取位置和完整分配，身份、保留或外部位点变化时停止该固定 owner。
func (s *consumerState) adjustFixedOffsets(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	s.mu.Lock()
	if s.closing || s.retiring || s.source.admission.Load() {
		s.mu.Unlock()
		return nil, context.Canceled
	}
	client := s.client
	resume := maps.Clone(s.fixedResume)
	s.mu.Unlock()
	member, generation := client.GroupMetadata()
	ctx, cancel := context.WithTimeout(ctx, min(s.requestTimeout, 5*time.Minute))
	defer cancel()
	verified, err := s.fixed.verifyStarts(ctx, client, offsets, resume)
	currentMember, currentGeneration := client.GroupMetadata()
	s.mu.Lock()
	defer s.mu.Unlock()
	// 晚到的探测结果不能打开已失权或关停的会话，也不能取消正在进行的合法接续。
	if s.closing || s.retiring || s.client != client || s.source.admission.Load() {
		return nil, context.Canceled
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		s.stopLocked(err)
		return nil, err
	}
	if member == "" || generation < 0 || currentMember != member || currentGeneration != generation {
		s.stopLocked(ErrConsumerAssignment)
		return nil, ErrConsumerAssignment
	}
	// 原成员及完整物理坐标均已复验，先保存整组恢复证据，再开放对应代次的交付。
	s.fixedResume = verified.resume
	s.replaceAssignmentLocked(verified.partitions, groupGeneration{
		member:     member,
		generation: generation,
	})
	s.rememberConsumerStarts(verified.offsets)
	return verified.offsets, nil
}

// verifyStarts 业务作用：复验 Kafka 刚授予的固定范围及每条恢复绝对位置。
// 参数说明：
// - ctx：共同的原生查询期限。
// - client：已绑定到同一来源的实际 Kafka 客户端。
// - offsets：协调器为本轮成员响应的分区及稳定组提交。
// - resume：原 owner 保留的跨会话位置，首次分配时为空。
// 返回：完整固定绝对位置和分区集合，身份、范围和保留冲突时没有局部结果。
func (p *fixedConsumerPlan) verifyStarts(ctx context.Context, client *kgo.Client,
	offsets map[string]map[int32]kgo.Offset, resume map[ConsumerPartition]fixedRecoveryPosition) (fixedAssignment, error) {
	partitions := make(map[ConsumerPartition]struct{})
	for topic, perPartition := range offsets {
		for partition := range perPartition {
			partitions[ConsumerPartition{
				Topic:     topic,
				Partition: partition,
			}] = struct{}{}
		}
	}
	if !p.matches(partitions) {
		return fixedAssignment{}, ErrConsumerAssignment
	}
	adjusted := make(map[string]map[int32]kgo.Offset, len(p.topics))
	verified := make(map[ConsumerPartition]fixedRecoveryPosition, len(partitions))
	for topic, indexes := range p.topics {
		identity, err := readTopicIdentity(ctx, client, topic)
		if err != nil {
			return fixedAssignment{}, err
		}
		perPartition := make(map[int32]kgo.Offset, len(indexes))
		for _, index := range indexes {
			coordinate := ConsumerPartition{
				Topic:     topic,
				Partition: index,
			}
			expected := p.positions[coordinate]
			if !expected.matchesIdentity(identity) {
				return fixedAssignment{}, ErrReadIdentity
			}
			epoch := identity.partitions[index].epoch
			position := fixedRecoveryPosition{
				offset:      expected.Offset,
				committed:   max(-1, offsets[topic][index].EpochOffset().Offset),
				leaderEpoch: expected.LeaderEpoch,
			}
			if resume != nil {
				previous, known := resume[coordinate]
				if !known {
					return fixedAssignment{}, ErrConsumerAssignment
				}
				// 外部位点变化可能意味着另一个 owner 在间隔期间提交，不能用本地旧权威覆盖它或借它跳过原文。
				if previous.committed != position.committed {
					return fixedAssignment{}, ErrFixedCommitChanged
				}
				position = previous
			}
			begin, err := readKafkaOffset(ctx, client, topic, index, epoch, -2, 0, false)
			if err != nil {
				return fixedAssignment{}, err
			}
			high, err := readKafkaOffset(ctx, client, topic, index, epoch, -1, 0, false)
			if err != nil {
				return fixedAssignment{}, err
			}
			if position.offset < begin || position.offset > high {
				// 已选的绝对位置失效时拒绝开放，避免自动跳到别处丢失记录。
				return fixedAssignment{}, ErrFixedOffset
			}
			// 以记录此位置时的 leader epoch 交给 SDK 复验，当前高水位不能证明旧日志未曾截断。
			perPartition[index] = kgo.NoResetOffset().At(position.offset).WithEpoch(position.leaderEpoch)
			verified[coordinate] = position
		}
		after, err := readTopicIdentity(ctx, client, topic)
		if err != nil {
			return fixedAssignment{}, err
		}
		if identity.cluster != after.cluster || identity.topicID != after.topicID || !slices.Equal(identity.partitions, after.partitions) {
			return fixedAssignment{}, ErrTopologyChanged
		}
		adjusted[topic] = perPartition
	}
	return fixedAssignment{
		offsets:    adjusted,
		partitions: partitions,
		resume:     verified,
	}, nil
}

// matchesIdentity 业务作用：仅允许当前物理主题仍属于原固定计划。
// 参数说明：
// - actual：从当前 broker 查询的真实主题身份。
// 返回：集群、TopicID、分区规模一致且目标分区存在时为真。
func (p FixedPartitionPosition) matchesIdentity(actual topicIdentity) bool {
	return p.ClusterID == actual.cluster && p.TopicID == actual.topicID &&
		p.PartitionCount == int32(len(actual.partitions)) && p.Partition < p.PartitionCount
}
