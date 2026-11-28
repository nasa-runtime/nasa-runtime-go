package nafka

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	ErrConsumerSeekBusy   = errors.New("Kafka consumer seek conflicts with current processing")
	ErrConsumerSeekOffset = errors.New("Kafka consumer seek offset is outside the retained readable range")
)

type consumerSeek struct {
	ctx        context.Context
	coordinate ConsumerPartition
	offset     int64
	assignment uint64
	member     groupGeneration
	done       chan struct{}
	err        error
}

// Seek 业务作用：在同一消费组 owner 内移动一个当前分区的绝对读取位置。
// 参数说明：
// - ctx：等待原拉取者完成物理核验和本地定位的共同期限。
// - partition：当前实际分配中的目标分区。
// - offset：保留起点到事务可见末尾间的绝对位置，包含两端。
// 返回：本地游标和该分区证据已更新。已有未结业务、组失权、保护或越界时拒绝，定位本身不提交组位点。
func (g *ConsumerGroup) Seek(ctx context.Context, partition ConsumerPartition, offset int64) error {
	if g == nil || g.state == nil {
		return ErrClosed
	}
	if ctx == nil || offset < 0 || !kafkaIdentity(partition.Topic, 249) || partition.Partition < 0 {
		return ErrConfig
	}
	s := g.state
	budget, cancel := context.WithTimeout(ctx, min(s.requestTimeout, 5*time.Minute))
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()

	s.mu.Lock()
	job := &consumerSeek{
		ctx:        budget,
		coordinate: partition,
		offset:     offset,
		assignment: s.assignment,
		member:     s.member,
		done:       make(chan struct{}),
	}
	if err := s.checkConsumerSeek(job); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.seeking != nil {
		s.mu.Unlock()
		return ErrConsumerSeekBusy
	}
	s.seeking = job
	s.notify()
	s.mu.Unlock()

	select {
	case <-job.done:
	case <-budget.Done():
		s.mu.Lock()
		if s.seeking == job {
			// 取消与发布使用同一锁。取消先取得锁时，晚到的 broker 证据无法再移动游标。
			s.finishConsumerSeek(job, budget.Err())
		}
		s.mu.Unlock()
	}
	return job.err
}

// checkConsumerSeek 业务作用：复验原生组权威和目标责任，未解决业务不能被新读取位置绕过。
// 参数说明：
// - job：已经冻结的组代次、目标和共同期限。
// 返回：目标仍可定位时成功。调用者持有组锁，关闭、变更、在途责任及硬保护分别拒绝。
func (s *consumerState) checkConsumerSeek(job *consumerSeek) error {
	if s.closing || s.source.admission.Load() {
		return ErrClosed
	}
	if err := job.ctx.Err(); err != nil {
		return err
	}
	coordinate := job.coordinate
	if _, owns := s.partitions[coordinate]; !owns || s.recovering || s.retiring || s.assignment != job.assignment ||
		s.member != job.member || s.member.member == "" {
		return ErrConsumerAssignment
	}
	if len(s.dispatchBlocked[coordinate]) != 0 {
		// 跳过毒消息会解除内部暂停，需先按原处置路径交付真实结局。
		return ErrConsumerHalted
	}
	if s.committing != nil && s.committing.result.ConsumerPartition == coordinate ||
		s.deadLetterJob != nil && s.deadLetterJob.origin.partition == coordinate || len(s.dispatching[coordinate]) != 0 {
		return ErrConsumerSeekBusy
	}
	if progress := s.progress[coordinate]; progress != nil {
		for _, receipt := range progress.pending {
			if receipt.delivered && !receipt.acknowledged {
				return ErrConsumerSeekBusy
			}
		}
	}
	return nil
}

// applyPendingConsumerSeek 业务作用：由原拉取者串行核验并应用一次绝对定位，保护同代游标和正在等待的原生记录。
// 参数说明：
// - held：原拉取者因容量正在等待入队的分区；常规轮询前为空。
// 返回：本次定位已经替换 held 分区的旧游标时为真，调用方应放弃该条尚未入队的原文。
func (s *consumerState) applyPendingConsumerSeek(held *ConsumerPartition) bool {
	s.mu.Lock()
	job := s.seeking
	client := s.client
	s.mu.Unlock()
	if job == nil {
		return false
	}
	// franz-go 的已取消 PollRecords 只取得 BlockRebalanceOnPoll 门禁，不移走新的 Kafka 记录。
	poll, cancel := context.WithCancel(s.ctx)
	cancel()
	client.PollRecords(poll, 1)
	defer client.AllowRebalance()

	s.mu.Lock()
	if s.seeking != job {
		s.mu.Unlock()
		return false
	}
	if err := s.checkConsumerSeek(job); err != nil {
		s.finishConsumerSeek(job, err)
		s.mu.Unlock()
		return false
	}
	known := s.nextPositions[job.coordinate]
	fixed, fixedSet := FixedPartitionPosition{}, s.fixed != nil
	if fixedSet {
		fixed = s.fixed.positions[job.coordinate]
		known.clusterID, known.topicID = fixed.ClusterID, fixed.TopicID
	} else if floor, exists := s.latestFloors[job.coordinate]; exists {
		known.clusterID, known.topicID = floor.clusterID, floor.topicID
	}
	s.mu.Unlock()

	identity, err := resolveConsumerSeek(client, job, known)
	if err == nil && fixedSet && !fixed.matchesIdentity(identity) {
		err = ErrReadIdentity
	}
	if err == nil {
		// broker 可以先于本地 rebalance 通知撤销成员，只有原协调器确认当代才允许移动游标。
		err = verifyKafkaGroupHeartbeat(job.ctx, client, s.config.Group, job.member)
		switch err {
		case kerr.RebalanceInProgress, kerr.IllegalGeneration, kerr.UnknownMemberID, kerr.FencedInstanceID:
			err = ErrConsumerAssignment
		case nil:
		default:
			err = kafkaAdminError(err)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seeking != job {
		return false
	}
	if currentErr := s.checkConsumerSeek(job); currentErr != nil {
		err = currentErr
	}
	if err == nil {
		member, generation := client.GroupMetadata()
		if member != job.member.member || generation != job.member.generation {
			// 原生协调器已改变成员权威时，当前本地队列不能再授权 SetOffsets。
			err = ErrConsumerAssignment
		}
	}
	if err != nil {
		s.finishConsumerSeek(job, err)
		return false
	}
	s.publishConsumerSeek(client, job, identity)
	s.finishConsumerSeek(job, nil)
	return held != nil && *held == job.coordinate
}

// resolveConsumerSeek 业务作用：为绝对定位核对实际主题、分区与当前可读范围，并复验物理代次。
// 参数说明：
// - client：同一实际消费组的 Kafka 客户端。
// - job：原位置意图与共享期限。
// - known：当前分区已确认的物理集群与主题身份，可分别为空。
// 返回：本轮仍可比较的主题及 leader 证据，缺失、同名替换或超出保留和可见区间时拒绝。
func resolveConsumerSeek(client *kgo.Client, job *consumerSeek, known consumerPositionProof) (topicIdentity, error) {
	coordinate := job.coordinate
	identity, err := offsetTopicIdentity(job.ctx, client, coordinate.Topic)
	if err != nil {
		return topicIdentity{}, err
	}
	if known.clusterID != "" && known.clusterID != identity.cluster ||
		known.topicID != [16]byte{} && known.topicID != identity.topicID ||
		coordinate.Partition >= int32(len(identity.partitions)) {
		return topicIdentity{}, ErrReadIdentity
	}
	epoch := identity.partitions[coordinate.Partition].epoch
	beginning, err := queryKafkaOffset(job.ctx, client, coordinate.Topic, coordinate.Partition, epoch, -2, int8(OffsetReadCommitted), false)
	if err != nil {
		return topicIdentity{}, kafkaAdminError(err)
	}
	end, err := queryKafkaOffset(job.ctx, client, coordinate.Topic, coordinate.Partition, epoch, -1, int8(OffsetReadCommitted), false)
	if err != nil {
		return topicIdentity{}, kafkaAdminError(err)
	}
	if beginning > end || job.offset < beginning || job.offset > end {
		return topicIdentity{}, ErrConsumerSeekOffset
	}
	if err := verifyOffsetTopic(job.ctx, client, coordinate.Topic, identity); err != nil {
		return topicIdentity{}, err
	}
	return identity, nil
}

// publishConsumerSeek 业务作用：在原组锁和 rebalance 门禁内更换目标游标、清除原进度并封存固定恢复证据。
// 参数说明：
// - client：仍持有原生协调权威的当前客户端。
// - job：已核实的绝对定位请求。
// - identity：本轮已经复验的物理主题与 leader。
// 返回：本地游标更新，目标旧交付失效。原 broker 组提交不变。
func (s *consumerState) publishConsumerSeek(client *kgo.Client, job *consumerSeek, identity topicIdentity) {
	coordinate := job.coordinate
	epoch := identity.partitions[coordinate.Partition].epoch
	// 先移动原生游标，持锁清掉属于旧位置的原文和凭据，业务才能看到同一次改变。
	client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		coordinate.Topic: {
			coordinate.Partition: {
				Epoch:  epoch,
				Offset: job.offset,
			},
		},
	})
	s.queue = slices.DeleteFunc(s.queue, func(item queuedConsumerRecord) bool {
		if item.record.ConsumerPartition != coordinate {
			return false
		}
		s.bytes -= item.size
		return true
	})
	if progress := s.progress[coordinate]; progress != nil {
		s.pending -= len(progress.pending)
		delete(s.progress, coordinate)
	}
	position := consumerPositionProof{
		offset:    job.offset,
		clusterID: identity.cluster,
		topicID:   identity.topicID,
		seekEpoch: s.nextPositions[coordinate].seekEpoch + 1,
	}
	s.rememberConsumerPosition(coordinate, position)
	if s.fixed != nil {
		// 记录已执行的操作方读取位置，同时保留旧 broker 提交的独立见证供恢复复验。
		fixed := s.fixedResume[coordinate]
		fixed.offset = job.offset
		fixed.leaderEpoch = epoch
		s.fixedResume[coordinate] = fixed
	}
	s.notify()
}

// finishConsumerSeek 业务作用：在原组锁内封存定位结局并释放唯一控制额度。
// 参数说明：
// - job：当前进行中的定位。
// - err：实际终态，成功时为空。
// 返回：本次结果可读取，后到的同一请求证据不能再次应用。
func (s *consumerState) finishConsumerSeek(job *consumerSeek, err error) {
	job.err = err
	s.seeking = nil
	close(job.done)
}
