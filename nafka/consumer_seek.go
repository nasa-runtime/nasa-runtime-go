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
	mode       consumerSeekMode
	targets    []consumerSeekTarget
	assignment uint64
	member     groupGeneration
	done       chan struct{}
	err        error
}

type consumerSeekTarget struct {
	coordinate ConsumerPartition
	value      int64
}

type consumerSeekEvidence struct {
	scope   adminOffsetScope
	offsets map[ConsumerPartition]int64
}

// Seek 业务作用：在同一消费组 owner 内移动一个当前分区的绝对读取位置。
// 参数说明：
// - ctx：等待原拉取者完成物理核验和本地定位的共同期限。
// - partition：当前实际分配中的目标分区。
// - offset：保留起点到事务可见末尾间的绝对位置，包含两端。
// 返回：本地游标和该分区证据已更新。已有未结业务、组失权、保护或越界时拒绝，定位本身不提交组位点。
func (g *ConsumerGroup) Seek(ctx context.Context, partition ConsumerPartition, offset int64) error {
	return g.seekConsumerTargets(ctx, consumerSeekAbsolute, []consumerSeekTarget{
		{
			coordinate: partition,
			value:      offset,
		},
	}, nil)
}

// SeekOffsets 业务作用：在同一当前 owner 内定位多条分区，并以同一预算验证全部绝对位置。
// 参数说明：
// - ctx：全部目标物理核验和本地定位的共同期限。
// - offsets：一到四千零九十六个当前分区及对应绝对位置。
// 返回：预检全部满足且已交付原生定位时成功。任一目标预检拒绝时保持所有原游标，无 broker 组提交副作用。
func (g *ConsumerGroup) SeekOffsets(ctx context.Context, offsets map[ConsumerPartition]int64) error {
	return g.seekConsumerMap(ctx, consumerSeekAbsolute, offsets)
}

// seekConsumerTargets 业务作用：冻结操作方选择，并向单个消费 owner 交付至多一个在途定位责任。
// 参数说明：
// - ctx：本次全部核验与等待共用的调用方范围。
// - mode：全部分区使用的同一原生位置选择。
// - targets：独立的分区及绝对值或时间。
// - owner：逐分区计划冻结的原成员，普通定位为空。
// 返回：原 owner 的定位终态。取消先于发布时撤销整个向量。
func (g *ConsumerGroup) seekConsumerTargets(ctx context.Context, mode consumerSeekMode, targets []consumerSeekTarget, owner *consumerControlOwner) error {
	if g == nil || g.state == nil {
		return ErrClosed
	}
	if ctx == nil || len(targets) == 0 {
		return ErrConfig
	}
	slices.SortFunc(targets, func(first, second consumerSeekTarget) int {
		return compareKafkaPartition(first.coordinate, second.coordinate)
	})
	for index, target := range targets {
		if target.value < 0 || !kafkaIdentity(target.coordinate.Topic, 249) || target.coordinate.Partition < 0 ||
			index > 0 && target.coordinate == targets[index-1].coordinate {
			return ErrConfig
		}
	}
	s := g.state
	budget, cancel := context.WithTimeout(ctx, min(s.requestTimeout, 5*time.Minute))
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()

	s.mu.Lock()
	if !s.matchesControlOwner(owner) {
		// 混合控制报告的坐标只能由冻结成员执行，排队前不得改绑到后继会话。
		s.mu.Unlock()
		return ErrConsumerAssignment
	}
	job := &consumerSeek{
		ctx:        budget,
		mode:       mode,
		targets:    targets,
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
	if s.recovering || s.retiring || s.assignment != job.assignment ||
		s.member != job.member || s.member.member == "" {
		return ErrConsumerAssignment
	}
	for _, target := range job.targets {
		if err := s.checkSeekPartition(target.coordinate); err != nil {
			return err
		}
	}
	return nil
}

// checkSeekPartition 业务作用：在变更任一游标前确认单个目标仍受当前分配覆盖且没有不可越过的处理责任。
// 参数说明：
// - coordinate：一次定位中的实际目标分区。
// 返回：目标允许定位时成功。调用者持有组锁，原来已经接管的回调、提交、死信或硬保护优先。
func (s *consumerState) checkSeekPartition(coordinate ConsumerPartition) error {
	if _, owns := s.partitions[coordinate]; !owns {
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
	known := make(map[ConsumerPartition]consumerPositionProof, len(job.targets))
	for _, target := range job.targets {
		coordinate := target.coordinate
		proof := s.nextPositions[coordinate]
		if s.fixed != nil {
			fixed := s.fixed.positions[coordinate]
			proof.clusterID, proof.topicID = fixed.ClusterID, fixed.TopicID
		} else if floor, exists := s.latestFloors[coordinate]; exists {
			proof.clusterID, proof.topicID = floor.clusterID, floor.topicID
		}
		known[coordinate] = proof
	}
	s.mu.Unlock()

	evidence, err := s.resolveConsumerSeeks(client, job, known)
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
	if err == nil && s.fixed != nil && job.mode == consumerSeekCommitted {
		for coordinate, offset := range evidence.offsets {
			if s.fixedResume[coordinate].committed != offset {
				// 固定 owner 仅能采用与本身确认历史一致的 broker 位点，外部改写不能成为新读取权威。
				err = ErrFixedCommitChanged
				break
			}
		}
	}
	if err != nil {
		s.finishConsumerSeek(job, err)
		return false
	}
	s.publishConsumerSeeks(client, job, evidence)
	s.finishConsumerSeek(job, nil)
	if held == nil {
		return false
	}
	_, displaced := evidence.scope.expected[*held]
	return displaced
}

// resolveConsumerSeeks 业务作用：在同一成员下为全部目标核验真实主题、保留和事务可见范围。
// 参数说明：
// - client：同一实际消费组的 Kafka 客户端。
// - job：所有原位置意图与共享期限。
// - known：分区已确认的物理集群与主题身份。
// 返回：全量物理身份和已解析绝对位置。任何缺项、失权或超出可见区间均拒绝全组。
func (s *consumerState) resolveConsumerSeeks(client *kgo.Client, job *consumerSeek, known map[ConsumerPartition]consumerPositionProof) (consumerSeekEvidence, error) {
	scope := adminOffsetScope{
		partitions: make(map[string][]int32),
		expected:   make(map[ConsumerPartition]struct{}, len(job.targets)),
		identity:   make(map[string]topicIdentity),
	}
	var cluster string
	for _, target := range job.targets {
		coordinate := target.coordinate
		actual, observed := scope.identity[coordinate.Topic]
		if !observed {
			var err error
			actual, err = offsetTopicIdentity(job.ctx, client, coordinate.Topic)
			if err != nil {
				return consumerSeekEvidence{}, err
			}
			if cluster != "" && cluster != actual.cluster {
				return consumerSeekEvidence{}, ErrReadIdentity
			}
			cluster = actual.cluster
			scope.topics = append(scope.topics, coordinate.Topic)
			scope.identity[coordinate.Topic] = actual
		}
		proof := known[coordinate]
		if proof.clusterID != "" && proof.clusterID != actual.cluster ||
			proof.topicID != [16]byte{} && proof.topicID != actual.topicID ||
			coordinate.Partition >= int32(len(actual.partitions)) ||
			s.fixed != nil && !s.fixed.positions[coordinate].matchesIdentity(actual) {
			// 一条分区证据不再属于原范围时，后续批量请求不能使用前面已经取得的部分物理信息。
			return consumerSeekEvidence{}, ErrReadIdentity
		}
		scope.partitions[coordinate.Topic] = append(scope.partitions[coordinate.Topic], coordinate.Partition)
		scope.expected[coordinate] = struct{}{}
	}
	beginnings, err := scope.readAdminOffsetVector(job.ctx, client, -2, OffsetReadCommitted)
	if err != nil {
		return consumerSeekEvidence{}, err
	}
	ends, err := scope.readAdminOffsetVector(job.ctx, client, -1, OffsetReadCommitted)
	if err != nil {
		return consumerSeekEvidence{}, err
	}
	offsets, err := s.selectSeekOffsets(client, job, scope, beginnings, ends)
	if err != nil {
		return consumerSeekEvidence{}, err
	}
	for _, target := range job.targets {
		coordinate := target.coordinate
		offset, found := offsets[coordinate]
		if !found || offset < beginnings[coordinate] || offset > ends[coordinate] {
			return consumerSeekEvidence{}, ErrConsumerSeekOffset
		}
	}
	for _, topic := range scope.topics {
		if err := verifyOffsetTopic(job.ctx, client, topic, scope.identity[topic]); err != nil {
			return consumerSeekEvidence{}, err
		}
	}
	return consumerSeekEvidence{
		scope:   scope,
		offsets: offsets,
	}, nil
}

// publishConsumerSeeks 业务作用：在原组锁和 rebalance 门禁内一次应用已验证向量，并更新各目标读取代次。
// 参数说明：
// - client：仍持有原生协调权威的当前客户端。
// - job：已核实的绝对定位请求。
// - evidence：本轮已经复验的全部物理主题、目标分区和绝对位置。
// 返回：本地游标更新，目标旧交付失效。原 broker 组提交及其它分区进度不变。
func (s *consumerState) publishConsumerSeeks(client *kgo.Client, job *consumerSeek, evidence consumerSeekEvidence) {
	scope := evidence.scope
	native := make(map[string]map[int32]kgo.EpochOffset, len(scope.topics))
	for _, topic := range scope.topics {
		native[topic] = make(map[int32]kgo.EpochOffset, len(scope.partitions[topic]))
	}
	for _, target := range job.targets {
		coordinate := target.coordinate
		native[coordinate.Topic][coordinate.Partition] = kgo.EpochOffset{
			Epoch:  scope.identity[coordinate.Topic].partitions[coordinate.Partition].epoch,
			Offset: evidence.offsets[coordinate],
		}
	}
	// 全部 native 坐标已经证实属于当前成员，一次移动后还须清理目标旧证据再释放交付门禁。
	client.SetOffsets(native)
	s.queue = slices.DeleteFunc(s.queue, func(item queuedConsumerRecord) bool {
		if _, moved := scope.expected[item.record.ConsumerPartition]; !moved {
			return false
		}
		s.bytes -= item.size
		return true
	})
	for _, target := range job.targets {
		coordinate := target.coordinate
		identity := scope.identity[coordinate.Topic]
		if progress := s.progress[coordinate]; progress != nil {
			s.pending -= len(progress.pending)
			delete(s.progress, coordinate)
		}
		position := consumerPositionProof{
			offset:    evidence.offsets[coordinate],
			clusterID: identity.cluster,
			topicID:   identity.topicID,
			seekEpoch: s.nextPositions[coordinate].seekEpoch + 1,
		}
		s.rememberConsumerPosition(coordinate, position)
		if s.fixed != nil {
			// 固定恢复使用已执行的新游标，仍须用旧 broker 提交证实间隔内没有其它 owner 改写。
			fixed := s.fixedResume[coordinate]
			fixed.offset = evidence.offsets[coordinate]
			fixed.leaderEpoch = native[coordinate.Topic][coordinate.Partition].Epoch
			s.fixedResume[coordinate] = fixed
		}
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
