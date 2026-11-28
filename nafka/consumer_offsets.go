package nafka

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrConsumerAssignment = errors.New("Kafka consumer assignment is no longer current")
	ErrConsumerHandling   = errors.New("Kafka consumer record is owned by an active handler")
	ErrNoCommitProgress   = errors.New("Kafka consumer has no new safe offset to commit")
	ErrCommitBusy         = errors.New("Kafka consumer already owns an offset commit")
	ErrCommitUnknown      = errors.New("Kafka offset commit outcome is unconfirmed")
)

type groupGeneration struct {
	member     string
	generation int32
}

type processingReceipt struct {
	owner        *consumerState
	partition    ConsumerPartition
	assignment   uint64
	seekEpoch    uint64
	offset       int64
	leaderEpoch  int32
	acknowledged bool
	raw          *CommittedRecord
	rawSize      int
	topicID      [16]byte
	deadLetter   bool
	dispatching  bool
	attempt      uint32
	order        consumerDispatchOrder
	size         int
	delivered    bool
	retrying     bool
}

type partitionProgress struct {
	latest    int64
	safeNext  int64
	safeEpoch int32
	hasSafe   bool
	confirmed int64
	pending   []*processingReceipt
}

// OffsetCommit 是 Kafka 已确认的下次读取位置。
type OffsetCommit struct {
	ConsumerPartition
	NextOffset int64
	Assignment uint64
}

// OffsetCommitReceipt 观察同一次已接管的实际位点提交。
type OffsetCommitReceipt struct {
	state *offsetCommit
}

// verifyKafkaGroupHeartbeat 业务作用：让实际协调器复验将要使用的成员身份和组代次。
// 参数说明：
// - ctx：本次权威复验的剩余期限。
// - client：固定来源及认证身份的原生客户端。
// - group：正在使用的原消费组。
// - member：预期当前有效的成员和代次。
// 返回：协调器确认当前权威时成功，明确拒绝保留原生错误。
func verifyKafkaGroupHeartbeat(ctx context.Context, client *kgo.Client, group string, member groupGeneration) error {
	request := kmsg.NewPtrHeartbeatRequest()
	request.Group = group
	request.MemberID = member.member
	request.Generation = member.generation
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	if response == nil {
		return ErrObservation
	}
	return kerr.ErrorForCode(response.ErrorCode)
}

type offsetCommit struct {
	result    OffsetCommit
	client    *kgo.Client
	member    groupGeneration
	epoch     int32
	attempted bool
	err       error
	done      chan struct{}
}

// Acknowledge 业务作用：仅将当前分配亲自交付且已完成业务处理的原文加入可提交前缀。
// 参数说明：
// - record：当前组已经交付的凭据，必须原样保留位置及分配身份。
// 返回：手动本地确认结果；类型化处理中、等待必需死信、失权或伪造的记录会被拒绝。
func (g *ConsumerGroup) Acknowledge(record ConsumerRecord) error {
	return g.acknowledge(context.Background(), record, false, nil)
}

// acknowledge 业务作用：确认原代次真实交付且业务已成功的记录，同时遵守当前处理期限。
// 参数说明：
// - ctx：处理结束后仍需满足的期限与取消条件。
// - record：已经实际交付的业务记录。
// - dispatched：调用方是否为持有本条记录的类型化派发路径。
// - route：已经成功完成实际回调的路由，普通确认或输入策略为空。
// 返回：接受或拒绝本地确认，不写入 Kafka。
func (g *ConsumerGroup) acknowledge(ctx context.Context, record ConsumerRecord, dispatched bool, route *ConsumerRoute) error {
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
	receipt, err := s.checkAcknowledgement(record, dispatched)
	if err != nil {
		return err
	}
	if err := s.acknowledgeReceipt(receipt); err != nil {
		return err
	}
	if route != nil {
		s.recordConsumerRouteMetrics(*route, 1, 0, 0)
	}
	return nil
}

// checkAcknowledgement 业务作用：在原组锁内核对单条或批量确认所需的交付权威与保护事实。
// 参数说明：
// - record：调用方持有的原记录。
// - dispatched：是否属于框架当前类型化派发路径。
// 返回：允许确认时返回原凭据。失权、其它处理者或必需死信阻断确认。
func (s *consumerState) checkAcknowledgement(record ConsumerRecord, dispatched bool) (*processingReceipt, error) {
	receipt := s.currentReceipt(record)
	if receipt == nil {
		return nil, ErrConsumerAssignment
	}
	if receipt.dispatching != dispatched {
		// 类型化回调的确认只能由持有本条记录的派发路径根据最终结果完成。
		return nil, ErrConsumerHandling
	}
	if s.dispatchBlocked[receipt.partition][receipt] {
		// 当前记录已被裁决为必需死信，手动确认不能替代实际目标回执。
		return nil, ErrConsumerDeadLetterRequired
	}
	return receipt, nil
}

// acknowledgeReceipt 业务作用：仅确认当前实际拥有的记录，并把归还原文额度和进度登记放在同一个锁内。
// 参数说明：
// - receipt：仍属于原组和分配的实际处理凭据。
// 返回：本地确认结果；死信还在物理投递时必须等待它的真实终态。
func (s *consumerState) acknowledgeReceipt(receipt *processingReceipt) error {
	if receipt.deadLetter {
		return ErrDeadLetterBusy
	}
	if receipt.acknowledged {
		return nil
	}
	progress := s.progress[receipt.partition]
	if progress == nil {
		return ErrConsumerAssignment
	}
	receipt.acknowledged = true
	s.releaseEvidence(receipt)
	blocked := s.dispatchBlocked[receipt.partition]
	if _, exists := blocked[receipt]; exists {
		// 仅该失败记录的真实确认可以解除保护，后到成功不能绕过原毒消息。
		delete(blocked, receipt)
		if len(blocked) == 0 {
			delete(s.dispatchBlocked, receipt.partition)
		}
	}
	// 只收缩已确认的连续可见前缀；后到的确认在首个未确认记录之后保留。
	for len(progress.pending) != 0 && progress.pending[0].acknowledged {
		first := progress.pending[0]
		progress.safeNext = first.offset + 1
		progress.safeEpoch = first.leaderEpoch
		progress.hasSafe = true
		progress.pending[0] = nil
		progress.pending = progress.pending[1:]
		s.pending--
	}
	s.notify()
	return nil
}

// currentReceipt 业务作用：在组状态锁下复验交付凭据与当前分区代次的归属。
// 参数说明：
// - record：业务当前处理的记录。
// 返回：原始处理凭据；失权、错误位置或外部伪造返回 nil。
func (s *consumerState) currentReceipt(record ConsumerRecord) *processingReceipt {
	receipt := record.receipt
	if receipt == nil || receipt.owner != s || receipt.assignment != s.assignment ||
		receipt.assignment != record.Assignment || receipt.partition != record.ConsumerPartition ||
		receipt.seekEpoch != s.nextPositions[record.ConsumerPartition].seekEpoch ||
		receipt.offset != record.Offset || !receipt.delivered {
		return nil
	}
	return receipt
}

// Commit 业务作用：冻结分区的安全前缀，并为这一代 Kafka 组提交实际 next-offset。
// 参数说明：
// - ctx：本次提交的准入范围，接管后可用独立收据继续等待。
// - partition：本组当前分配的物理分区。
// 返回：已接管的提交收据；没有安全推进、已失权或已有提交在途时拒绝。
func (g *ConsumerGroup) Commit(ctx context.Context, partition ConsumerPartition) (*OffsetCommitReceipt, error) {
	if g == nil || g.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil {
		return nil, ErrConfig
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.source.admission.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := s.partitions[partition]; !ok || s.member.member == "" {
		return nil, ErrConsumerAssignment
	}
	if s.committing != nil {
		return nil, ErrCommitBusy
	}
	progress := s.progress[partition]
	next, epoch, ok := progress.frontier()
	if !ok {
		return nil, ErrNoCommitProgress
	}
	commit := &offsetCommit{
		result: OffsetCommit{
			ConsumerPartition: partition,
			NextOffset:        next,
			Assignment:        s.assignment,
		},
		client: s.client,
		member: s.member,
		epoch:  epoch,
		done:   make(chan struct{}),
	}
	// 保存本次确切进度及 Kafka 组代次，防止后到的处理结果改写已经接管的远端请求。
	s.committing = commit
	go s.executeCommit(commit)
	return &OffsetCommitReceipt{state: commit}, nil
}

// Wait 业务作用：等待本次实际位点提交终态，保留独立的 Kafka 确认或未知结果。
// 参数说明：
// - ctx：本次等待范围，超时后可继续等待同一收据。
// 返回：真实 broker 确认的 next-offset 或分类错误。
func (r *OffsetCommitReceipt) Wait(ctx context.Context) (OffsetCommit, error) {
	if r == nil || r.state == nil {
		return OffsetCommit{}, ErrNoCommitProgress
	}
	if err := waitDone(ctx, r.state.done); err != nil {
		return OffsetCommit{}, err
	}
	if r.state.err != nil {
		return OffsetCommit{}, r.state.err
	}
	return r.state.result, nil
}

// recordProgress 业务作用：在组锁内登记实际观察到的原文，核对同一分区的可见顺序。
// 参数说明：
// - item：实际 Kafka 原文、原生分区身份及已选的处理顺序域。
// 返回：原文得到不可替换的处理收据，实际交付前不具备确认权；非法次序时拒绝。
func (s *consumerState) recordProgress(item *queuedConsumerRecord) error {
	record := &item.record
	if record.Offset < 0 || record.Offset == math.MaxInt64 {
		return ErrConsume
	}
	progress := s.progress[record.ConsumerPartition]
	if progress == nil {
		if s.progress == nil {
			s.progress = make(map[ConsumerPartition]*partitionProgress)
		}
		progress = &partitionProgress{confirmed: -1}
		s.progress[record.ConsumerPartition] = progress
	} else if record.Offset <= progress.latest {
		return ErrConsume
	}
	receipt := &processingReceipt{
		owner:       s,
		partition:   record.ConsumerPartition,
		assignment:  record.Assignment,
		seekEpoch:   s.nextPositions[record.ConsumerPartition].seekEpoch,
		offset:      record.Offset,
		leaderEpoch: item.leaderEpoch,
		topicID:     item.topicID,
		order:       item.order,
		size:        item.size,
	}
	record.receipt = receipt
	progress.latest = record.Offset
	progress.pending = append(progress.pending, receipt)
	s.pending++
	return nil
}

// frontier 业务作用：计算当前已确认业务前缀可安全提交的实际 next-offset。
// 参数说明: 无。
// 返回：仍待提交的 next-offset、最后一个已确认记录的 leader epoch 及可提交状态。
func (p *partitionProgress) frontier() (int64, int32, bool) {
	if p == nil || !p.hasSafe {
		return 0, 0, false
	}
	next := p.safeNext
	if len(p.pending) > 0 {
		// 已观察到的下一条业务记录证明其前面的 offset 空洞无须等待业务确认。
		next = p.pending[0].offset
	}
	return next, p.safeEpoch, next > p.confirmed
}

// executeCommit 业务作用：独立等待实际 Kafka 位点确认。在真正提交前复验原始赋权和固定位置。
// 参数说明：
// - commit：已经接管并冻结的单分区提交。
// 返回：无返回值。发布真实回执，在当前分配登记确认，并保留固定组已经确认的恢复位置。
func (s *consumerState) executeCommit(commit *offsetCommit) {
	ctx, cancel := context.WithTimeout(context.Background(), min(s.requestTimeout, 5*time.Minute))
	defer cancel()
	result := s.sendOffsetCommit(ctx, commit)
	s.mu.Lock()
	defer s.mu.Unlock()
	if commit.attempted {
		if result == nil {
			incrementKafkaMetric(&s.commitMetrics.succeeded)
		} else {
			incrementKafkaMetric(&s.commitMetrics.failed)
		}
	}
	if result == nil && s.fixed != nil {
		// 旧会话已接管的提交仍可能获得确切确认。排干前保留该物理位点，恢复不得回退到提交之前。
		s.fixedResume[commit.result.ConsumerPartition] = fixedRecoveryPosition{
			offset:      commit.result.NextOffset,
			committed:   commit.result.NextOffset,
			leaderEpoch: commit.epoch,
		}
	}
	if result == nil && s.assignment == commit.result.Assignment && s.member == commit.member {
		if progress := s.progress[commit.result.ConsumerPartition]; progress != nil {
			progress.confirmed = commit.result.NextOffset
		}
	}
	switch result {
	case ErrCommitUnknown:
		// 旧请求可能迟到，禁止同一代次续写更高位点后被原请求反向覆盖。
		s.stopLocked(ErrCommitUnknown)
	case ErrReadIdentity:
		// 同名主题发生替换时原固定组不能继续开放交付或推进位点。
		s.stopLocked(ErrReadIdentity)
	}
	commit.err = result
	s.committing = nil
	close(commit.done)
	s.notify()
}

// sendOffsetCommit 业务作用：在发给协调器前核对当前组权威以及固定计划的物理主题。
// 参数说明：
// - ctx：真实主题验证及实际提交共同使用的期限。
// - commit：已经接管并冻结的组成员及安全位点。
// 返回：实际 Kafka 提交结局，身份过期、未发送或结果不明时保留各自分类。
func (s *consumerState) sendOffsetCommit(ctx context.Context, commit *offsetCommit) error {
	var fixedTopicID [16]byte
	if s.fixed != nil {
		expected := s.fixed.positions[commit.result.ConsumerPartition]
		actual, err := readTopicIdentity(ctx, commit.client, commit.result.Topic)
		if err != nil {
			return err
		}
		if !expected.matchesIdentity(actual) {
			return ErrReadIdentity
		}
		fixedTopicID = expected.TopicID
	}
	ctx = kgo.PreCommitFnContext(ctx, func(request *kmsg.OffsetCommitRequest) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closing || s.source.admission.Load() {
			return ErrClosed
		}
		// SDK 可能在排队期间重新入组，核对原成员和代次，禁止把旧处理结果交给新成员身份写入。
		if request == nil || s.assignment != commit.result.Assignment || s.member != commit.member ||
			request.Group != s.config.Group || request.MemberID != commit.member.member ||
			request.Generation != commit.member.generation || !matchesCommitRequest(request, commit) {
			return ErrConsumerAssignment
		}
		if actualID := request.Topics[0].TopicID; fixedTopicID != [16]byte{} && actualID != [16]byte{} && actualID != fixedTopicID {
			return ErrReadIdentity
		}
		// 只有经过原成员和固定分区门禁的 SDK 请求才计入一次真实原生提交尝试。
		if !commit.attempted {
			commit.attempted = true
			incrementKafkaMetric(&s.commitMetrics.attempted)
		}
		return nil
	})
	offsets := map[string]map[int32]kgo.EpochOffset{
		commit.result.Topic: {
			commit.result.Partition: {
				Epoch:  commit.epoch,
				Offset: commit.result.NextOffset,
			},
		},
	}
	result := ErrCommitUnknown
	commit.client.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, request *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
		result = commitOutcome(request, response, commit, err)
	})

	return result
}

// matchesCommitRequest 业务作用：核对 SDK 真正提交的分区和位置与框架冻结的安全前缀相同。
// 参数说明：
// - request：SDK 即将发给实际协调器的请求。
// - commit：本次唯一的已接管提交。
// 返回：仅含合法固定目标时为 true。
func matchesCommitRequest(request *kmsg.OffsetCommitRequest, commit *offsetCommit) bool {
	if request == nil || len(request.Topics) != 1 {
		return false
	}
	topic := request.Topics[0]
	return topic.Topic == commit.result.Topic && len(topic.Partitions) == 1 &&
		topic.Partitions[0].Partition == commit.result.Partition &&
		topic.Partitions[0].Offset == commit.result.NextOffset &&
		topic.Partitions[0].LeaderEpoch == commit.epoch
}

// commitOutcome 业务作用：识别唯一真实 Kafka 确认，避免把客户端终止或不完整结果写入本地进度。
// 参数说明：
// - request：关联的原生请求。
// - response：Kafka 协调器的实际返回。
// - commit：原接管分区和前缀。
// - err：本次原生提交结束原因。
// 返回：实际确认返回 nil；失权、关闭或无法核对的结果返回各自分类。
func commitOutcome(request *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, commit *offsetCommit, err error) error {
	if errors.Is(err, ErrConsumerAssignment) || errors.Is(err, ErrClosed) || errors.Is(err, ErrReadIdentity) {
		return err
	}
	if err != nil || response == nil || len(response.Topics) != 1 || !matchesCommitRequest(request, commit) {
		return ErrCommitUnknown
	}
	topic := response.Topics[0]
	if len(topic.Partitions) != 1 || topic.Partitions[0].Partition != commit.result.Partition ||
		response.Version < 10 && topic.Topic != commit.result.Topic ||
		response.Version >= 10 && (topic.TopicID == [16]byte{} || topic.TopicID != request.Topics[0].TopicID) {
		return ErrCommitUnknown
	}
	switch kerr.ErrorForCode(topic.Partitions[0].ErrorCode) {
	case nil:
		return nil
	case kerr.IllegalGeneration, kerr.UnknownMemberID, kerr.RebalanceInProgress:
		return ErrConsumerAssignment
	default:
		return ErrCommitUnknown
	}
}
