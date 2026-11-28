package nafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// OffsetIsolation 选择 Kafka ListOffsets 的读取隔离。
type OffsetIsolation uint8

const (
	// OffsetReadUncommitted 使用普通日志末尾。
	OffsetReadUncommitted OffsetIsolation = iota
	// OffsetReadCommitted 使用事务可见的最后稳定位置。
	OffsetReadCommitted
)

// OffsetMissing 表示没有取得有效位置的确定原因。
type OffsetMissing string

const (
	OffsetNotRequested      OffsetMissing = "not_requested"
	OffsetNoCommittedOffset OffsetMissing = "no_committed_offset"
	OffsetNoTimestampMatch  OffsetMissing = "no_timestamp_match"
	OffsetResourceMissing   OffsetMissing = "resource_missing"
	OffsetAuthorization     OffsetMissing = "authorization"
	OffsetTimeout           OffsetMissing = "timeout"
	OffsetUnavailable       OffsetMissing = "unavailable"
	OffsetInconsistent      OffsetMissing = "inconsistent"
)

// ObservedOffset 保存实际位置或缺失原因。取得位置时 Value 非 nil，即使位置为零。
// ObservedAt 是本地取得证据的时刻。
type ObservedOffset struct {
	Value      *int64
	Missing    OffsetMissing
	ObservedAt time.Time
}

// PartitionOffsets 保存一个实际分区的多项位置，Lag 是 offset 距离。
type PartitionOffsets struct {
	ConsumerPartition
	Beginning       ObservedOffset
	End             ObservedOffset
	Committed       ObservedOffset
	TimestampOffset ObservedOffset
	Lag             ObservedOffset
}

// OffsetObservationRequest 声明只读分区、隔离级别、可选组和非负毫秒时间戳。
// Group 为空时不查询组提交和 lag。
type OffsetObservationRequest struct {
	Partitions      []ConsumerPartition
	Isolation       OffsetIsolation
	Group           string
	TimestampMillis *int64
}

// OffsetObservation 保存同一来源的只读报告，分区按主题和分区号排序。
// 各字段注明自身观测时刻，查询结果可能来自不同 broker 请求。
type OffsetObservation struct {
	SourceID    string
	Group       string
	Isolation   OffsetIsolation
	StartedAt   time.Time
	CompletedAt time.Time
	Partitions  []PartitionOffsets
}

// ObserveOffsets 业务作用：只读取得选定分区的范围、时间位置和可选稳定组提交，并保留每项缺失原因。
// 参数说明：
// - ctx：全部 broker 请求共用范围，以调用方期限和来源管理预算中较早者为准。
// - request：至多一万个唯一坐标、隔离级别、可选消费组和时间戳。
// 返回：已核实的部分证据和未获得字段的原因。调用方取消、无效声明或来源关闭时返回错误，没有组成员或提交副作用。
func (a *KafkaAdmin) ObserveOffsets(ctx context.Context, request OffsetObservationRequest) (OffsetObservation, error) {
	if a == nil || a.source == nil {
		return OffsetObservation{}, ErrClosed
	}
	if ctx == nil || len(request.Partitions) == 0 || len(request.Partitions) > 10_000 ||
		request.Isolation > OffsetReadCommitted || request.Group != "" && !validConsumerGroup(request.Group) {
		return OffsetObservation{}, ErrConfig
	}
	timestamp := int64(-1)
	if request.TimestampMillis != nil {
		timestamp = *request.TimestampMillis
		if timestamp < 0 {
			return OffsetObservation{}, ErrConfig
		}
	}
	order := slices.Clone(request.Partitions)
	slices.SortFunc(order, func(left, right ConsumerPartition) int {
		return cmp.Or(cmp.Compare(left.Topic, right.Topic), cmp.Compare(left.Partition, right.Partition))
	})
	for index, coordinate := range order {
		if !kafkaIdentity(coordinate.Topic, 249) || coordinate.Partition < 0 || index > 0 && coordinate == order[index-1] {
			return OffsetObservation{}, ErrConfig
		}
	}
	if err := ctx.Err(); err != nil {
		return OffsetObservation{}, err
	}
	source := a.source
	lease, err := source.admin.acquire(source, "admin", false)
	if err != nil {
		return OffsetObservation{}, err
	}
	defer lease.release()
	budget, cancel := context.WithTimeout(ctx, min(lease.requestTimeout, 5*time.Minute))
	defer cancel()
	started := time.Now()
	report := OffsetObservation{
		SourceID:   source.name,
		Group:      request.Group,
		Isolation:  request.Isolation,
		StartedAt:  started,
		Partitions: make([]PartitionOffsets, len(order)),
	}
	for index, coordinate := range order {
		report.Partitions[index] = PartitionOffsets{
			ConsumerPartition: coordinate,
			Committed:         missingOffset(OffsetNotRequested),
			TimestampOffset:   missingOffset(OffsetNotRequested),
			Lag:               missingOffset(OffsetNotRequested),
		}
		report.Partitions[index].rejectRequested(request.Group, timestamp, OffsetTimeout)
	}
	var establishedCluster string
	for first := 0; first < len(order) && budget.Err() == nil && !source.admission.Load(); {
		last := first + 1
		for last < len(order) && order[last].Topic == order[first].Topic {
			last++
		}
		observeOffsetTopic(budget, lease.client, request, timestamp, report.Partitions[first:last], &establishedCluster)
		first = last
	}
	// 只有仍开放的源可以交付报告；预算到期只封存已核实的字段，调用取消撤回整个报告。
	if source.admission.Load() {
		return OffsetObservation{}, ErrClosed
	}
	if err := ctx.Err(); errors.Is(err, context.Canceled) {
		return OffsetObservation{}, err
	}
	report.CompletedAt = time.Now()
	for index := range report.Partitions {
		item := &report.Partitions[index]
		for _, field := range []*ObservedOffset{&item.Beginning, &item.End, &item.Committed, &item.TimestampOffset, &item.Lag} {
			if field.Missing == OffsetTimeout {
				field.ObservedAt = report.CompletedAt
			}
		}
	}
	return report, nil
}

// observeOffsetTopic 业务作用：读取同主题各分区并复验实际身份，拒绝由不同物理代次拼成的结果。
// 参数说明：
// - ctx：全部请求的剩余期限。
// - client：原来源只读 Admin 连接。
// - request：隔离级别与可选消费组。
// - timestamp：可选非负时间戳，-1 表示未请求时间定位。
// - items：一个明确主题的已排序分区结果。
// - cluster：本轮已经证明的集群。
// 返回：就地填充证据，保留分区和字段级缺失。
func observeOffsetTopic(ctx context.Context, client *kgo.Client, request OffsetObservationRequest, timestamp int64, items []PartitionOffsets, cluster *string) {
	topic := items[0].Topic
	before, err := offsetTopicIdentity(ctx, client, topic)
	if err == nil {
		if *cluster == "" {
			*cluster = before.cluster
		}
		if *cluster != before.cluster {
			err = ErrTopologyChanged
		}
	}
	if err != nil {
		for index := range items {
			items[index].rejectRequested(request.Group, timestamp, offsetFailure(ctx, err))
		}
		return
	}
	for index := range items {
		item := &items[index]
		if ctx.Err() != nil {
			return
		}
		if item.Partition >= int32(len(before.partitions)) {
			item.rejectRequested(request.Group, timestamp, OffsetResourceMissing)
			continue
		}
		epoch := before.partitions[item.Partition].epoch
		item.Beginning = inspectKafkaOffset(ctx, client, item.ConsumerPartition, epoch, -2, request.Isolation)
		item.End = inspectKafkaOffset(ctx, client, item.ConsumerPartition, epoch, -1, request.Isolation)
		if timestamp >= 0 {
			item.TimestampOffset = inspectKafkaOffset(ctx, client, item.ConsumerPartition, epoch, timestamp, request.Isolation)
		}
		// 分开读取的多个字段必须仍属于初次确认的 cluster、TopicID 和分区代次。
		err := verifyOffsetTopic(ctx, client, topic, before)
		if err != nil {
			item.rejectRequested(request.Group, timestamp, offsetFailure(ctx, err))
			continue
		}
		if item.Beginning.Value != nil && item.End.Value != nil && *item.Beginning.Value > *item.End.Value {
			// 保留起点超过可读末尾时不使用这两个结果推导位置距离。
			item.Beginning = missingOffset(OffsetInconsistent)
			item.End = item.Beginning
		}
		if request.Group != "" {
			item.Committed = observeStableCommit(ctx, client, request.Group, item.ConsumerPartition, before)
			if item.Committed.Missing == OffsetInconsistent {
				// 组位置复验已经看到代次变化，本分区此前的位置也不能用于本轮报告。
				item.rejectRequested(request.Group, timestamp, OffsetInconsistent)
				continue
			}
			item.Lag = item.Committed
			if item.Committed.Value != nil {
				item.Lag = item.End
				if item.End.Value != nil {
					lag := max(0, *item.End.Value-*item.Committed.Value)
					item.Lag = ObservedOffset{
						Value:      &lag,
						ObservedAt: time.Now(),
					}
				}
			}
		}
	}
}

// offsetTopicIdentity 业务作用：保留明确的 broker 资源状态并核对真实主题拓扑。
// 参数说明：
// - ctx：元数据查询的剩余期限。
// - client：原 Kafka 来源的客户端。
// - topic：待确认的确切主题。
// 返回：带 ClusterID、TopicID 及分区代次的完整证据或原查询错误。
func offsetTopicIdentity(ctx context.Context, client *kgo.Client, topic string) (topicIdentity, error) {
	cluster, metadata, err := readAdminTopic(ctx, client, topic)
	if err != nil {
		return topicIdentity{}, err
	}
	return buildTopicIdentity(cluster, metadata)
}

// verifyOffsetTopic 业务作用：在拼接不同原生请求之前确认物理主题和 leader 证据始终可比较。
// 参数说明：
// - ctx：复验剩余期限。
// - client：原来源 Kafka 客户端。
// - topic：已经存在的原主题。
// - before：读取位置之前的身份与拓扑。
// 返回：身份一致时成功。明确消失、变化及无法复验分别保留错误。
func verifyOffsetTopic(ctx context.Context, client *kgo.Client, topic string, before topicIdentity) error {
	after, err := offsetTopicIdentity(ctx, client, topic)
	if errors.Is(err, ErrTopicNotFound) {
		return ErrTopologyChanged
	}
	if err != nil {
		return err
	}
	if after.cluster != before.cluster || after.topicID != before.topicID || !slices.Equal(after.partitions, before.partitions) {
		return ErrTopologyChanged
	}
	return nil
}

// inspectKafkaOffset 业务作用：为确认过的分区封存一次位置证据，区分 broker 明确无匹配和读取失败。
// 参数说明：
// - ctx：本次真实请求的剩余时间。
// - client：原 Kafka 来源客户端。
// - coordinate：已确认物理主题的分区坐标。
// - epoch：先前取得的 leader 代次。
// - selector：最早、最新或非负时间戳。
// - isolation：范围与时间查询的读取隔离。
// 返回：只读位置、没有时间匹配或对应缺失原因。
func inspectKafkaOffset(ctx context.Context, client *kgo.Client, coordinate ConsumerPartition, epoch int32, selector int64, isolation OffsetIsolation) ObservedOffset {
	offset, err := queryKafkaOffset(ctx, client, coordinate.Topic, coordinate.Partition, epoch, selector, int8(isolation), selector >= 0)
	if err != nil {
		return missingOffset(offsetFailure(ctx, err))
	}
	if offset == -1 {
		return missingOffset(OffsetNoTimestampMatch)
	}
	return ObservedOffset{
		Value:      &offset,
		ObservedAt: time.Now(),
	}
}

// observeStableCommit 业务作用：为单个分区离线读取并复验已裁决组位置，独立保留本字段失败。
// 参数说明：
// - ctx：协调器查询与复验的共同剩余期限。
// - client：未入组的原来源管理连接。
// - group：实际消费组。
// - coordinate：精确分区。
// - before：初始主题证据。
// 返回：稳定组位置、明确无历史或失败，未决事务不会生成有效位点。
func observeStableCommit(ctx context.Context, client *kgo.Client, group string, coordinate ConsumerPartition, before topicIdentity) ObservedOffset {
	scope := adminOffsetScope{
		topics:     []string{coordinate.Topic},
		partitions: map[string][]int32{coordinate.Topic: {coordinate.Partition}},
		expected:   map[ConsumerPartition]struct{}{coordinate: {}},
		identity:   map[string]topicIdentity{coordinate.Topic: before},
	}
	positions, err := scope.readAdminCommitted(ctx, client, group)
	if err != nil {
		return missingOffset(offsetFailure(ctx, err))
	}
	// 发布稳定提交前核对原主题身份，防止按被删除主题的同名新分区解释组提交。
	if err := verifyOffsetTopic(ctx, client, coordinate.Topic, before); err != nil {
		return missingOffset(offsetFailure(ctx, err))
	}
	offset, found := positions[coordinate]
	if !found || offset < 0 {
		return missingOffset(OffsetNoCommittedOffset)
	}
	return ObservedOffset{
		Value:      &offset,
		ObservedAt: time.Now(),
	}
}

// rejectRequested 业务作用：身份或范围证据不足时撤销本分区的相关字段，保留调用方未请求的维度。
// 参数说明：
// - group：空值表示没有请求组位点。
// - timestamp：-1 表示没有请求按时间查找。
// - reason：此次各已请求字段的共同缺失原因。
// 返回：本分区对应字段统一丢弃位置值。
func (p *PartitionOffsets) rejectRequested(group string, timestamp int64, reason OffsetMissing) {
	missing := missingOffset(reason)
	p.Beginning, p.End = missing, missing
	if group != "" {
		p.Committed, p.Lag = missing, missing
	}
	if timestamp >= 0 {
		p.TimestampOffset = missing
	}
}

// offsetFailure 业务作用：将 broker 权限、缺席、预算和物理代次变化映射为封闭的可观察原因。
// 参数说明：
// - ctx：实际查询的共同期限。
// - err：Kafka 原生请求或身份校验取得的错误。
// 返回：该字段可报告的稳定原因，未知失败不会转为无位置历史。
func offsetFailure(ctx context.Context, err error) OffsetMissing {
	switch {
	case errors.Is(err, ErrTopologyChanged), errors.Is(err, kerr.FencedLeaderEpoch), errors.Is(err, kerr.UnknownLeaderEpoch):
		return OffsetInconsistent
	case errors.Is(err, ErrAdminAuthorization), errors.Is(err, kerr.TopicAuthorizationFailed),
		errors.Is(err, kerr.GroupAuthorizationFailed), errors.Is(err, kerr.ClusterAuthorizationFailed):
		return OffsetAuthorization
	case errors.Is(err, ErrTopicNotFound), errors.Is(err, kerr.UnknownTopicOrPartition):
		return OffsetResourceMissing
	case errors.Is(err, context.DeadlineExceeded), errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, kerr.RequestTimedOut):
		return OffsetTimeout
	default:
		return OffsetUnavailable
	}
}

// missingOffset 业务作用：记录没有可信位置的原因，避免缺失被解释成真实零位点。
// 参数说明：
// - reason：明确缺失或暂不可观测的分类。
// 返回：包含原因和本地观测时间的字段。
func missingOffset(reason OffsetMissing) ObservedOffset {
	return ObservedOffset{
		Missing:    reason,
		ObservedAt: time.Now(),
	}
}
