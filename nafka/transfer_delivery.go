package nafka

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type transferDelivery struct {
	target      TransferTarget
	destination *Source
	lane        *producerState
	identity    ReplayIdentityProvider
	topics      []string
	schemas     *transferSchemaResolver
}

// newTransferDelivery 业务作用：为回投和转发固定目标发布能力与物理身份复验方式。
// 参数说明：
// - target：已由外层计划校验的完整物理目标。
// - policy：目标正常写入使用的原文或 schema 映射规则。
// - destination：由宿主管理的实际目标来源。
// - identity：可选的运行期目标资源代次目录。
// - registries：映射需要的独立双端 Registry。
// 返回：只使用固定 lane 的独立交付器，目标、主题或 schema 能力不符时拒绝。
func newTransferDelivery(target TransferTarget, policy TransferPayloadPolicy, destination *Source,
	identity ReplayIdentityProvider, registries *TransferRegistries) (*transferDelivery, error) {
	state := destination.state
	if target.SourceID != state.name {
		return nil, ErrTransferContract
	}
	schemas, err := newTransferSchemaResolver(policy, registries)
	if err != nil {
		return nil, err
	}
	lane := state.lanes[target.Lane]
	if lane == nil {
		return nil, ErrLane
	}
	topics := slices.Sorted(maps.Keys(target.TopicGenerations))
	for _, topic := range topics {
		if _, allowed := lane.state.topics[topic]; !allowed {
			return nil, ErrTransferContract
		}
	}
	target.TopicGenerations = maps.Clone(target.TopicGenerations)
	target.Partitions = slices.Clone(target.Partitions)
	return &transferDelivery{
		target:      target,
		destination: destination,
		lane:        lane.state,
		identity:    identity,
		topics:      topics,
		schemas:     schemas,
	}, nil
}

// makeTransferRoutes 业务作用：以已批准的实际来源坐标查找唯一目标，运行时消息不能修改映射。
// 参数说明：
// - routes：已经验证无重叠的明确路由。
// 返回：与调用方路由切片独立的固定查找表。
func makeTransferRoutes(routes []TransferRoute) map[ConsumerPartition]ConsumerPartition {
	result := make(map[ConsumerPartition]ConsumerPartition, len(routes))
	for _, route := range routes {
		result[route.Source] = route.Destination
	}
	return result
}

// startDestinationReplay 业务作用：在目标容量和来源回放准入都可用时，绑定同一真实任务的两端责任。
// 参数说明：
// - ctx：本次登记期限。
// - plan：已经绑定处理器语义的实际冻结来源范围。
// - store：任务的独占持久存储。
// - identity：可选来源资源目录。
// - processor：承担实际目标确认的处理器。
// - target：实际目标来源状态。
// 返回：两端已经登记的异步回放或固定拒绝，关停不会漏掉未完整登记的责任。
func (s *Source) startDestinationReplay(ctx context.Context, plan ReplayPlan, store CheckpointStore,
	identity ReplayIdentityProvider, processor ReplayProcessor, target *sourceState) (*ReplayHandle, error) {
	// 先锁定目标容量，来源必须等到两个端点都可观察到同一任务才开始取得持久权威。
	target.transferMu.Lock()
	defer target.transferMu.Unlock()
	if target.admission.Load() {
		return nil, ErrClosed
	}
	if len(target.incoming) >= 16 {
		return nil, ErrCapacity
	}
	replay, err := s.startReplay(ctx, plan, store, identity, processor, target)
	if err != nil {
		return nil, err
	}
	if target.incoming == nil {
		target.incoming = make(map[*replayTask]struct{})
	}
	target.incoming[replay.task] = struct{}{}
	return replay, nil
}

// send 业务作用：复验完整目标并交付批准原文，接管后保留责任直至 Kafka 实际回执。
// 参数说明：
// - ctx：当前原始处理任务的取消范围。
// - record：当前实际来源与原文。
// - destination：已选定的批准目标分区。
// - headers：使用该目标合同准备的完整原文及证据头。
// - mapPayload：正常交付按计划映射；确定失败的隔离保持原文。
// 返回：固定目标 broker 实际确认时成功，不确定结果禁止确认源消息。
func (d *transferDelivery) send(ctx context.Context, record ReplayRecord, destination ConsumerPartition, headers []Header, mapPayload bool) error {
	if _, allowed := slices.BinarySearchFunc(d.target.Partitions, destination, compareKafkaPartition); !allowed {
		return ErrTransferContract
	}
	size := len(record.Key) + len(record.Value)
	for _, header := range headers {
		size += len(header.Name) + len(header.Value)
	}
	if size > d.lane.config.MaxRecordBytes {
		return ErrCapacity
	}
	timeout := min(10*time.Second, d.lane.config.RequestTimeout)
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if mapPayload {
		// 同一预算覆盖 schema 证据、目标物理复验和接管。未经双端证明的正文不能到达正常业务路由。
		value, err := d.schemas.rewrite(wait, record.Value, d.lane.config.MaxRecordBytes)
		if err != nil {
			return err
		}
		record.Value = value
	}
	// 每次物理发送重新核对完整目标，之前取得的路径或已成功回执不能继续授权新记录。
	if err := d.verifyTarget(wait, timeout); err != nil {
		return err
	}
	receipt, err := d.lane.enqueuePrepared(wait, size, func() *kgo.Record {
		return freezeRawKafkaRecord(destination.Topic, destination.Partition, &record.CommittedRecord, headers)
	}, nil)
	if err != nil {
		return err
	}
	// 接管后任务取消也必须等真实回执，让目标关停与来源 lease 共同覆盖在途交付。
	ack, err := receipt.Wait(context.Background())
	if err != nil {
		return err
	}
	if ack.Topic != destination.Topic || ack.Partition != destination.Partition {
		return ErrDeliveryUnknown
	}
	return nil
}

// verifyTarget 业务作用：向真实目标取得完整身份和分区证据，确认冻结路由此刻仍可使用。
// 参数说明：
// - ctx：观测、目录及发送接管的共同期限。
// - timeout：原生目标观测允许使用的最长时间。
// 返回：全部目标资源仍满足原合同时成功，停止、预算耗尽或证据不足均拒绝发送。
func (d *transferDelivery) verifyTarget(ctx context.Context, timeout time.Duration) error {
	current, err := d.destination.ObserveReplay(ctx, d.topics, nil, timeout)
	var generations map[string]string
	if err == nil {
		if d.identity == nil {
			generations, err = current.TopicGenerations()
		} else {
			generations, err = d.identity(ctx, current.ClusterID, slices.Clone(d.topics))
		}
	}
	if wait := ctx.Err(); wait != nil {
		if errors.Is(wait, context.DeadlineExceeded) {
			return ErrTransferTimeout
		}
		return wait
	}
	if err != nil {
		if errors.Is(err, ErrClosed) {
			return ErrClosed
		}
		return ErrTransferObservation
	}
	return d.target.ValidateCurrent(current, generations)
}
