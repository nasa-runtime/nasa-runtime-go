package nafka

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ErrTransferTimeout 表示未能在本次目标观测或接管的共同预算内建立证据。
var ErrTransferTimeout = errors.New("Kafka transfer target check timed out")

// TransferStatus 区分实际目标交付和已在来源 checkpoint 确认的进度。
type TransferStatus struct {
	ReplayStatus
	Delivered     uint64
	DeliveryError error
}

// TransferHandle 控制一个同时由来源和目标持有的有限转发任务。
type TransferHandle struct {
	replay    *ReplayHandle
	processor *transferProcessor
}

type transferProcessor struct {
	plan        TransferPlan
	destination *Source
	lane        *producerState
	identity    ReplayIdentityProvider
	topics      []string
	routes      map[ConsumerPartition]ConsumerPartition
	schemas     *transferSchemaResolver

	mu        sync.Mutex
	delivered uint64
	failure   error
}

// StartTransfer 业务作用：把同一冻结范围的原文转发到经批准的目标分区，目标确认后才允许推进源进度。
// 参数说明：
// - ctx：本次登记的调用期限。
// - plan：固定来源、目标、路由与正文策略的合同。
// - destination：负责实际发布和目标侧关停的来源。
// - store：固定任务的独占持久存储。
// - sourceIdentity：可选来源资源目录，省略时使用当前 Kafka TopicID。
// - destinationIdentity：可选目标资源目录，省略时使用当前 Kafka TopicID。
// 返回：由两端管理的异步转发句柄。无效的路由、正文策略、关闭或容量不足在登记时拒绝。
func (s *Source) StartTransfer(ctx context.Context, plan TransferPlan, destination *Source, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider) (*TransferHandle, error) {
	return s.startTransfer(ctx, plan, destination, store, sourceIdentity, destinationIdentity, nil)
}

// StartTransferWithRegistries 业务作用：按批准的 Confluent 映射启动拥有两端实际 Registry 能力的转发。
// 参数说明：
// - ctx：本次登记的调用期限。
// - plan：冻结的来源、目标、明确路由及 schema ID 策略。
// - destination：负责实际目标发布和关停的来源。
// - store：本次稳定任务的独占持久存储。
// - sourceIdentity：可选来源资源代次目录。
// - destinationIdentity：可选目标资源代次目录。
// - registries：匹配计划名称的来源及目标 Registry 读取能力。
// 返回：两端共同管理的转发句柄。实际 ID、类型及定义未能证明时不向目标投递。
func (s *Source) StartTransferWithRegistries(ctx context.Context, plan TransferPlan, destination *Source, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider, registries TransferRegistries) (*TransferHandle, error) {
	return s.startTransfer(ctx, plan, destination, store, sourceIdentity, destinationIdentity, &registries)
}

// startTransfer 业务作用：绑定两端管理责任与冻结处理语义，统一原文和映射策略的准入。
// 参数说明：
// - ctx：本次登记期限。
// - plan：完整范围、目的地及处理合同。
// - destination：实际目标发布来源。
// - store：任务共享 checkpoint。
// - sourceIdentity：可选来源资源目录。
// - destinationIdentity：可选目标资源目录。
// - registries：映射策略必须提供的双端 Registry 绑定。
// 返回：已登记的唯一转发任务；任何冻结授权或两端责任不完整时拒绝。
func (s *Source) startTransfer(ctx context.Context, plan TransferPlan, destination *Source, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider, registries *TransferRegistries) (*TransferHandle, error) {
	if s == nil || s.state == nil || destination == nil || destination.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil || store == nil {
		return nil, ErrTransferConfig
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	target := destination.state
	if plan.Replay.SourceID != s.state.name || plan.Target.SourceID != target.name {
		return nil, ErrTransferContract
	}
	schemas, err := newTransferSchemaResolver(plan.PayloadPolicy, registries)
	if err != nil {
		return nil, err
	}
	lane := target.lanes[plan.Target.Lane]
	if lane == nil {
		return nil, ErrLane
	}
	topics := slices.Sorted(maps.Keys(plan.Target.TopicGenerations))
	for _, topic := range topics {
		if _, allowed := lane.state.topics[topic]; !allowed {
			return nil, ErrTransferContract
		}
	}
	plan.Replay.TopicGenerations = maps.Clone(plan.Replay.TopicGenerations)
	plan.Target.TopicGenerations = maps.Clone(plan.Target.TopicGenerations)
	plan.Target.Partitions = slices.Clone(plan.Target.Partitions)
	routes := make(map[ConsumerPartition]ConsumerPartition, len(plan.Routes))
	for _, route := range plan.Routes {
		routes[route.Source] = route.Destination
	}
	processor := &transferProcessor{
		plan:        plan,
		destination: destination,
		lane:        lane.state,
		identity:    destinationIdentity,
		topics:      topics,
		routes:      routes,
		schemas:     schemas,
	}
	// 先锁定目标的登记额度，直到来源和目标均可观测到同一任务，关停不能漏掉未绑定的责任。
	target.transferMu.Lock()
	defer target.transferMu.Unlock()
	if target.admission.Load() {
		return nil, ErrClosed
	}
	if len(target.incoming) >= 16 {
		return nil, ErrCapacity
	}
	replay, err := s.startReplay(ctx, plan.Replay, store, sourceIdentity, processor, target)
	if err != nil {
		return nil, err
	}
	if target.incoming == nil {
		target.incoming = make(map[*replayTask]struct{})
	}
	target.incoming[replay.task] = struct{}{}
	return &TransferHandle{
		replay:    replay,
		processor: processor,
	}, nil
}

// StartTransfer 业务作用：在两个已绑定的命名来源之间登记实际历史转发。
// 参数说明：
// - ctx：本次登记的调用期限。
// - plan：来源、目标和批准路由的冻结合同。
// - destination：接收记录并承担关停责任的目标句柄。
// - store：任务独占的共享 checkpoint。
// - sourceIdentity：可选来源资源目录。
// - destinationIdentity：可选目标资源目录。
// 返回：两边共同负责的任务句柄；声明与实际来源不一致时拒绝。
func (h *SourceHandle) StartTransfer(ctx context.Context, plan TransferPlan, destination *SourceHandle, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider) (*TransferHandle, error) {
	if h == nil || destination == nil {
		return nil, ErrClosed
	}
	return h.source.StartTransfer(ctx, plan, destination.source, store, sourceIdentity, destinationIdentity)
}

// StartTransferWithRegistries 业务作用：通过命名来源执行具有独立双端 Registry 证据的转发。
// 参数说明：
// - ctx：本次登记期限。
// - plan：固定来源、目的地与映射合同。
// - destination：实际承担转发结果的目标句柄。
// - store：任务的独占持久存储。
// - sourceIdentity：可选实时来源资源目录。
// - destinationIdentity：可选实时目标资源目录。
// - registries：经批准的双端 Registry 读能力。
// 返回：目标和来源共管的实际任务句柄，缺失任一角色时拒绝。
func (h *SourceHandle) StartTransferWithRegistries(ctx context.Context, plan TransferPlan, destination *SourceHandle, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider, registries TransferRegistries) (*TransferHandle, error) {
	if h == nil || destination == nil {
		return nil, ErrClosed
	}
	return h.source.StartTransferWithRegistries(ctx, plan, destination.source, store, sourceIdentity, destinationIdentity, registries)
}

// Fingerprint 业务作用：将目标成功合同绑定到来源 checkpoint 领取和恢复。
// 参数说明: 无。
// 返回：目标、固定路由与正文策略的共同处理摘要。
func (p *transferProcessor) Fingerprint() string {
	return p.plan.Replay.PipelineFingerprint
}

// Process 业务作用：为一次原始来源处理承担完整目标交付责任，记录首个失败。
// 参数说明：
// - ctx：任务的取消范围，原生接管后仍等待实际回执。
// - record：当前实际 Kafka 来源记录。
// 返回：目标 broker 真实确认才成功。失败后来源保持最后持久位置。
func (p *transferProcessor) Process(ctx context.Context, record ReplayRecord) error {
	err := p.send(ctx, record)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		p.delivered++
	} else if p.failure == nil && !errors.Is(err, context.Canceled) {
		p.failure = err
	}
	return err
}

// send 业务作用：复验路由、证据及物理目标，接管后保持所有权直到实际 Kafka 回执。
// 参数说明：
// - ctx：目标核验和投递接管的任务范围。
// - record：当前实际来源与原文。
// 返回：确认到对应固定主题及分区才成功，不能确认时拒绝向源报告成功。
func (p *transferProcessor) send(ctx context.Context, record ReplayRecord) error {
	destination, ok := p.routes[record.ConsumerPartition]
	if !ok || record.ClusterID != p.plan.Replay.ClusterID {
		return ErrTransferContract
	}
	headers, err := p.plan.forwardHeaders(record, destination)
	if err != nil {
		return err
	}
	size := len(record.Key) + len(record.Value)
	for _, header := range headers {
		size += len(header.Name) + len(header.Value)
	}
	if size > p.lane.config.MaxRecordBytes {
		return ErrCapacity
	}
	timeout := min(10*time.Second, p.lane.config.RequestTimeout)
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// 同一预算覆盖 schema 证据、目标物理复验和接管。未经双端证明的正文不能到达生产 lane。
	value, err := p.schemas.rewrite(wait, record.Value, p.lane.config.MaxRecordBytes)
	if err != nil {
		return err
	}
	record.Value = value
	// 每次物理发送重新核对完整目标，之前取得的路径或已成功回执不能继续授权新记录。
	if err := p.verifyTarget(wait, timeout); err != nil {
		return err
	}
	receipt, err := p.lane.enqueuePrepared(wait, size, func() *kgo.Record {
		return freezeRawKafkaRecord(destination.Topic, destination.Partition, &record.CommittedRecord, headers)
	})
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
// 返回：全部目标资源仍满足原合同才成功。停止、预算耗尽或证据不足均拒绝发送。
func (p *transferProcessor) verifyTarget(ctx context.Context, timeout time.Duration) error {
	current, err := p.destination.ObserveReplay(ctx, p.topics, nil, timeout)
	var generations map[string]string
	if err == nil {
		if p.identity == nil {
			generations, err = current.TopicGenerations()
		} else {
			generations, err = p.identity(ctx, current.ClusterID, slices.Clone(p.topics))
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
	return p.plan.Target.ValidateCurrent(current, generations)
}

// Status 业务作用：查看当前源 checkpoint 和实际目标交付的独立事实。
// 参数说明: 无。
// 返回：两端进度快照。目标确认可能领先于源持久进度。
func (h *TransferHandle) Status() TransferStatus {
	if h == nil {
		return TransferStatus{ReplayStatus: (*ReplayHandle)(nil).Status()}
	}
	return h.transferStatus(h.replay.Status())
}

// Pause 业务作用：停止转发新记录进入目标交付，保留已接管记录的责任。
// 参数说明: 无。
// 返回：当前状态，有在途工作时继续等待实际回执和源持久化。
func (h *TransferHandle) Pause() TransferStatus {
	if h == nil {
		return h.Status()
	}
	return h.transferStatus(h.replay.Pause())
}

// Resume 业务作用：在原批准路由上恢复尚未关闭的暂停任务。
// 参数说明: 无。
// 返回：当前状态，停止后的句柄不能重新开启。
func (h *TransferHandle) Resume() TransferStatus {
	if h == nil {
		return h.Status()
	}
	return h.transferStatus(h.replay.Resume())
}

// Cancel 业务作用：停止所有新目标准入，保留实际接管的在途交付。
// 参数说明: 无。
// 返回：当前状态；真实结束后才能归还两端登记及持久权威。
func (h *TransferHandle) Cancel() TransferStatus {
	if h == nil {
		return h.Status()
	}
	return h.transferStatus(h.replay.Cancel())
}

// Wait 业务作用：等待两端的实际工作、Kafka 客户端与源存储租约退出。
// 参数说明：
// - ctx：本次等待的范围，不负责取消原任务。
// 返回：两端可观测进度及本次等待结果，业务失败保留在状态。
func (h *TransferHandle) Wait(ctx context.Context) (TransferStatus, error) {
	if h == nil {
		return h.Status(), ErrClosed
	}
	replay, err := h.replay.Wait(ctx)
	return h.transferStatus(replay), err
}

// transferStatus 业务作用：把同一目标交付器的实际结果附到来源状态。
// 参数说明：
// - replay：通过回放句柄取得的来源快照。
// 返回：包含真实确认计数及首个稳定目标失败的独立状态。
func (h *TransferHandle) transferStatus(replay ReplayStatus) TransferStatus {
	if h.processor == nil {
		return TransferStatus{ReplayStatus: replay}
	}
	h.processor.mu.Lock()
	defer h.processor.mu.Unlock()
	return TransferStatus{
		ReplayStatus:  replay,
		Delivered:     h.processor.delivered,
		DeliveryError: h.processor.failure,
	}
}
