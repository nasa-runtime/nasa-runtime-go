package nafka

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
)

// DltReplayStatus 区分经批准回投、按有效来源筛选和收到确认的原文隔离。
type DltReplayStatus struct {
	ReplayStatus
	Forwarded   uint64
	Skipped     uint64
	Quarantined uint64
	Failure     error
}

// DltReplayHandle 控制由来源和目标共同持有的有限死信回投任务。
type DltReplayHandle struct {
	replay    *ReplayHandle
	processor *dltReplayProcessor
}

type dltReplayProcessor struct {
	plan     DltReplayPlan
	delivery *transferDelivery
	routes   map[ConsumerPartition]ConsumerPartition

	mu          sync.Mutex
	forwarded   uint64
	skipped     uint64
	quarantined uint64
	failure     error
}

type dltReplayDisposition uint8

const (
	dltSkipped dltReplayDisposition = iota
	dltForwarded
	dltQuarantined
)

// StartDltReplay 业务作用：执行有限死信回投，按已批准来源筛选、回投或确认原文隔离后推进来源。
// 参数说明：
// - ctx：本次同步登记期限。
// - plan：事先冻结的实际读取范围、目标、过滤和隔离规则。
// - destination：负责目标发布和真实停机的 Kafka 来源。
// - store：为任务提供持久独占权的存储。
// - sourceIdentity：可选的实际死信主题代次目录。
// - destinationIdentity：可选的目标代次目录。
// - registries：如果使用 schema 映射，必须绑定准确的双端 Registry 读取能力。
// 返回：两端共同管理的任务。未确认的目标交付、传输或错误证据不会推进来源。
func (s *Source) StartDltReplay(ctx context.Context, plan DltReplayPlan, destination *Source, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider, registries *TransferRegistries) (*DltReplayHandle, error) {
	if s == nil || s.state == nil || destination == nil || destination.state == nil {
		return nil, ErrClosed
	}
	if ctx == nil || store == nil {
		return nil, ErrDltReplayConfig
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	if plan.Replay.SourceID != s.state.name {
		return nil, ErrDltReplayContract
	}
	delivery, err := newTransferDelivery(plan.Target, plan.PayloadPolicy, destination, destinationIdentity, registries)
	if errors.Is(err, ErrTransferContract) {
		return nil, ErrDltReplayContract
	}
	if err != nil {
		return nil, err
	}
	plan.Replay.TopicGenerations = maps.Clone(plan.Replay.TopicGenerations)
	plan.Target = delivery.target
	plan.OriginGroups = slices.Clone(plan.OriginGroups)
	if plan.InvalidPolicy.Quarantine != nil {
		coordinate := *plan.InvalidPolicy.Quarantine
		plan.InvalidPolicy.Quarantine = &coordinate
	}
	processor := &dltReplayProcessor{
		plan:     plan,
		delivery: delivery,
		routes:   makeTransferRoutes(plan.Routes),
	}
	replay, err := s.startDestinationReplay(ctx, plan.Replay, store, sourceIdentity, processor, destination.state)
	if err != nil {
		return nil, err
	}
	return &DltReplayHandle{
		replay:    replay,
		processor: processor,
	}, nil
}

// StartDltReplay 业务作用：在已绑定的来源和目标之间登记独占回投与隔离责任。
// 参数说明：
// - ctx：本次同步登记期限。
// - plan：原读取、回投和隔离合同。
// - destination：实际目标的来源句柄。
// - store：任务独占的持久进度。
// - sourceIdentity：可选来源资源目录。
// - destinationIdentity：可选目标资源目录。
// - registries：映射模式明确指定的双端 Registry 读取能力。
// 返回：受两端管理的异步任务。任一端不可用时拒绝登记。
func (h *SourceHandle) StartDltReplay(ctx context.Context, plan DltReplayPlan, destination *SourceHandle, store CheckpointStore,
	sourceIdentity, destinationIdentity ReplayIdentityProvider, registries *TransferRegistries) (*DltReplayHandle, error) {
	if h == nil || destination == nil {
		return nil, ErrClosed
	}
	return h.source.StartDltReplay(ctx, plan, destination.source, store, sourceIdentity, destinationIdentity, registries)
}

// Fingerprint 业务作用：以本次有效回投和隔离合同取得及复验持久责任。
// 参数说明: 无。
// 返回：与原计划成功条件匹配的处理指纹。
func (p *dltReplayProcessor) Fingerprint() string {
	return p.plan.Replay.PipelineFingerprint
}

// Process 业务作用：为一条真实死信执行完整处理并记录首个稳定失败或实际结果。
// 参数说明：
// - ctx：本次任务取消范围。
// - record：从冻结死信范围读到的原文。
// 返回：合法筛选或真实目标确认后成功，其它错误保留最后持久位点。
func (p *dltReplayProcessor) Process(ctx context.Context, record ReplayRecord) error {
	disposition, err := p.processRecord(ctx, record)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		if p.failure == nil && !errors.Is(err, context.Canceled) {
			p.failure = err
		}
		return err
	}
	switch disposition {
	case dltSkipped:
		p.skipped++
	case dltForwarded:
		p.forwarded++
	case dltQuarantined:
		p.quarantined++
	}
	return nil
}

// processRecord 业务作用：只允许明确来源证据错误触发原文隔离，确保失败不会被概括成成功。
// 参数说明：
// - ctx：任务的实际执行期限。
// - record：待处理的实际死信原文。
// 返回：独立的筛选、回投或隔离结果。目标未确认或非输入错误时保留来源位置。
func (p *dltReplayProcessor) processRecord(ctx context.Context, record ReplayRecord) (dltReplayDisposition, error) {
	if record.ClusterID != p.plan.Replay.ClusterID {
		return dltSkipped, ErrDltReplayContract
	}
	disposition, err := p.forward(ctx, record)
	if err == nil || p.plan.InvalidPolicy.Quarantine == nil {
		return disposition, err
	}
	var reason DltQuarantineReason
	switch {
	case errors.Is(err, ErrDltMissingEvidence):
		reason = DltQuarantineMissingEvidence
	case errors.Is(err, ErrDltEvidence):
		reason = DltQuarantineInvalidEvidence
	case errors.Is(err, ErrDltReplayLimit):
		reason = DltQuarantineReplayLimit
	default:
		// schema、网络或投递未知没有确定的失败证据，不能改发隔离并越过来源。
		return disposition, err
	}
	headers, err := p.plan.quarantineDltHeaders(record, reason)
	if err != nil {
		return dltSkipped, err
	}
	if err := p.delivery.send(ctx, record, *p.plan.InvalidPolicy.Quarantine, headers, false); err != nil {
		return dltSkipped, err
	}
	return dltQuarantined, nil
}

// forward 业务作用：先核对所有来源证据，再按原业务坐标和允许组筛选并确认实际回投。
// 参数说明：
// - ctx：回投目标核验与交付的任务范围。
// - record：实际死信原文。
// 返回：筛选或真实回投成功。已隔离、来源证据无效及次数超限不允许直接跳过。
func (p *dltReplayProcessor) forward(ctx context.Context, record ReplayRecord) (dltReplayDisposition, error) {
	evidence, err := ReadDltEvidence(record.Headers)
	if err != nil {
		return dltSkipped, err
	}
	if evidence == nil {
		return dltSkipped, ErrDltMissingEvidence
	}
	if _, err := ReadDltReplayTrace(record.Headers); err != nil {
		return dltSkipped, err
	}
	if _, err := ReadTransferTrace(record.Headers); err != nil {
		return dltSkipped, ErrDltEvidence
	}
	if isolation, err := ReadDltQuarantineTrace(record.Headers); err != nil || isolation != nil {
		// 原隔离证据保留独立处置责任，控制面必须显式处理后才能重新投放。
		return dltSkipped, ErrDltEvidence
	}
	origin := ConsumerPartition{
		Topic:     evidence.OriginTopic,
		Partition: evidence.OriginPartition,
	}
	destination, found := p.routes[origin]
	_, groupAllowed := slices.BinarySearch(p.plan.OriginGroups, evidence.OriginGroup)
	if !found || len(p.plan.OriginGroups) > 0 && !groupAllowed {
		return dltSkipped, nil
	}
	headers, err := p.plan.forwardDltHeaders(record, *evidence, destination)
	if err != nil {
		return dltSkipped, err
	}
	if err := p.delivery.send(ctx, record, destination, headers, true); err != nil {
		return dltSkipped, err
	}
	return dltForwarded, nil
}

// Status 业务作用：读取当前死信回投和来源持久进度的独立快照。
// 参数说明: 无。
// 返回：筛选、回投、隔离及来源最后确认进度。目标计数可能暂时领先来源。
func (h *DltReplayHandle) Status() DltReplayStatus {
	if h == nil {
		return DltReplayStatus{ReplayStatus: (*ReplayHandle)(nil).Status()}
	}
	return h.statusWithReplay(h.replay.Status())
}

// Pause 业务作用：暂停受管死信任务的新准入，保留已接受的真实处置。
// 参数说明: 无。
// 返回：当前状态，实际隔离和回投结束以前保持排干责任。
func (h *DltReplayHandle) Pause() DltReplayStatus {
	if h == nil {
		return h.Status()
	}
	return h.statusWithReplay(h.replay.Pause())
}

// Resume 业务作用：让暂停的回投使用原批准范围和处理合同继续准入。
// 参数说明: 无。
// 返回：当前状态，关闭或结束的句柄不重新打开。
func (h *DltReplayHandle) Resume() DltReplayStatus {
	if h == nil {
		return h.Status()
	}
	return h.statusWithReplay(h.replay.Resume())
}

// Cancel 业务作用：停止新的回投处理并继续承担已接管的 Kafka 和持久进度责任。
// 参数说明: 无。
// 返回：当前状态，实际活动退出后才释放两端登记。
func (h *DltReplayHandle) Cancel() DltReplayStatus {
	if h == nil {
		return h.Status()
	}
	return h.statusWithReplay(h.replay.Cancel())
}

// Wait 业务作用：等待死信任务实际退出并读取最终真实结果。
// 参数说明：
// - ctx：本次调用允许等待的期限。
// 返回：任务结果和本次等待错误，取消等待不撤销已发生的业务效果。
func (h *DltReplayHandle) Wait(ctx context.Context) (DltReplayStatus, error) {
	if h == nil {
		return h.Status(), ErrClosed
	}
	replay, err := h.replay.Wait(ctx)
	return h.statusWithReplay(replay), err
}

// statusWithReplay 业务作用：把同一任务的实际分类结果附到可信的来源进度快照。
// 参数说明：
// - replay：基础有界回放的状态和持久进度。
// 返回：独立的死信任务状态，不发布内部指针或原始消息。
func (h *DltReplayHandle) statusWithReplay(replay ReplayStatus) DltReplayStatus {
	if h.processor == nil {
		return DltReplayStatus{ReplayStatus: replay}
	}
	p := h.processor
	p.mu.Lock()
	defer p.mu.Unlock()
	return DltReplayStatus{
		ReplayStatus: replay,
		Forwarded:    p.forwarded,
		Skipped:      p.skipped,
		Quarantined:  p.quarantined,
		Failure:      p.failure,
	}
}
