package job

import (
	"context"
	"errors"
	"slices"
	"sync"
)

var (
	ErrFanoutMonitorInput  = errors.New("nadis/job: fanout monitor rejected")
	ErrFanoutMonitorBusy   = errors.New("nadis/job: fanout monitor sweep already running")
	ErrFanoutMonitorClosed = errors.New("nadis/job: fanout monitor admission closed")
)

type FanoutMonitor struct {
	state *fanoutMonitorState
}

type fanoutMonitorState struct {
	profile  *RuntimeProfile
	catalog  *FanoutHandlerCatalog
	receipts *FanoutReceiptRetrier
	ready    *FanoutReadyPromoter
	mu       sync.Mutex
	closed   bool
}

type FanoutReceiptSweepResult struct {
	Observed           int
	Stale              int
	Retried            int
	Skipped            int
	Reassigned         int
	AwaitingCapability int
}

// NewFanoutMonitor 业务作用：冻结同一运行实例的 Worker 目录及 Fanout 看门责任。
// 参数说明：
// - catalog：同运行实例的不可变 Fanout Worker 目录，提供兼容快照的原合同。
// 返回：独立监视实例或确定输入拒绝。构造只保留控制责任，实际扫描由调用者发起。
func (p *RuntimeProfile) NewFanoutMonitor(catalog *FanoutHandlerCatalog) (*FanoutMonitor, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	if catalog == nil || catalog.state == nil || catalog.state.profile != p.state {
		return nil, ErrFanoutMonitorInput
	}
	return p.newFanoutMonitor(catalog.state)
}

// newFanoutMonitor 业务作用：为当前节点保留同一布局的跨槽协调责任，可由仅注册普通任务的节点使用。
// 参数说明：
// - catalog：已校验同源的 Fanout Worker 目录，可缺席。
// 返回：具备公共协调能力的未启动监视器。需要 Worker 合同的动作仍须校验具体本地声明。
func (p *RuntimeProfile) newFanoutMonitor(catalog *fanoutHandlerCatalogState) (*FanoutMonitor, error) {
	p = &RuntimeProfile{state: p.state}
	receipts, err := p.NewFanoutReceiptRetrier()
	if err != nil {
		return nil, err
	}
	ready, err := p.NewFanoutReadyPromoter()
	if err != nil {
		return nil, err
	}
	state := &fanoutMonitorState{
		profile:  p,
		receipts: receipts,
		ready:    ready,
	}
	if catalog != nil {
		state.catalog = &FanoutHandlerCatalog{state: catalog}
	}
	return &FanoutMonitor{state: state}, nil
}

// SweepReceipts 业务作用：推进原桶到期回执，按根策略重发、终止或改派，保留当前物理分片坐标。
// 参数说明：
// - ctx：覆盖扫描、各次持久动作与解释的同一调用预算，剩余最多30秒。
// - bucket：原布局的 Fanout 桶下标。
// 返回：本轮已经确认的动作计数或首个失败，异常后的部分进展仍在结果中。形成未决写入时关闭本监视实例的新准入。
func (m *FanoutMonitor) SweepReceipts(ctx context.Context, bucket uint32) (result FanoutReceiptSweepResult, err error) {
	if m == nil || m.state == nil {
		return result, ErrFanoutMonitorInput
	}
	s := m.state
	release, err := s.reserveSweep(ctx)
	if err != nil {
		return result, err
	}
	defer func() {
		release(err)
	}()
	layout, snapshot, err := s.scanSweepBucket(ctx, bucket)
	if err != nil {
		return result, err
	}
	for _, candidate := range snapshot.description.Receipts.Entries {
		result.Observed++
		if err := s.sweepReceipt(ctx, layout, candidate, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// reserveSweep 业务作用：串行准入同一监视实例的实际扫描，并在任何一种写入未知时封闭后续处理。
// 参数说明：
// - ctx：本次扫描的共享预算与外部准入。
// 返回：处理结束时带最终错误调用的释放函数，忙碌、关闭或非法预算返回确定拒绝。
func (s *fanoutMonitorState) reserveSweep(ctx context.Context) (func(error), error) {
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if !s.mu.TryLock() {
		return nil, ErrFanoutMonitorBusy
	}
	if s.closed || fanoutControlContextClosed(ctx) {
		s.mu.Unlock()
		return nil, ErrFanoutMonitorClosed
	}
	return func(err error) {
		if fanoutMonitorUnsettled(err) {
			// 下一个桶可能仍见到首写留下的旧截止，未决动作先封闭监视准入，再交给持久对账。
			s.closed = true
		}
		s.mu.Unlock()
	}, nil
}

// fanoutMonitorUnsettled 业务作用：识别须由当前监视器和受管节点共同保留的持久未决责任。
// 参数说明：
// - err：一次受限看门动作的固定结果。
// 返回：可能已部分写入或曾存在未决控制时为 true，需要阻止后续新动作。
func fanoutMonitorUnsettled(err error) bool {
	switch err {
	case ErrFanoutReceiptRetryUnknown, ErrFanoutReadyPromotionUnknown, ErrFanoutEvidenceUnknown,
		ErrFanoutSkipUnknown, ErrFanoutReassignmentUnknown, ErrFanoutDeliveryUnknown, ErrFanoutInitialDeliveryUnsettled,
		ErrFanoutRecoveryUnknown, ErrFanoutRecoveryUnsettled,
		ErrFanoutCancelApplyUnknown, ErrRunCancelUnknown, ErrMarkedReapUnknown,
		ErrFanoutRootWatchUnknown, ErrFanoutRootWaitingUnknown, ErrFanoutRootFinishUnknown, ErrFanoutRootReconcileUnknown,
		ErrFanoutCleanupUnknown, ErrFanoutCleanupUnsettled, ErrFanoutCapabilityUnknown:
		return true
	default:
		return false
	}
}

// scanSweepBucket 业务作用：从本实例的实际布局和配置取得有界同桶到期观察。
// 参数说明：
// - ctx：覆盖原扫描与同轮动作的总预算。
// - bucket：原布局的桶下标。
// 返回：私有布局及同次有来源的只读快照，无法确认时保留原错误。
func (s *fanoutMonitorState) scanSweepBucket(ctx context.Context, bucket uint32) (*Layout, *FanoutDueSnapshot, error) {
	layout := &Layout{state: s.profile.state.layout}
	limit := min(uint32(s.profile.state.description.Config.ScanBatchSize), uint32(MaxFanoutDueScanItems))
	due, err := layout.ScanFanoutDue(ctx, bucket, limit)
	if err != nil {
		return nil, nil, err
	}
	return layout, due, nil
}

// readSweepCandidate 业务作用：只在当前开放根下重读同一物理分片，封闭已消失或正在退出的候选。
// 参数说明：
// - ctx：本轮剩余的共同期限。
// - layout：监视器的私有布局。
// - candidate：原桶索引得到的物理坐标。
// 返回：当前根与分片。根已退出或分片消失时分片为空，来源读取失败时交付错误。
func readSweepCandidate(ctx context.Context, layout *Layout, candidate FanoutDueEntry) (*FanoutRootRecord, *FanoutShardRecord, error) {
	root, err := layout.ReadFanoutRoot(ctx, candidate.FanoutID)
	if err != nil {
		return nil, nil, err
	}
	if root == nil || (root.description.State != FanoutRootCommitted && root.description.State != FanoutRootWaitingChildren) {
		return nil, nil, nil
	}
	shard, err := layout.ReadFanoutShard(ctx, candidate.FanoutID, candidate.Seq)
	return root, shard, err
}

// sweepReceipt 业务作用：从实际到期坐标复验当前分配，旧扫描不能覆盖新的截止或已结束责任。
// 参数说明：
// - ctx：本轮剩余同一预算。
// - layout：当前 monitor 的私有布局。
// - candidate：同桶回执扫描候选。
// - result：本轮已经确认的动作计数。
// 返回：当前候选已处理、合法陈旧或确定失败。真正耗尽后才提交原根失败策略。
func (s *fanoutMonitorState) sweepReceipt(ctx context.Context, layout *Layout, candidate FanoutDueEntry, result *FanoutReceiptSweepResult) error {
	root, shard, err := readSweepCandidate(ctx, layout, candidate)
	if err != nil {
		return err
	}
	if shard == nil || shard.description.State != StateAwaitingReceipt || shard.description.ReceiptDeadlineAt != candidate.DueAt {
		result.Stale++
		return nil
	}
	request, err := s.profile.NewFanoutReceiptRetryRequest(root, shard)
	if err != nil {
		return err
	}
	retried, retryErr := s.receipts.Retry(ctx, request)
	if retried == nil {
		return retryErr
	}
	value, err := retried.Description()
	if err != nil {
		return err
	}
	switch value.Code {
	case "OK":
		result.Retried++
	case "NOT_DUE", "STALE", "STALE_ASSIGNMENT", "STALE_OBSERVATION", "ROOT_CLOSED":
		result.Stale++
		return nil
	case "RETRY_EXHAUSTED":
		return s.resolveExhaustedReceipt(ctx, layout, root, shard, request, result)
	}
	return retryErr
}

// resolveExhaustedReceipt 业务作用：对照根策略记录当前不可用证据并收敛回执耗尽的物理片。
// 参数说明：
// - ctx：本轮尚未消耗的共同预算。
// - layout：本实例的原布局，用于重读已建立的新分配。
// - root：刚观察到的开放根和冻结策略。
// - shard：当前未接收的已耗尽分片。
// - receipt：对应原计数、消息与截止的同来源请求。
// - result：仅累计已确认的动作。
// 返回：当前分片确定结局或首个失败；新的分配建立后使用实际持久代次投递。
func (s *fanoutMonitorState) resolveExhaustedReceipt(ctx context.Context, layout *Layout, root *FanoutRootRecord, shard *FanoutShardRecord, receipt *FanoutReceiptRetryRequest, result *FanoutReceiptSweepResult) error {
	p, policy := s.profile, root.description.FailurePolicy
	if policy == FanoutStrictSnapshot {
		return nil
	}
	// 失联证据只对应当前根、目标启动和已核对心跳，随后的跨槽动作仍由当前桶重新裁决。
	if _, err := p.RecordFanoutEvidence(ctx, root, shard); err != nil {
		return err
	}
	if policy == FanoutBestEffort {
		if _, err := p.SkipFanoutReceipt(ctx, receipt); err != nil {
			if err == ErrFanoutSkipStale {
				result.Stale++
				return nil
			}
			return err
		}
		result.Skipped++
		return nil
	}
	snapshot, err := s.compatibleSweepSnapshot(ctx, root)
	if err == ErrHandlerNotFound {
		// 没有原 Worker 合同的节点仍可处理同桶其它回执，当前分派留给有相应合同的协调者。
		return nil
	}
	if err != nil {
		return err
	}
	request, err := p.NewFanoutReceiptFailureRequest(root, receipt, snapshot)
	if err != nil {
		return err
	}
	moved, stale, err := s.publishSweepAssignment(ctx, layout, root, request)
	if stale {
		result.Stale++
	}
	if moved.AwaitingCapability {
		result.AwaitingCapability++
	} else if moved.RedisNow > 0 {
		result.Reassigned++
	}
	return err
}

// resolveSweepWorker 业务作用：确定当前节点是否持有该物理分片的 Worker 声明，区分缺席与目录异常。
// 参数说明：
// - worker：当前持久根或分片提供的 Worker 名称。
// 返回：已有声明或确定缺席。普通角色节点可在没有 Worker 目录时驱动不依赖声明的动作。
func (s *fanoutMonitorState) resolveSweepWorker(worker string) (HandlerBinding, error) {
	if s.catalog == nil {
		return HandlerBinding{}, ErrHandlerNotFound
	}
	return s.catalog.Resolve(worker)
}

// compatibleSweepSnapshot 业务作用：沿当前根冻结 Worker 合同读取原登记的候选，避免使用其它 Worker 的能力。
// 参数说明：
// - ctx：本轮实际剩余期限。
// - root：当前开放根和原业务协议。
// 返回：本实例完整兼容快照；本地缺席与错误的登记或存储事实返回各自固定错误。
func (s *fanoutMonitorState) compatibleSweepSnapshot(ctx context.Context, root *FanoutRootRecord) (*ClusterSnapshot, error) {
	binding, err := s.resolveSweepWorker(root.description.WorkerName)
	if err != nil {
		return nil, err
	}
	d := binding.Declaration.state
	current := root.description
	// 同名 Worker 可能已经换代；不同合同的登记结果不能用来决定本根的分派。
	if d.description.ContractRevision != current.ContractRevision || d.description.SchemaID != current.SchemaID ||
		!slices.Contains(d.definition.description.Codecs, current.WireCodec) {
		return nil, ErrHandlerNotFound
	}
	return s.profile.ReadFanoutSnapshot(ctx, binding.Declaration, current.WireCodec)
}

// publishSweepAssignment 业务作用：提交当前可验证改派，并只为刚建立的持久代次补齐投递。
// 参数说明：
// - ctx：同轮改派、读取与投递的总预算。
// - layout：同实例的冻结布局。
// - root：原物理批次和当前开放根。
// - request：具有原截止和兼容快照证明的私有改派请求。
// 返回：已知改派结果、确定陈旧标记及错误。结果确定而后继投递失败时保留两者。
func (s *fanoutMonitorState) publishSweepAssignment(ctx context.Context, layout *Layout, root *FanoutRootRecord, request *FanoutReassignmentRequest) (FanoutReassignmentResult, bool, error) {
	p := s.profile
	moved, err := p.ReassignFanoutShard(ctx, request)
	if err != nil {
		switch err {
		case ErrFanoutReassignmentStale, ErrFanoutAcceptTargetStale, ErrFanoutAcceptTargetInactive, ErrFanoutReassignmentExpired:
			return moved, true, nil
		}
		return moved, false, err
	}
	if moved.AwaitingCapability {
		return moved, false, nil
	}
	current, err := layout.ReadFanoutShard(ctx, request.description.FanoutID, request.description.Seq)
	if err != nil {
		return moved, false, err
	}
	if current == nil || current.description.AssignmentEpoch != moved.AssignmentEpoch || current.description.State != StateAwaitingReceipt {
		return moved, true, nil
	}
	// 只投递该次已经建立的物理代次。结果不明时保留其收件责任，不凭旧观察再次创建消息。
	_, err = p.DeliverReassignedFanoutShard(ctx, root, current)
	return moved, false, err
}
