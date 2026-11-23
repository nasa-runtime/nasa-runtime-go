package job

import (
	"errors"
	"log/slog"
	"strconv"
)

var (
	ErrFanoutReassignmentInput    = errors.New("nadis/job: fanout reassignment request rejected")
	ErrFanoutReassignmentNoTarget = errors.New("nadis/job: fanout reassignment has no newly eligible target")
)

type FanoutReassignmentRequestDescription struct {
	FanoutID            string
	Bucket              uint32
	Seq                 int64
	WorkerName          string
	Observed            FanoutCapabilityMember
	Target              ExecutorMember
	SelectedAt          int64
	NextAssignmentEpoch int64
	NextAssignmentCount int32
	Keys                [5]string
	Arguments           [11]string
}

type FanoutReassignmentRequest struct {
	profile            *runtimeProfileState
	root               FanoutRootRecordDescription
	declaration        *executorDeclarationState
	readyObservation   *fanoutReadyPromotionRequestState
	receiptObservation *fanoutReceiptRetryRequestState
	bucketObservedAt   int64
	description        FanoutReassignmentRequestDescription
}

// NewFanoutReassignmentRequest 业务作用：从原等待能力分片及相容执行器快照冻结一次失败改派，保持原执行身份和分配限制。
// 参数说明：
// - batch：同一运行实例读取的原能力轮询，须含原等待分片。
// - seq：本轮中的稳定物理序号。
// - compatible：同一私有布局、完整运行配置和原 Worker 合同的实际兼容快照。
// 返回：原五键十一参数与冻结候选。无新的存活证据或没有剩余换节点配额时可拒绝；无 Redis I/O，不创建下一代次或授予执行权。
func (p *RuntimeProfile) NewFanoutReassignmentRequest(batch *FanoutCapabilityBatch, seq int64, compatible *ClusterSnapshot) (*FanoutReassignmentRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if batch == nil || batch.profile != s || batch.root.FailurePolicy != FanoutReassignOnFailure || batch.description.RedisNow <= 0 {
		return nil, ErrFanoutReassignmentInput
	}
	snapshot := s.compatibleReassignmentSnapshot(batch.root, compatible)
	if snapshot == nil {
		return nil, ErrFanoutReassignmentInput
	}
	var current FanoutCapabilityMember
	for _, candidate := range batch.description.Members {
		if candidate.Seq == seq {
			current = candidate
			break
		}
	}
	if current.AssignmentCount <= 0 || current.AssignmentEpoch >= MaxPersistentInteger {
		return nil, ErrFanoutReassignmentInput
	}
	target, nextCount, ok := chooseFanoutReassignmentTarget(current, snapshot.description.Members, s.description.Config.FanoutMaxAssignments)
	if !ok {
		return nil, ErrFanoutReassignmentNoTarget
	}
	return s.freezeFanoutReassignment(batch.root, batch.description.RedisNow, snapshot, current, target, nextCount)
}

// NewFanoutCapacityReassignmentRequest 业务作用：为已达普通容量路由阈值的当前分片选择其它兼容活跃节点，并冻结独立容量改派。
// 参数说明：
// - root：同一私有来源的开放根，策略为 REASSIGN_ON_FAILURE 或 BEST_EFFORT，提供冻结 Worker 合同。
// - ready：监视器用于判定 CAPACITY_EXHAUSTED 的原 Ready 观察。
// - compatible：原 Worker 合同的兼容快照，须同时见到原目标的当前进程和其它可用节点。
// 返回：容量改派请求或无候选等确定拒绝，原故障分配计数保持；实际提交再复验容量、分配与两端登记。
func (p *RuntimeProfile) NewFanoutCapacityReassignmentRequest(root *FanoutRootRecord, ready *FanoutReadyPromotionRequest, compatible *ClusterSnapshot) (*FanoutReassignmentRequest, error) {
	return p.newFanoutReadyReassignmentRequest(root, ready, compatible, "CAPACITY")
}

// NewFanoutCapacityTargetLostRequest 业务作用：为容量等待后确实离开兼容集的原目标安排故障改派，达到故障上限时仅允许一次持久退出。
// 参数说明：
// - root：同一布局的开放根及冻结失败策略。
// - ready：当前容量耗尽对应的原 Ready 观察。
// - compatible：已核对原 Worker 合同且确认原稳定节点缺席的兼容快照。
// 返回：冻结目标失联裁决；存在替代时携带候选，空兼容集形成原地等待意图。来源不符或原节点仍兼容时拒绝。
func (p *RuntimeProfile) NewFanoutCapacityTargetLostRequest(root *FanoutRootRecord, ready *FanoutReadyPromotionRequest, compatible *ClusterSnapshot) (*FanoutReassignmentRequest, error) {
	return p.newFanoutReadyReassignmentRequest(root, ready, compatible, "CAPACITY_TARGET_LOST")
}

// NewFanoutReadyFailureRequest 业务作用：在监视器确认普通 Ready 唤醒耗尽后的启动失败时，冻结原分片的故障改派或能力等待。
// 参数说明：
// - root：采用故障改派策略的原开放根。
// - ready：确认普通 WAKEUP_EXHAUSTED 的现有观察。
// - compatible：该 Worker 的完整兼容快照，用于选择其它稳定节点。
// 返回：冻结一次启动失败裁决；存在容量证据、观察已过期或状态已推进时由持久提交拒绝。
func (p *RuntimeProfile) NewFanoutReadyFailureRequest(root *FanoutRootRecord, ready *FanoutReadyPromotionRequest, compatible *ClusterSnapshot) (*FanoutReassignmentRequest, error) {
	return p.newFanoutReadyReassignmentRequest(root, ready, compatible, "FAILURE")
}

// NewFanoutReceiptFailureRequest 业务作用：在监视器确认原收件重发耗尽后，冻结旧收件撤销及原分片的故障改派或能力等待。
// 参数说明：
// - root：与回执观察同来源且采用故障改派策略的开放根。
// - receipt：当前 RETRY_EXHAUSTED 对应的原回执观察。
// - compatible：原 Worker 完整兼容快照，用于选择其它稳定节点。
// 返回：冻结的故障裁决请求；观察、来源或策略不成立时拒绝，持久提交仍须复验消息、截止和计数。
func (p *RuntimeProfile) NewFanoutReceiptFailureRequest(root *FanoutRootRecord, receipt *FanoutReceiptRetryRequest, compatible *ClusterSnapshot) (*FanoutReassignmentRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.description == nil || root.keyspace != s.layout.keyspace || receipt == nil || receipt.state == nil ||
		receipt.state.keyspace != s.layout.keyspace || receipt.state.config != s.description.Config {
		return nil, ErrFanoutReassignmentInput
	}
	r, d := *root.description, receipt.state.description
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) ||
		r.FailurePolicy != FanoutReassignOnFailure || d.FailurePolicy != r.FailurePolicy ||
		r.FanoutID != d.FanoutID || r.RootRunID != d.RootRunID || r.RootAttempt != d.RootAttempt ||
		r.RootJobName != d.RootJobName || r.RootScheduleShard != d.RootScheduleShard ||
		r.WorkerName != d.WorkerName || r.ContractRevision != d.ContractRevision || r.SchemaID != d.SchemaID ||
		r.WireCodec != d.WireCodec || r.Bucket != d.Bucket || r.ShardTotal != d.ShardTotal ||
		d.ReceiptMaxRetries != r.ReceiptMaxRetries || d.ReceiptTimeoutMillis != r.ReceiptTimeoutMillis ||
		d.AssignmentEpoch < 0 || d.AssignmentEpoch >= MaxPersistentInteger || d.AssignmentCount < 1 ||
		d.ReceiptRetryCount != d.ReceiptMaxRetries || d.ReceiptDeadlineAt <= 0 || receipt.state.targetHeartbeatRevision <= 0 {
		return nil, ErrFanoutReassignmentInput
	}
	snapshot := s.compatibleReassignmentSnapshot(r, compatible)
	if snapshot == nil {
		return nil, ErrFanoutReassignmentInput
	}
	current := FanoutCapabilityMember{
		Seq:                     d.Seq,
		TargetNodeIdentity:      d.TargetNodeIdentity,
		TargetStartupID:         d.TargetStartupID,
		TargetHeartbeatRevision: receipt.state.targetHeartbeatRevision,
		InboxMessageID:          d.InboxMessageID,
		AssignmentEpoch:         d.AssignmentEpoch,
		AssignmentCount:         d.AssignmentCount,
	}
	var target ExecutorMember
	nextCount := current.AssignmentCount
	if nextCount < s.description.Config.FanoutMaxAssignments {
		for _, member := range snapshot.description.Members {
			if member.NodeIdentity != current.TargetNodeIdentity {
				target = member
				nextCount++
				break
			}
		}
	}
	request, err := s.freezeFanoutReassignment(r, d.ReceiptDeadlineAt, snapshot, current, target, nextCount)
	if err != nil {
		return nil, err
	}
	request.receiptObservation = receipt.state
	if target.NodeIdentity == "" {
		request.description.NextAssignmentEpoch = current.AssignmentEpoch
	}
	return request, nil
}

// newFanoutReadyReassignmentRequest 业务作用：冻结 Ready 耗尽动作共同的根和原分片，按普通失败与两个容量处置的各自条件选择候选。
// 参数说明：
// - root：开放根及原业务合同。
// - ready：同根的普通唤醒或容量耗尽观察。
// - compatible：同一完整运行配置下的实际兼容快照。
// - mode：监视器选择的普通故障、容量改派或容量目标失联动作。
// 返回：与当前目标资格和预算一致的请求；真实提交时仍重新验证。
func (p *RuntimeProfile) newFanoutReadyReassignmentRequest(root *FanoutRootRecord, ready *FanoutReadyPromotionRequest, compatible *ClusterSnapshot, mode string) (*FanoutReassignmentRequest, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.description == nil || root.keyspace != s.layout.keyspace || ready == nil || ready.state == nil ||
		ready.state.keyspace != s.layout.keyspace || ready.state.config != s.description.Config {
		return nil, ErrFanoutReassignmentInput
	}
	r, d := *root.description, ready.state.description
	policyAllowed := r.FailurePolicy == FanoutReassignOnFailure || (mode == "CAPACITY" && r.FailurePolicy == FanoutBestEffort)
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) ||
		!policyAllowed || d.FailurePolicy != r.FailurePolicy ||
		r.FanoutID != d.FanoutID || r.RootRunID != d.RootRunID || r.RootAttempt != d.RootAttempt ||
		r.RootJobName != d.RootJobName || r.RootScheduleShard != d.RootScheduleShard ||
		r.WorkerName != d.WorkerName || r.ContractRevision != d.ContractRevision ||
		r.SchemaID != d.SchemaID || r.WireCodec != d.WireCodec || r.Bucket != d.Bucket || r.ShardTotal != d.ShardTotal ||
		d.AssignmentEpoch < 0 || d.AssignmentEpoch >= MaxPersistentInteger || d.AssignmentCount < 1 ||
		d.ReadyWakeupCount < d.ReadyMaxWakeups || d.StartVisibleAt <= 0 {
		return nil, ErrFanoutReassignmentInput
	}
	snapshot := s.compatibleReassignmentSnapshot(r, compatible)
	if snapshot == nil {
		return nil, ErrFanoutReassignmentInput
	}
	limit := s.description.Config.FanoutMaxAssignments
	if mode == "CAPACITY" && limit <= 1 {
		return nil, ErrFanoutReassignmentCapacityExhausted
	}
	var target ExecutorMember
	currentFound, currentAvailable := false, false
	for _, member := range snapshot.description.Members {
		if member.NodeIdentity == d.TargetNodeIdentity {
			currentFound = true
			currentAvailable = member.StartupID == d.TargetStartupID && member.HeartbeatRevision >= d.TargetHeartbeatRevision
		} else if target.NodeIdentity == "" {
			target = member
		}
	}
	// 容量处置分别要求原进程仍活跃或原稳定节点确实缺席；普通启动失败沿独立次数封闭候选。
	if (mode == "CAPACITY_TARGET_LOST" && currentFound) ||
		(mode == "CAPACITY" && (!currentAvailable || target.NodeIdentity == "")) {
		return nil, ErrFanoutReassignmentNoTarget
	}
	if mode == "FAILURE" && d.AssignmentCount >= limit {
		target = ExecutorMember{}
	}
	current := FanoutCapabilityMember{
		Seq:                     d.Seq,
		TargetNodeIdentity:      d.TargetNodeIdentity,
		TargetStartupID:         d.TargetStartupID,
		TargetHeartbeatRevision: d.TargetHeartbeatRevision,
		InboxMessageID:          d.InboxMessageID,
		AssignmentEpoch:         d.AssignmentEpoch,
		AssignmentCount:         d.AssignmentCount,
	}
	nextCount := current.AssignmentCount
	if mode != "CAPACITY" && target.NodeIdentity != "" && nextCount < limit {
		nextCount++
	}
	request, err := s.freezeFanoutReassignment(r, d.StartVisibleAt, snapshot, current, target, nextCount)
	if err != nil {
		return nil, err
	}
	request.readyObservation = ready.state
	request.description.Arguments[9] = mode
	if target.NodeIdentity == "" {
		request.description.NextAssignmentEpoch = current.AssignmentEpoch
	}
	return request, nil
}

// compatibleReassignmentSnapshot 业务作用：确保改派候选来自原根的同一来源、配置与 Worker 合同。
// 参数说明：
// - root：持久根冻结的精确合同。
// - compatible：用于选择本次目标的原登记快照。
// 返回：合法私有快照，来源或合同不一致返回 nil，不改变登记或分片。
func (s *runtimeProfileState) compatibleReassignmentSnapshot(root FanoutRootRecordDescription, compatible *ClusterSnapshot) *clusterSnapshotState {
	if compatible == nil || compatible.state == nil {
		return nil
	}
	snapshot := compatible.state
	if snapshot.keyspace != s.layout.keyspace || snapshot.config != s.description.Config || snapshot.declaration == nil ||
		snapshot.description.SelectedAt <= 0 || snapshot.codec != root.WireCodec {
		return nil
	}
	d := snapshot.declaration.description
	if !d.FanoutCapable || d.WorkerName != root.WorkerName || d.ContractRevision != root.ContractRevision || d.SchemaID != root.SchemaID {
		return nil
	}
	return snapshot
}

// chooseFanoutReassignmentTarget 业务作用：优先选择不同的兼容节点；没有可换节点时，原节点只凭新存活事实接续。
// 参数说明：
// - current：原等待分片的目标、启动身份、心跳观察及换节点计数。
// - members：经过原子选择、按稳定节点排序的兼容成员。
// - limit：运行配置规定的换节点配额。
// 返回：选中的稳定目标及新计数。原节点无前进证据或没有合法目标时返回 false。
func chooseFanoutReassignmentTarget(current FanoutCapabilityMember, members []ExecutorMember, limit int32) (ExecutorMember, int32, bool) {
	var revived ExecutorMember
	for _, member := range members {
		if member.NodeIdentity != current.TargetNodeIdentity {
			if current.AssignmentCount < limit {
				return member, current.AssignmentCount + 1, true
			}
		} else if member.StartupID != current.TargetStartupID || member.HeartbeatRevision > current.TargetHeartbeatRevision {
			// 相同启动且心跳未前进时，继续写相同节点会反复改变代次而没有新的可用证据。
			revived = member
		}
	}
	return revived, current.AssignmentCount, revived.NodeIdentity != ""
}

// freezeFanoutReassignment 业务作用：派生同桶旧收件坐标和稳定分片协议参数，避免宿主替换目标、模式或地址。
// 参数说明：
// - root：原根及冻结 Worker 合同。
// - observedAt：原桶观察时刻或本次容量裁决的可见时刻下界。
// - snapshot：真实选取该成员的兼容性观察。
// - current：原未持权的能力等待或容量耗尽分片。
// - target：从原兼容快照选出的确定目标。
// - nextCount：按换节点限制计算的新计数。
// 返回：完整冻结请求或定位错误，不改旧消息、索引、assignment 或兼容成员登记。
func (s *runtimeProfileState) freezeFanoutReassignment(root FanoutRootRecordDescription, observedAt int64, snapshot *clusterSnapshotState, current FanoutCapabilityMember, target ExecutorMember, nextCount int32) (*FanoutReassignmentRequest, error) {
	k := &Keyspace{state: s.layout.keyspace}
	indexes, err := k.Fanout(root.Bucket)
	if err != nil {
		return nil, ErrFanoutReassignmentInput
	}
	shard, err := k.FanoutShard(root.FanoutID, current.Seq)
	if err != nil {
		return nil, ErrFanoutReassignmentInput
	}
	inbox, err := k.FanoutInbox(root.FanoutID, current.TargetNodeIdentity)
	if err != nil {
		return nil, ErrFanoutReassignmentInput
	}
	return &FanoutReassignmentRequest{
		profile:          s,
		root:             root,
		declaration:      snapshot.declaration,
		bucketObservedAt: observedAt,
		description: FanoutReassignmentRequestDescription{
			FanoutID:            root.FanoutID,
			Bucket:              root.Bucket,
			Seq:                 current.Seq,
			WorkerName:          root.WorkerName,
			Observed:            current,
			Target:              target,
			SelectedAt:          snapshot.description.SelectedAt,
			NextAssignmentEpoch: current.AssignmentEpoch + 1,
			NextAssignmentCount: nextCount,
			Keys: [5]string{
				shard,
				indexes.Receipts,
				indexes.Ready,
				indexes.Leases,
				inbox,
			},
			Arguments: [11]string{
				root.FanoutID,
				strconv.FormatInt(current.Seq, 10),
				current.TargetNodeIdentity,
				strconv.FormatInt(current.AssignmentEpoch, 10),
				target.NodeIdentity,
				target.StartupID,
				strconv.FormatInt(target.HeartbeatRevision, 10),
				fanoutInboxGroup,
				strconv.FormatInt(int64(s.description.Config.FanoutMaxAssignments), 10),
				"FAILURE",
				strconv.FormatInt(s.description.Config.FanoutCapacityWaitMillis, 10),
			},
		},
	}, nil
}

// Description 业务作用：交付有界改派意图与旧、新定位副本，用于检查下一代次和原索引范围。
// 参数说明: 无。
// 返回：已冻结的完整结构，非法句柄拒绝。描述不证明候选仍可用或分片已改派。
func (r *FanoutReassignmentRequest) Description() (FanoutReassignmentRequestDescription, error) {
	if r == nil || r.profile == nil || r.declaration == nil || r.root.FanoutID != r.description.FanoutID {
		return FanoutReassignmentRequestDescription{}, ErrFanoutReassignmentInput
	}
	return r.description, nil
}

// String 业务作用：默认格式化时隐藏旧节点、新节点和持久键。
// 参数说明: 无。
// 返回：固定类型名称。
func (r FanoutReassignmentRequest) String() string {
	return "job.FanoutReassignmentRequest"
}

// GoString 业务作用：详细格式化仍不公开原重分配坐标。
// 参数说明: 无。
// 返回：固定类型名称。
func (r FanoutReassignmentRequest) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志避免隐式公开节点及 assignment 证据。
// 参数说明: 无。
// 返回：固定日志属性。
func (r FanoutReassignmentRequest) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
