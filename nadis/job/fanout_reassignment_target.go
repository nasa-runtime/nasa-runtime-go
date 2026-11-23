package job

import (
	"context"
	"strconv"
)

// FanoutReassignmentTargetDescription 记录单次当前登记观察；ValidUntil 是原 registry 时钟下的排他截止。
type FanoutReassignmentTargetDescription struct {
	Member      ExecutorMember
	RedisNow    int64
	ValidUntil  int64
	HeartbeatAt int64
}

// VerifyFanoutReassignmentTarget 业务作用：重新确认冻结改派目标仍是当前唯一活跃兼容节点，交付原登记的有限窗口。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖布局确认、当前 registry 读取和回执解释。
// - request：本运行实例从能力等待、当前失败或容量观察及兼容快照形成的私有改派请求。
// 返回：当前同一目标及最早有效截止，容量迁移同时要求原启动仍可用；拒绝时保留原分配。
func (p *RuntimeProfile) VerifyFanoutReassignmentTarget(ctx context.Context, request *FanoutReassignmentRequest) (result FanoutReassignmentTargetDescription, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.profile != s || request.declaration == nil {
		return result, ErrFanoutReassignmentInput
	}
	if request.description.Target.NodeIdentity == "" {
		return result, ErrFanoutReassignmentNoTarget
	}
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutSnapshot(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutReassignmentTargetDescription{}, ErrFanoutAcceptTargetVerification
		}
	}()
	// 复验只接受已有布局和运行声明，目标缺席时不得建立新的登记或更改候选。
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutAcceptTargetVerification
		}
		return result, err
	}
	result, err = s.verifyFanoutReassignmentTarget(ctx, request)
	completed = true
	return result, err
}

// verifyFanoutReassignmentTarget 业务作用：在已持有来源额度和布局事实时，使用共同的当前登记回执校验原目标。
// 参数说明：
// - ctx：原调用的存活总期限。
// - request：已核对私有来源的冻结改派意图。
// 返回：本次同一活跃目标和最早截止。容量迁移的期限同时受原节点约束；任一所需登记被替换或失效时拒绝，无任何写入。
func (s *runtimeProfileState) verifyFanoutReassignmentTarget(ctx context.Context, request *FanoutReassignmentRequest) (FanoutReassignmentTargetDescription, error) {
	var empty FanoutReassignmentTargetDescription
	plan, err := s.fanoutSnapshotPlan(&ExecutorDeclaration{state: request.declaration}, request.root.WireCodec)
	if err != nil {
		return empty, ErrFanoutReassignmentInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	target := request.description.Target
	executor, err := k.Executor(target.ExecutorID)
	if err != nil {
		return empty, ErrFanoutReassignmentInput
	}
	keys := append(append([]string(nil), plan.keys...), executor, request.declaration.keys[5])
	args := append(append([]any(nil), plan.args...), target.NodeIdentity, target.ExecutorID, target.StartupID, target.ApplicationName,
		strconv.FormatInt(target.HeartbeatRevision, 10), "", "", "REASSIGN_TARGET")
	previous := request.description.Observed
	switch request.description.Arguments[9] {
	case "CAPACITY_TARGET_LOST":
		// 容量失联要求同一次完整快照确认旧稳定节点仍缺席，防止复活节点被过期裁决撤换。
		args[13] = "REASSIGN_TARGET_LOST"
		args = append(args, previous.TargetNodeIdentity)
	case "CAPACITY":
		// 旧进程已经离开兼容快照时，应由根失败策略裁决，不能保留规划时的在线证据继续迁移。
		args[13] = "REASSIGN_CAPACITY"
		args = append(args, previous.TargetNodeIdentity, previous.TargetStartupID,
			strconv.FormatInt(previous.TargetHeartbeatRevision, 10))
	}
	if err := layoutCallContext(ctx); err != nil {
		return empty, err
	}
	// 单个 registry 时刻同时核对整个兼容集合和该目标，避免用上一次活跃记录替代当前资格。
	raw, commandErr := s.layout.source.client.Eval(ctx, verifyFanoutAcceptTargetScript, keys, args...).Result()
	if ctx.Err() != nil {
		return empty, ErrLayoutContext
	}
	if commandErr != nil {
		return empty, ErrFanoutAcceptTargetVerification
	}
	evidence, err := parseFanoutTargetEvidence(raw, target)
	if err != nil {
		return empty, err
	}
	if evidence.RedisNow < request.description.SelectedAt {
		return empty, ErrFanoutSnapshotClock
	}
	return FanoutReassignmentTargetDescription{
		Member:      evidence.Member,
		RedisNow:    evidence.RedisNow,
		ValidUntil:  evidence.ValidUntil,
		HeartbeatAt: evidence.HeartbeatAt,
	}, nil
}

// verifyFanoutReassignmentWait 业务作用：在无替代或配额耗尽时，重新确认同一 Worker 仍缺少本次动作可用的候选。
// 参数说明：
// - ctx：已持有本次来源额度的原调用总期限。
// - request：从开放根、Ready 或回执耗尽观察与兼容快照冻结的私有等待意图。
// 返回：用于同槽重查的权威时刻；出现可替代节点或登记/时钟不一致时拒绝旧观察。
func (s *runtimeProfileState) verifyFanoutReassignmentWait(ctx context.Context, request *FanoutReassignmentRequest) (FanoutReassignmentTargetDescription, error) {
	var empty FanoutReassignmentTargetDescription
	mode := request.description.Arguments[9]
	if (request.readyObservation == nil && request.receiptObservation == nil) ||
		(mode != "CAPACITY_TARGET_LOST" && mode != "FAILURE") {
		return empty, ErrFanoutReassignmentInput
	}
	plan, err := s.fanoutSnapshotPlan(&ExecutorDeclaration{state: request.declaration}, request.root.WireCodec)
	if err != nil {
		return empty, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return empty, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, fanoutSnapshotScript, plan.keys, plan.args...).Result()
	if commandErr != nil {
		return empty, ErrFanoutReassignmentVerification
	}
	snapshot, err := parseClusterSnapshot(raw, plan)
	if err != nil {
		return empty, err
	}
	d := snapshot.state.description
	// 普通故障在额度尚余时只允许排除原稳定节点；容量失联则要求完整空集合。
	limitReached := mode == "FAILURE" && request.description.Observed.AssignmentCount >= s.description.Config.FanoutMaxAssignments
	if !limitReached {
		for _, member := range d.Members {
			if mode == "CAPACITY_TARGET_LOST" || member.NodeIdentity != request.description.Observed.TargetNodeIdentity {
				return empty, ErrFanoutAcceptTargetStale
			}
		}
	}
	if d.SelectedAt < request.description.SelectedAt {
		return empty, ErrFanoutSnapshotClock
	}
	// 没有选中成员提供租期，本次跨槽写入仍受原调用总期限和实际登记观察时刻共同约束。
	return FanoutReassignmentTargetDescription{
		RedisNow:   d.SelectedAt,
		ValidUntil: MaxPersistentInteger,
	}, nil
}
