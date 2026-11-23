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
// - request：本运行实例从真实能力等待或容量耗尽观察和兼容快照形成的私有改派请求。
// 返回：当前同一目标及最早有效截止，或固定只读拒绝。不续心跳、写入分配或授予新执行权。
func (p *RuntimeProfile) VerifyFanoutReassignmentTarget(ctx context.Context, request *FanoutReassignmentRequest) (result FanoutReassignmentTargetDescription, err error) {
	if p == nil || p.state == nil {
		return result, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.profile != s || request.declaration == nil {
		return result, ErrFanoutReassignmentInput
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
// 返回：本次同一活跃目标和最早截止。候选被替换或失效时拒绝，无任何写入。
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
	if request.description.Arguments[9] == "CAPACITY_TARGET_LOST" {
		// 容量失联要求同一次完整快照确认旧稳定节点仍缺席，防止复活节点被过期裁决撤换。
		args[13] = "REASSIGN_TARGET_LOST"
		args = append(args, request.description.Observed.TargetNodeIdentity)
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
