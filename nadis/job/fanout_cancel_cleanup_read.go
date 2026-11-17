package job

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"
)

var (
	ErrFanoutCancelCleanupRead     = errors.New("nadis/job: cancellation cleanup observation unavailable")
	ErrFanoutCancelCleanupRejected = errors.New("nadis/job: cancellation cleanup observation refused")
)

// ReadFanoutCancelCleanup 业务作用：沿原取消责任链只读复验当前完整持久标记，保存固定保留期与当前桶时刻，不授予删除权。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖全量规划、实际I/O、解释、defer及日志。
// - request：同私有来源及完整配置、由真实完整对账确认冻结的清理请求。
// 返回：完整当前证据或仅Code的确定拒绝；读取异常不产生持久Unknown，不重放标记、获取新的普通根证明、推进游标、重设到期或清除旧未知。
func (p *RuntimeProfile) ReadFanoutCancelCleanup(ctx context.Context, request *FanoutCancelCleanupRequest) (proof *FanoutCancelCleanupProof, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	// 清理观察仍受原来源和全部参数约束，公开描述或另一个来源的标记不能替代原私有责任链。
	if request == nil || request.state == nil || request.state.reconciled == nil ||
		request.state.reconciled.keyspace != s.layout.keyspace || request.state.reconciled.config != s.description.Config {
		return nil, ErrFanoutCancelCleanupRequest
	}
	r := request.state
	if err = layoutCallContext(ctx); err != nil {
		s.observeFanoutCleanupRead(nil, err)
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCleanupRead(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			proof, err = nil, ErrFanoutCancelCleanupRead
		}
		s.observeFanoutCleanupRead(proof, err)
	}()
	// 原全物理证明可能很大，真实额度必须先于编码取得；PEEK计划不能调用具有发布分支的Go入口。
	keys, args, script, planErr := s.fanoutCancelCleanupReadPlan(r)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutCancelCleanupRequest
	}
	s.recoverFanoutCleanupReadCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 只能借已有运行合同；缺席或不匹配时拒绝，不能由只读观察创建或覆盖合同。
	marker, markerErr := s.layout.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if markerErr != nil {
		completed = true
		if markerErr == redis.Nil {
			return nil, ErrLayoutUnconfirmed
		}
		return nil, ErrFanoutCancelCleanupRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 仅发送PEEK且不接受NEED_ROOT_PROOF进入下一阶段，任何缺席或部分标记都不能在本入口被补写。
	raw, commandErr := s.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if ctx.Err() != nil {
		err = ErrLayoutContext
	} else if commandErr != nil {
		err = ErrFanoutCancelCleanupRead
	} else {
		proof, err = parseFanoutCancelCleanupRead(raw, r)
	}
	completed = true
	return proof, err
}

// fanoutCancelCleanupReadPlan 业务作用：选择原具体取消域的严格只读计划，保持全部原物理、缺席、批次及最终历史门禁。
// 参数说明：
// - r：保留真实完整标记及唯一原私有取消链的清理请求。
// 返回：原严格PEEK的键、参数和脚本；来源混合、计划失败或非PEEK拒绝，不取得新的证明窗口。
func (s *runtimeProfileState) fanoutCancelCleanupReadPlan(r *fanoutCancelCleanupRequestState) ([]string, []any, string, error) {
	if fanoutCancelCleanupBeginning(r.reconciled) == nil {
		return nil, nil, "", ErrFanoutCancelCleanupRequest
	}
	var keys []string
	var args []any
	var script string
	var err error
	switch {
	case r.reconciled.physical != nil:
		keys, args, err = s.fanoutCancelReconciliationPlan(r.reconciled)
		script = markFanoutCancelReconciledScript
	case r.reconciled.creating != nil:
		keys, args, err = s.creatingCancelReconciliationPlan(r.reconciled)
		script = markCreatingCancelReconciledScript
	case r.reconciled.absent != nil:
		keys, args, err = s.absentCreationCancelReconciliationPlan(r.reconciled)
		script = markAbsentCreationCancelReconciledScript
	}
	if err != nil || len(args) < 14 || args[len(args)-14] != "PEEK" || len(keys) != 7+int(r.description.ShardTotal) {
		return nil, nil, "", ErrFanoutCancelCleanupRequest
	}
	return keys, args, script, nil
}

// parseFanoutCancelCleanupRead 业务作用：整体比对当前完整标记与冻结确认，另一份自洽标记也不能替换已知历史。
// 参数说明：
// - raw：一次实际PEEK的完整回执，不调用任意对象方法。
// - r：原清理请求及完整已知确认。
// 返回：同一完整历史的当前观察；固定拒绝只带Code，畸形、时刻回退或完整确认变化整体读取失败。不把到期观察变成删除权。
func parseFanoutCancelCleanupRead(raw any, r *fanoutCancelCleanupRequestState) (*FanoutCancelCleanupProof, error) {
	if fields, ok := raw.([]any); ok && len(fields) == 1 && fields[0] == "NEED_ROOT_PROOF" {
		return &FanoutCancelCleanupProof{description: &FanoutCancelCleanupProofDescription{Code: FanoutCancelReconciliationIncomplete}}, ErrFanoutCancelCleanupRejected
	}
	current, err := parseFanoutCancelReconciliationReply(raw, r.reconciled, nil, 0)
	if err != nil {
		if err == ErrFanoutCancelReconciliationRejected && current != nil && current.description != nil {
			return &FanoutCancelCleanupProof{description: &FanoutCancelCleanupProofDescription{Code: current.description.Code}}, ErrFanoutCancelCleanupRejected
		}
		return nil, ErrFanoutCancelCleanupRead
	}
	ack, expected := *current.description, r.description.Confirmation
	if ack.RedisNow < expected.RedisNow {
		return nil, ErrFanoutCancelCleanupRead
	}
	// 原OK与当前ADOPTED的角色不同，只有这两个字段可以变化，首次事实及完整摘要必须逐项相等。
	expected.Code, expected.RedisNow = FanoutCancelReconciliationAdopted, ack.RedisNow
	if ack != expected {
		return nil, ErrFanoutCancelCleanupRead
	}
	return &FanoutCancelCleanupProof{
		description: &FanoutCancelCleanupProofDescription{
			Code:                FanoutCancelReconciliationAdopted,
			RequestIntentDigest: r.description.IntentDigest,
			Confirmation:        ack,
			RetentionElapsed:    ack.RedisNow >= ack.ExpireAt,
		},
		request: r,
	}, nil
}
