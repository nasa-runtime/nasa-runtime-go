package nasaga_runtime

import (
	"context"

	"nasa/natx"
)

// ParticipantResolveTarget 固定门禁中仍未知的原业务效果。Phase 是 execute 或 compensate，EffectID 是该阶段的身份。
type ParticipantResolveTarget struct {
	Phase    ParticipantPhase
	EffectID string
}

// Resolve 业务作用：接收已认证的 Poll 命令，以原步骤状态决定是否查询及查询方向。
// 参数说明：
// - ctx：当前命令的独立请求期限。
// - producer：传输认证后的协调端身份。
// - command：已复验身份和正文的查询命令。
// - traceparent：入口提供的可选原链路。
// 返回：事务提交或命令重复时确认；失败时保留原命令重投责任。
func (p *ParticipantExecutor) Resolve(ctx context.Context, producer string, command ParticipantCommand, traceparent string) (ParticipantDelivery, error) {
	return p.process(ctx, producer, command, traceparent, ParticipantResolve, "")
}

// resolveLocked 业务作用：从当前步骤锁取得唯一的未知查询目标，或重放已持久确认的结果。
// 参数说明：
// - ctx：已占用命令 Inbox 的同源事务。
// - conn：在提交前持续持有原步骤锁的连接。
// - command：已认证的查询命令与可选管理恢复操作。
// - resolve：冻结步骤对原目标进行查询的业务函数。
// 返回：确定事实、仍未知或已冻结的裁决。未知保留原目标，失败撤销本次事务责任。
func (p *ParticipantExecutor) resolveLocked(ctx context.Context, conn natx.DBTX, command ParticipantCommand, resolve ParticipantResolveFunc) (ParticipantResultOutcome, error) {
	identity := command.Identity()
	executeEffect := participantPhaseEffect(identity.SagaID, identity.Definition.Version, identity.Step, ParticipantExecute).String()
	row, err := p.gate.lockParticipantGate(ctx, conn, identity, executeEffect)
	if err != nil {
		return ParticipantResultOutcome{}, err
	}
	violation := ParticipantResultOutcome{
		Status:     ParticipantHalted,
		ReasonCode: "resolution_contract_violation",
	}
	if !row.found {
		// 原步骤不存在就冻结断裂的命令链，禁止业务凭空查询另一笔效果。
		err := confirmParticipantGateWrite(ctx, conn, p.gate.insertHaltedResolution, identity.SagaID,
			identity.Step, identity.Definition.TenantID, identity.Definition.Workflow, int64(identity.Definition.Version),
			identity.DefinitionDigest, executeEffect, identity.EffectID)
		return violation, err
	}
	if row.resolutionID.Valid && row.resolutionID.String != identity.EffectID ||
		row.resolution != "NONE" && !row.resolutionID.Valid {
		return ParticipantResultOutcome{}, ErrParticipantExecutionContract
	}
	switch ParticipantResultStatus(row.forward) {
	case ParticipantSucceeded, ParticipantRejected, ParticipantUnknown, ParticipantHalted, participantGatePending, participantGateCancelled, "TIMED_OUT":
	default:
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	switch ParticipantResultStatus(row.compensation) {
	case ParticipantSucceeded, ParticipantUnknown, ParticipantHalted, participantGatePending, "NONE":
	default:
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	switch status := ParticipantResultStatus(row.resolution); status {
	case ParticipantSucceeded, ParticipantRejected:
		return ParticipantResultOutcome{Status: status}, nil
	case ParticipantHalted:
		// 普通重试沿用人工暂停；只有受信协调端携带管理操作才允许重新核对同一未知效果。
		if identity.RecoveryOperationID == "" {
			return ParticipantResultOutcome{Status: status}, nil
		}
	case participantGatePending, "NONE":
	default:
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	forward := ParticipantResultStatus(row.forward)
	if row.resolution == "NONE" && row.compensation == "NONE" && (forward == ParticipantSucceeded || forward == ParticipantRejected) {
		// 只有尚未开始补偿时，已有正向终态才可以直接封闭查证，无需产生新的外部调用。
		err := confirmParticipantGateWrite(ctx, conn, p.gate.recordResolution, forward, identity.EffectID, identity.SagaID, identity.Step)
		return ParticipantResultOutcome{Status: forward}, err
	}
	var target ParticipantResolveTarget
	switch {
	case row.compensation == string(ParticipantUnknown):
		effect := participantPhaseEffect(identity.SagaID, identity.Definition.Version, identity.Step, ParticipantCompensate).String()
		if !row.compensationID.Valid || row.compensationID.String != effect {
			// 持久补偿指向其它效果时不得发出查询。
			return ParticipantResultOutcome{}, ErrParticipantExecutionContract
		}
		target = ParticipantResolveTarget{
			Phase:    ParticipantCompensate,
			EffectID: effect,
		}
	case forward == ParticipantUnknown:
		target = ParticipantResolveTarget{
			Phase:    ParticipantExecute,
			EffectID: executeEffect,
		}
	default:
		// TIMED_OUT 只是传输事实，不能推断业务效果。缺少 UNKNOWN 时保留冻结供人工审计。
		if row.resolution == string(ParticipantHalted) {
			return violation, nil
		}
		err := confirmParticipantGateWrite(ctx, conn, p.gate.recordResolution, ParticipantHalted,
			identity.EffectID, identity.SagaID, identity.Step)
		return violation, err
	}
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		// 持有原锁后复验当前租约，失权不能开始可能带外部动作的裁决查询。
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	if row.resolution != participantGatePending {
		// 新一轮查询先在原事务认领目标，业务失败时 Inbox 和查询准入同时回滚。
		if err := confirmParticipantGateWrite(ctx, conn, p.gate.recordResolution, participantGatePending,
			identity.EffectID, identity.SagaID, identity.Step); err != nil {
			return ParticipantResultOutcome{}, err
		}
	}
	outcome, err := resolve(ctx, command, target)
	if err != nil {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	outcome = participantBusinessOutcome(outcome)
	if !validParticipantResultOutcome(ParticipantResolve, outcome) {
		return ParticipantResultOutcome{}, ErrParticipantExecutionContract
	}
	// 没有新事实时保留已锁定的 PENDING；新 attempt 可再次查询同一目标，原命令由 Inbox 去重。
	if outcome.Status == ParticipantUnknown {
		return outcome, nil
	}
	return outcome, p.gate.settleResolution(ctx, conn, identity, target, outcome.Status)
}

// settleResolution 业务作用：把查询终态投影回已锁定的原业务方向，同时维护取消和补偿的准入条件。
// 参数说明：
// - ctx：写入 Inbox、查询裁决和 Outbox 的同源事务。
// - conn：持有原步骤锁的同源连接。
// - identity：此次查询命令身份。
// - target：当前事务验证的未知业务效果。
// - status：已经通过命令合同检查的确定裁决。
// 返回：推进原查询与目标方向时成功，持久事实不符或落账失败时撤销本次事务。
func (q participantExecuteSQL) settleResolution(ctx context.Context, conn natx.DBTX, identity ParticipantCommandIdentity, target ParticipantResolveTarget, status ParticipantResultStatus) error {
	var projection any
	determined := status == ParticipantSucceeded || status == ParticipantRejected
	if determined {
		projection = status
	}
	if target.Phase == ParticipantExecute {
		// 正向已确定时一并关闭旧取消待查。后续取消直接回报此处证明的终态。
		return confirmParticipantGateWrite(ctx, conn, q.settleForwardResolution, status, projection, determined,
			identity.SagaID, identity.Step, identity.EffectID)
	}
	if status == ParticipantRejected {
		// 确定撤销未发生才开放新的补偿尝试，HALTED 保留原 UNKNOWN 效果供恢复。
		projection = "NONE"
	}
	return confirmParticipantGateWrite(ctx, conn, q.settleCompResolution, status, projection, identity.SagaID,
		identity.Step, identity.EffectID, target.EffectID)
}
