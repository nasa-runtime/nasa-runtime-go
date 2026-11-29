package nasaga_runtime

import (
	"context"

	"nasa/natx"
)

// Compensate 业务作用：处理已经认证的补偿命令，按原正向效果裁决并持久确认补偿责任。
// 参数说明：
// - ctx：本次请求的独立期限。
// - producer：传输已经认证的协调端身份。
// - command：复验身份后的原补偿命令。
// - traceparent：入口提供的可选原链路。
// 返回：确认事务提交或原命令重复。错误时由协调端保留原命令的重试责任。
func (p *ParticipantExecutor) Compensate(ctx context.Context, producer string, command ParticipantCommand, traceparent string) (ParticipantDelivery, error) {
	return p.process(ctx, producer, command, traceparent, ParticipantCompensate, "")
}

// compensateLocked 业务作用：只补偿具有可验证正向成功证据的步骤，重放已持久化的补偿事实。
// 参数说明：
// - ctx：持有命令 Inbox 的同源事务上下文。
// - conn：锁定原步骤并提交补偿结果的原事务连接。
// - command：已验证的补偿命令及可信协调端给出的可选恢复身份。
// - compensate：与冻结定义绑定的补偿业务函数。
// 返回：可追加到同源 Outbox 的当前裁决。任何失败撤回本次未提交的 Inbox、步骤状态和本地业务。
func (p *ParticipantExecutor) compensateLocked(ctx context.Context, conn natx.DBTX, command ParticipantCommand, compensate ParticipantCompensateFunc) (ParticipantResultOutcome, error) {
	identity := command.Identity()
	executeEffect := participantPhaseEffect(identity.SagaID, identity.Definition.Version, identity.Step, ParticipantExecute).String()
	row, err := p.gate.lockParticipantGate(ctx, conn, identity, executeEffect)
	if err != nil {
		return ParticipantResultOutcome{}, err
	}
	violation := ParticipantResultOutcome{
		Status:     ParticipantHalted,
		ReasonCode: "compensation_contract_violation",
	}
	if !row.found {
		// 缺少正向事实时把合同破坏写入原步骤和结果，不允许后续重投重新构造可撤销效果。
		err := confirmParticipantGateWrite(ctx, conn, p.gate.insertHaltedCompensation,
			identity.SagaID, identity.Step, identity.Definition.TenantID, identity.Definition.Workflow,
			int64(identity.Definition.Version), identity.DefinitionDigest, executeEffect, identity.EffectID)
		return violation, err
	}
	if row.compensationID.Valid && row.compensationID.String != identity.EffectID ||
		row.compensation != "NONE" && !row.compensationID.Valid {
		// 不同效果或缺失补偿身份的行不能充当本次撤销的授权或重放证据。
		return ParticipantResultOutcome{}, ErrParticipantExecutionContract
	}
	forward := ParticipantResultStatus(row.forward)
	if row.forward != participantGateCancelled && row.forward != "TIMED_OUT" &&
		!validParticipantResultOutcome(ParticipantExecute, ParticipantResultOutcome{Status: forward}) {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	switch ParticipantResultStatus(row.compensation) {
	case ParticipantSucceeded:
		return ParticipantResultOutcome{Status: ParticipantSucceeded}, nil
	case ParticipantUnknown:
		// 未知可能是撤销已生效但收据丢失，新的 attempt 只能报告已有事实。
		return ParticipantResultOutcome{
			Status:     ParticipantUnknown,
			ReasonCode: "compensation_outcome_unknown",
		}, nil
	case ParticipantHalted:
		// 只有受信协调端携带的管理恢复操作与原正向成功事实同时存在，才允许重新准入。
		if identity.RecoveryOperationID == "" || forward != ParticipantSucceeded {
			return ParticipantResultOutcome{
				Status:     ParticipantHalted,
				ReasonCode: "compensation_already_halted",
			}, nil
		}
	case "NONE":
		if forward != ParticipantSucceeded {
			// 已有步骤缺少成功证据时固定 HALTED；状态和对外结果同事务提交。
			err := confirmParticipantGateWrite(ctx, conn, p.gate.recordCompensation, identity.EffectID, identity.SagaID, identity.Step)
			return violation, err
		}
	default:
		// PENDING 只允许在原业务事务内存在，读到已提交的 PENDING 或未知值不能再次撤销。
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		// 可能曾等待其它事务释放步骤锁，旧租约不能授权新的补偿业务。
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	// 补偿重新准入时清除旧查询结论，避免前一轮查询终态压过这一轮真实效果。
	if err := confirmParticipantGateWrite(ctx, conn, p.gate.reserveCompensation, identity.EffectID, identity.SagaID, identity.Step); err != nil {
		return ParticipantResultOutcome{}, err
	}
	outcome, err := compensate(ctx, command)
	if err != nil {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	outcome = participantBusinessOutcome(outcome)
	if !validParticipantResultOutcome(ParticipantCompensate, outcome) {
		return ParticipantResultOutcome{}, ErrParticipantExecutionContract
	}
	// 只允许本次占用的原补偿身份发布真实终态。结果写入失败时状态与本地撤销一起回滚。
	if err := confirmParticipantGateWrite(ctx, conn, p.gate.settleCompensation, outcome.Status,
		identity.SagaID, identity.Step, identity.EffectID); err != nil {
		return ParticipantResultOutcome{}, err
	}
	return outcome, nil
}
