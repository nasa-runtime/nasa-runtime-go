package nasaga_runtime

import (
	"context"

	"nasa/natx"
)

// CancelExternal 业务作用：通过冻结的外部取消实现裁决实际正向效果，并将屏障和结果写入同一原事务。
// 参数说明：
// - ctx：传输交付的独立请求预算。
// - producer：已经认证的协调端身份。
// - command：经过身份复验的外部取消命令。
// - traceparent：原请求的可选合法链路。
// 返回：实际裁决的事务得到明确确认或已确认重复时成功；外部处理与本地事务不确定时原命令待重投。
func (p *ParticipantExecutor) CancelExternal(ctx context.Context, producer string, command ParticipantCommand, traceparent string) (ParticipantDelivery, error) {
	return p.process(ctx, producer, command, traceparent, ParticipantCancel, DefinitionExternallyCancellable)
}

// cancelExternalLocked 业务作用：保留正向锁，优先重放持久取消事实，必要时调用实际外部取消。
// 参数说明：
// - ctx：当前命令的同源活跃事务。
// - conn：正在承担 Inbox、门禁和结果写入的原连接。
// - command：已复验的取消命令。
// - cancel：为原 externally-cancellable 步骤冻结的业务实现。
// 返回：外部已裁决结果或持久取消事实。业务、身份或 SQL 失败要求回滚原事务。
func (p *ParticipantExecutor) cancelExternalLocked(ctx context.Context, conn natx.DBTX, command ParticipantCommand, cancel ParticipantExternalCancelFunc) (ParticipantResultOutcome, error) {
	identity := command.Identity()
	executeEffect := participantPhaseEffect(identity.SagaID, identity.Definition.Version, identity.Step, ParticipantExecute).String()
	row, err := p.gate.lockParticipantGate(ctx, conn, identity, executeEffect)
	if err != nil {
		return ParticipantResultOutcome{}, err
	}
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		// 取得步骤行锁后重新检查租约，已经撤销的执行资格不能发起外部取消。
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	if row.found && row.cancelID.Valid && row.cancelID.String != identity.EffectID {
		return ParticipantResultOutcome{}, ErrParticipantExecutionContract
	}
	if row.found && row.cancel != "NONE" {
		return replayExternalCancellation(row)
	}
	if row.found {
		switch row.forward {
		case participantGateCancelled, string(ParticipantSucceeded), string(ParticipantRejected), string(ParticipantHalted):
			outcome, state, err := localCancellationOutcome(row.forward)
			if err != nil {
				return ParticipantResultOutcome{}, err
			}
			// 已有正向终态或屏障是唯一权威，不重复对外发送取消。
			if err := confirmExternalGateWrite(ctx, conn, p.gate.recordCancel, state, identity.EffectID, identity.SagaID, identity.Step); err != nil {
				return ParticipantResultOutcome{}, err
			}
			return outcome, nil
		case string(ParticipantUnknown), "TIMED_OUT":
			if !row.cancelID.Valid {
				if err := confirmExternalGateWrite(ctx, conn, p.gate.reserveExternalCancel, identity.EffectID, identity.SagaID, identity.Step); err != nil {
					return ParticipantResultOutcome{}, err
				}
			}
		default:
			// 持久 PENDING 或其它非法状态没有可用执行事实，不能据此调用外部系统。
			return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
		}
	} else {
		// 没有原行时只在本事务放置未确认门禁，业务异常会清除该临时责任。
		if err := confirmExternalGateWrite(ctx, conn, p.gate.insertExternalCancel, identity.SagaID, identity.Step, identity.Definition.TenantID,
			identity.Definition.Workflow, int64(identity.Definition.Version), identity.DefinitionDigest, executeEffect, identity.EffectID); err != nil {
			return ParticipantResultOutcome{}, err
		}
	}
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		// 门禁写入也可能等待唯一键，进入外部正文前再次复验原许可。
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	outcome, err := cancel(ctx, command, executeEffect)
	if err != nil {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	if outcome.ReasonCode != "" && (len(outcome.ReasonCode) > 64 || !validStructured(outcome.ReasonCode)) {
		outcome.ReasonCode = "participant_reason_code_invalid"
	}
	if !validParticipantResultOutcome(ParticipantCancel, outcome) {
		return ParticipantResultOutcome{}, ErrParticipantExecutionContract
	}
	forward, state := string(ParticipantUnknown), "RESOLUTION_PENDING"
	switch outcome.Status {
	case ParticipantCancelConfirmed:
		forward, state = participantGateCancelled, "CONFIRMED"
		outcome.ReasonCode = ""
	case ParticipantAlreadyTerminal:
		forward, state = string(outcome.TerminalStatus), "ALREADY_TERMINAL"
		outcome.ReasonCode = ""
	}
	// 真实外部裁决与本地屏障及结果 Outbox 一起提交，不能因先发布结果跳过原锁上的状态检查。
	if err := confirmExternalGateWrite(ctx, conn, p.gate.settleExternalCancel, forward, state, identity.SagaID, identity.Step, identity.EffectID); err != nil {
		return ParticipantResultOutcome{}, err
	}
	return outcome, nil
}

// replayExternalCancellation 业务作用：从已经提交的取消状态取得重放结果，绝不再次调用外部系统。
// 参数说明：
// - row：在同源步骤锁下读取的原持久事实。
// 返回：与同一取消效果一致的既有裁决，持久状态损坏时不发布任何结果。
func replayExternalCancellation(row participantGateRow) (ParticipantResultOutcome, error) {
	if !row.cancelID.Valid {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	switch row.cancel {
	case "CONFIRMED":
		if row.forward == participantGateCancelled {
			return ParticipantResultOutcome{Status: ParticipantCancelConfirmed}, nil
		}
	case "ALREADY_TERMINAL":
		outcome := ParticipantResultOutcome{
			Status:         ParticipantAlreadyTerminal,
			TerminalStatus: ParticipantResultStatus(row.forward),
		}
		if validParticipantResultOutcome(ParticipantCancel, outcome) {
			return outcome, nil
		}
	case "RESOLUTION_PENDING":
		switch row.forward {
		case participantGatePending, participantGateCancelled, "TIMED_OUT", string(ParticipantUnknown),
			string(ParticipantSucceeded), string(ParticipantRejected), string(ParticipantHalted):
			return ParticipantResultOutcome{Status: ParticipantResolutionPending}, nil
		}
	}
	return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
}

// confirmExternalGateWrite 业务作用：在当前仍持锁的事务内只确认单一外部取消门禁写入。
// 参数说明：
// - ctx：正在处理命令的同源事务。
// - conn：持有实际行锁的原连接。
// - statement：固定驱动对应的写入语句。
// - args：已复验的步骤身份或外部裁决字段。
// 返回：明确影响一行时成功；其它结果由上层回滚整个取消事务。
func confirmExternalGateWrite(ctx context.Context, conn natx.DBTX, statement string, args ...any) error {
	result, err := conn.ExecContext(ctx, statement, args...)
	if err != nil {
		return ErrParticipantExecutionUnavailable
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return ErrParticipantExecutionUnavailable
	}
	return nil
}
