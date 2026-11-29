package nasaga_runtime

import (
	"context"

	"nasa/natx"
)

// cancelLocalLocked 业务作用：在与正向执行相同的行锁下确认取消屏障或报告原有真实状态。
// 参数说明：
// - ctx：取消命令的同源事务上下文。
// - conn：在原业务来源建立的独立事务连接。
// - identity：已经复验的本地可围栏步骤取消身份。
// 返回：已准备写入原结果 Outbox 的取消裁决；失权、行冲突或数据库故障时撤销本次事务。
func (p *ParticipantExecutor) cancelLocalLocked(ctx context.Context, conn natx.DBTX, identity ParticipantCommandIdentity) (ParticipantResultOutcome, error) {
	executeEffect := participantPhaseEffect(identity.SagaID, identity.Definition.Version, identity.Step, ParticipantExecute).String()
	row, err := p.gate.lockParticipantGate(ctx, conn, identity, executeEffect)
	if err != nil {
		return ParticipantResultOutcome{}, err
	}
	if !p.admission.Allows(identity.Definition, identity.DefinitionDigest, identity.Step) {
		// 锁等待期间可能失去原副本租约，不能利用迟到的锁打开取消或发布确定性裁决。
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	if !row.found {
		// 先在原效果的唯一门禁建立屏障。插入与取消结果一起提交，后到正向事务才能观察到它。
		result, err := conn.ExecContext(ctx, p.gate.insertCancelled, identity.SagaID, identity.Step, identity.Definition.TenantID,
			identity.Definition.Workflow, int64(identity.Definition.Version), identity.DefinitionDigest, executeEffect, identity.EffectID)
		if err != nil {
			return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
		}
		count, err := result.RowsAffected()
		if err != nil || count != 1 {
			return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
		}
		return ParticipantResultOutcome{Status: ParticipantCancelConfirmed}, nil
	}
	outcome, persistedStatus, err := localCancellationOutcome(row.forward)
	if err != nil {
		return ParticipantResultOutcome{}, err
	}
	if row.cancel != "NONE" {
		if row.cancel != persistedStatus || !row.cancelID.Valid || row.cancelID.String != identity.EffectID {
			// 新 attempt 只能复用同一持久取消裁决和效果，不能用冲突身份覆盖已有屏障。
			return ParticipantResultOutcome{}, ErrParticipantExecutionContract
		}
		return outcome, nil
	}
	if row.cancelID.Valid {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	result, err := conn.ExecContext(ctx, p.gate.recordCancel, persistedStatus, identity.EffectID, identity.SagaID, identity.Step)
	if err != nil {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return ParticipantResultOutcome{}, ErrParticipantExecutionUnavailable
	}
	return outcome, nil
}

// localCancellationOutcome 业务作用：让取消裁决准确反映已锁定的正向状态和不确定性。
// 参数说明：
// - forward：原持久正向状态。
// 返回：可以发送的结果、记录在门禁的取消状态及可能的门禁损坏错误。
func localCancellationOutcome(forward string) (ParticipantResultOutcome, string, error) {
	switch forward {
	case participantGateCancelled:
		return ParticipantResultOutcome{Status: ParticipantCancelConfirmed}, "CONFIRMED", nil
	case string(ParticipantSucceeded), string(ParticipantRejected), string(ParticipantHalted):
		return ParticipantResultOutcome{
			Status:         ParticipantAlreadyTerminal,
			TerminalStatus: ParticipantResultStatus(forward),
		}, "ALREADY_TERMINAL", nil
	case participantGatePending, string(ParticipantUnknown), "TIMED_OUT":
		// 原正向效果仍不确定，不能仅凭取消请求声称实际效果未发生。
		return ParticipantResultOutcome{Status: ParticipantResolutionPending}, "RESOLUTION_PENDING", nil
	default:
		return ParticipantResultOutcome{}, "", ErrParticipantExecutionUnavailable
	}
}
