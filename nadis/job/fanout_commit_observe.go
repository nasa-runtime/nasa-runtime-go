package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutCommit 业务作用：在保护生效后记录整批提交的有限阶段结局，日志恢复不清除跨槽未决责任。
// 参数说明：
// - result：严格解释的完整提交、根拒绝或桶拒绝材料。
// - err：固定组件或上下文错误，不读取任意异常正文。
// 返回：锁外有限日志；确认INFO、可控拒绝WARN、未知或损坏ERROR，不输出身份、摘要、正文、时刻或事件ID。
func (s *runtimeProfileState) observeFanoutCommit(result *FanoutCommitResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutCommit {
			if decision := s.fanoutCommit[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout commit receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_commit", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		name, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout commit confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_commit", "phase", "commit", "outcome", name)
		return
	}
	index, reason, level := 1, "unavailable", slog.LevelError
	phase := "control"
	switch {
	case err == ErrFanoutCommitUnknown:
		index, reason, phase = 0, "unknown", "commit"
	case err == ErrFanoutCommitVerification:
		index, reason, phase = 14, "verification", "root"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutCommitRejected && result != nil && result.description != nil:
		v := result.description
		if v.Code == FanoutCommitRootRejected {
			phase = "root"
			index = 15 + int(v.RootRefusalCode)
			reason, _ = v.RootRefusalCode.WireName()
			switch v.RootRefusalCode {
			case FanoutRootPrepareStateMismatch, FanoutRootPrepareStaleOwner, FanoutRootPrepareJobDeleted, FanoutRootPrepareLeaseExpired, FanoutRootPrepareCancelled, FanoutRootPrepareRetentionLimit:
				level = slog.LevelWarn
			}
		} else {
			phase, index = "commit", int(v.Code)-1
			reason, _ = v.Code.WireName()
			if result.rootProof {
				phase, index = "root", 15
			}
			switch v.Code {
			case FanoutCommitStateMismatch, FanoutCommitConflict, FanoutCommitDeadlineExpired, FanoutCommitPlanMismatch, FanoutCommitIncomplete, FanoutCommitRetentionLimit:
				level = slog.LevelWarn
			}
		}
	}
	if decision := s.fanoutCommit[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout commit refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_commit", "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutCommitCapacity 业务作用：原Source实际额度取得后恢复容量诊断，不把资源可用当作整批已提交。
// 参数说明: 无。
// 返回：存在容量失败时输出含抑制数的INFO，否则不输出，不授予投递或执行许可。
func (s *runtimeProfileState) recoverFanoutCommitCapacity() {
	if decision := s.fanoutCommit[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout commit capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_commit", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
