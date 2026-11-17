package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutRootWaiting 业务作用：在保护生效后记录桶证明或普通根等待的有限结局，日志恢复不清除跨槽未决责任。
// 参数说明：
// - result：严格解释的完整等待、桶拒绝或根拒绝材料。
// - err：固定组件或上下文错误，不读取任意异常正文。
// 返回：锁外有限日志；确认INFO、可控拒绝WARN、未知或损坏ERROR，不输出身份、令牌、摘要、时刻、事件ID或正文。
func (s *runtimeProfileState) observeFanoutRootWaiting(result *FanoutRootWaitingResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutRootWaiting {
			if decision := s.fanoutRootWaiting[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout ordinary root waiting receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_waiting", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		name, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout ordinary root waiting confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_waiting", "phase", "root", "outcome", name, "state", "WAITING_CHILDREN")
		return
	}
	index, reason, level := 1, "unavailable", slog.LevelError
	phase := "control"
	switch {
	case err == ErrFanoutRootWaitingUnknown:
		index, reason, phase = 0, "unknown", "root"
	case err == ErrFanoutRootWaitingVerification:
		index, reason, phase = 15, "verification", "bucket"
	case err == ErrSourceBusy:
		index, reason, level = 62, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 63, "context", slog.LevelWarn
	case err == ErrFanoutRootWaitingRejected && result != nil && result.description != nil:
		v := result.description
		if v.Code == FanoutRootWaitingBucketRejected {
			phase, index = "bucket", 16+int(v.BucketRefusalCode)
			reason, _ = v.BucketRefusalCode.WireName()
			switch v.BucketRefusalCode {
			case FanoutCommitStateMismatch, FanoutCommitConflict, FanoutCommitDeadlineExpired, FanoutCommitPlanMismatch, FanoutCommitIncomplete, FanoutCommitRetentionLimit:
				level = slog.LevelWarn
			}
		} else {
			phase, index = "root", int(v.Code)-1
			reason, _ = v.Code.WireName()
			if result.bucketProof {
				phase, index = "bucket", 16+int(FanoutCommitDeadlineExpired)
			}
			switch v.Code {
			case FanoutRootWaitingStateMismatch, FanoutRootWaitingStaleOwner, FanoutRootWaitingJobDeleted, FanoutRootWaitingCancelled, FanoutRootWaitingDeadlineExpired, FanoutRootWaitingRetentionLimit:
				level = slog.LevelWarn
			}
		}
	}
	if decision := s.fanoutRootWaiting[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout ordinary root waiting refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_waiting", "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutRootWaitingCapacity 业务作用：取得原Source实际额度后恢复容量诊断，不把资源可用当作普通根已经转入等待。
// 参数说明: 无。
// 返回：发生过容量失败时输出含抑制数的INFO，否则不输出，不授予投递或执行资格。
func (s *runtimeProfileState) recoverFanoutRootWaitingCapacity() {
	if decision := s.fanoutRootWaiting[62].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout ordinary root waiting capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_waiting", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
