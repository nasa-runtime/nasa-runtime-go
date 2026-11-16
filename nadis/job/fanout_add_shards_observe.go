package job

import (
	"context"
	"errors"
	"log/slog"
)

// observeFanoutAddShards 业务作用：在既有保护发布后记录固定域的分片发布结局，诊断恢复不清除原跨槽未知责任。
// 参数说明：
// - result：原严格解释的完整成功、根拒绝或分片拒绝材料。
// - err：固定组件或控制上下文错误，不读取原始正文。
// 返回：锁外有限日志；完整创建与采用INFO、可控拒绝WARN、损坏或未知ERROR，不带根身份、合同、摘要、载荷或时刻。
func (s *runtimeProfileState) observeFanoutAddShards(result *FanoutAddShardsResult, err error) {
	if err == nil && result != nil && result.description != nil {
		for index := range s.fanoutAddShards {
			if decision := s.fanoutAddShards[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout shard publication receipt recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_add_shards", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		name, _ := result.description.Code.WireName()
		jobLogger.Info("RedisJob fanout shard batch confirmed", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_add_shards", "phase", "shards", "outcome", name, "added", result.description.AddedCount, "created", result.description.CreatedShardCount)
		return
	}
	index, reason, level := 1, "unavailable", slog.LevelError
	phase := "control"
	switch {
	case err == ErrFanoutAddShardsUnknown:
		index, reason = 0, "unknown"
		phase = "shards"
	case err == ErrFanoutAddShardsVerification:
		index, reason, phase = 12, "verification", "root"
	case err == ErrSourceBusy:
		index, reason, level = 30, "capacity", slog.LevelWarn
	case err == ErrLayoutContext || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		index, reason, level = 31, "context", slog.LevelWarn
	case err == ErrFanoutAddShardsRejected && result != nil && result.description != nil:
		v := result.description
		if v.Code == FanoutAddShardsRootRejected {
			phase = "root"
			index = 15 + int(v.RootRefusalCode)
			reason, _ = v.RootRefusalCode.WireName()
			switch v.RootRefusalCode {
			case FanoutRootPrepareStateMismatch, FanoutRootPrepareStaleOwner, FanoutRootPrepareJobDeleted, FanoutRootPrepareLeaseExpired, FanoutRootPrepareCancelled, FanoutRootPrepareRetentionLimit:
				level = slog.LevelWarn
			}
		} else {
			phase = "shards"
			index = int(v.Code) - 1
			reason, _ = v.Code.WireName()
			if result.rootProof {
				phase, index = "root", 13
			}
			switch v.Code {
			case FanoutAddShardsConflict, FanoutAddShardsPlanMismatch, FanoutAddShardsStateMismatch, FanoutAddShardsDeadlineExpired, FanoutAddShardsRetentionLimit:
				level = slog.LevelWarn
			}
		}
	}
	if decision := s.fanoutAddShards[index].Failure(); decision.Emit {
		jobLogger.Log(context.Background(), level, "RedisJob fanout shard publication refused", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_add_shards", "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// recoverFanoutAddShardsCapacity 业务作用：取得原Source实际额度后恢复容量诊断，不表示原根或桶未知已经收敛。
// 参数说明: 无。
// 返回：曾发生容量拒绝时输出含抑制数的INFO，否则不输出，不授予分片发布或分片执行权。
func (s *runtimeProfileState) recoverFanoutAddShardsCapacity() {
	if decision := s.fanoutAddShards[30].Recovery(); decision.Emit {
		jobLogger.Info("RedisJob fanout shard publication capacity recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_add_shards", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
