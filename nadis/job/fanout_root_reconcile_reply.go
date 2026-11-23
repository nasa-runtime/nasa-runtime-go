package job

// parseFanoutRootReconcileReply 业务作用：只交付与原桶、普通完成和原保留期一致的对账回执。
// 参数说明：
// - raw：对账脚本的实际响应。
// - terminal：本次发出前的原桶终态核验。
// - ordinary：普通槽已经持久完成的实际事实。
// - drift：冻结跨节点时钟容差毫秒。
// 返回：完整首次或采用事实。明确的无写拒绝保留类别，未知或矛盾结局进入 Unknown。
func parseFanoutRootReconcileReply(raw any, terminal FanoutTerminalDescription, ordinary FanoutRootFinishDescription, drift int64) (FanoutRootReconcileResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 4 {
		return FanoutRootReconcileResult{}, ErrFanoutRootReconcileUnknown
	}
	code, ok := fields[0].(string)
	if !ok || len(code) > 24 {
		return FanoutRootReconcileResult{}, ErrFanoutRootReconcileUnknown
	}
	if len(fields) == 1 {
		switch code {
		case "STALE", "COORDINATION", "STORAGE_MISMATCH", "INDEX_MISMATCH", "COUNT_MISMATCH", "CLOCK_MISMATCH", "INTENT_MISMATCH", "LIMIT":
			return FanoutRootReconcileResult{Code: code}, ErrFanoutRootReconcileRejected
		}
	}
	if (code != "OK" && code != "ADOPTED") || len(fields) != 4 {
		return FanoutRootReconcileResult{}, ErrFanoutRootReconcileUnknown
	}
	var values [3]int64
	for i := range values {
		value, err := fanoutDueNumber(fields[i+1])
		if err != nil {
			return FanoutRootReconcileResult{}, ErrFanoutRootReconcileUnknown
		}
		values[i] = value
	}
	reconciled, expiry, now := values[0], values[1], values[2]
	if expiry != terminal.ExpireAt || reconciled < terminal.FinishedAt || reconciled > now || ordinary.FinishedAt-reconciled > drift ||
		now < terminal.RedisNow || ordinary.RedisNow-now > drift || code == "OK" && reconciled != now {
		return FanoutRootReconcileResult{}, ErrFanoutRootReconcileUnknown
	}
	return FanoutRootReconcileResult{
		Code:         code,
		ReconciledAt: reconciled,
		ExpireAt:     expiry,
		RedisNow:     now,
	}, nil
}

// observeFanoutRootReconciliation 业务作用：用固定类别和限频记录桶对账退回与恢复，避免日志暴露持久根身份。
// 参数说明：
// - err：本次对账的已知分类，nil 表示回执完整。
// 返回：无。日志保留到真实退出，既不补写索引也不改变已知普通完成。
func (s *runtimeProfileState) observeFanoutRootReconciliation(err error) {
	if err == nil {
		for i := range s.fanoutRootReconcile {
			if d := s.fanoutRootReconcile[i].Recovery(); d.Emit {
				jobLogger.Info("RedisJob fanout root reconciliation recovered", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_reconcile", "event_sequence", d.Sequence, "suppressed", d.Suppressed)
			}
		}
		return
	}
	index, reason := 0, "verification"
	switch err {
	case ErrLayoutContext:
		return
	case ErrSourceBusy:
		index, reason = 1, "source_busy"
	case ErrFanoutRootReconcileRejected:
		index, reason = 2, "refused"
	case ErrFanoutRootReconcileUnknown:
		index, reason = 3, "unknown"
	}
	if d := s.fanoutRootReconcile[index].Failure(); d.Emit {
		jobLogger.Warn("RedisJob fanout root reconciliation refused or pending", "source_id", s.layout.source.id, "layout_id", s.layout.id, "operation", "fanout_root_reconcile", "reason", reason, "event_sequence", d.Sequence, "suppressed", d.Suppressed)
	}
}
