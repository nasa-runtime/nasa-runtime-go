package job

// parseFanoutCleanupBatch 业务作用：确认只读回执覆盖原游标的完整有序分片，并核对派生 inbox 所需的源坐标。
// 参数说明：
// - k：原私有布局的 Keyspace。
// - raw：固定清理观察脚本的完整响应。
// - root：调用方已核对来源的原根投影。
// - count：原批次大小，回执不能扩大或截断。
// 返回：完整不可变批次或固定拒绝，不交付部分分片或删除权限。
func (s *runtimeProfileState) parseFanoutCleanupBatch(k *Keyspace, raw any, root FanoutRootRecordDescription, count int32) (*FanoutCleanupBatch, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutCleanupRecord
	}
	if len(fields) == 1 {
		if refusal := fanoutCleanupRefusal(fields[0]); refusal != nil {
			return nil, refusal
		}
		return nil, ErrFanoutCleanupRecord
	}
	if len(fields) != 3 || fields[0] != "OK" {
		return nil, ErrFanoutCleanupRecord
	}
	now, err := fanoutDueNumber(fields[1])
	if err != nil || now <= 0 || root.ExpireAt <= 0 || root.ExpireAt > now || root.ReconciledAt <= 0 || root.ReconciledAt > now {
		return nil, ErrFanoutCleanupRecord
	}
	rows, ok := fields[2].([]any)
	if !ok || len(rows) != int(count) {
		return nil, ErrFanoutCleanupRecord
	}
	members := make([]FanoutCleanupMember, 0, count)
	for i, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok || len(row) != 6 {
			return nil, ErrFanoutCleanupRecord
		}
		seq, seqErr := fanoutDueNumber(row[0])
		epoch, epochErr := fanoutDueNumber(row[1])
		target, targetOK := row[2].(string)
		message, messageOK := row[3].(string)
		name, stateOK := row[4].(string)
		finished, timeErr := fanoutDueNumber(row[5])
		if seqErr != nil || epochErr != nil || timeErr != nil || !targetOK || !messageOK || !stateOK || len(name) > 16 ||
			seq != int64(root.CleanupCursor)+int64(i) || finished <= 0 || finished > root.ReconciledAt ||
			message != "" && (target == "" || !manualFireStreamID(message)) {
			return nil, ErrFanoutCleanupRecord
		}
		state, err := ParseState(name)
		if err != nil || state != StateSucceeded && state != StateFailed && state != StateDead && state != StateSkipped && state != StateCancelled {
			return nil, ErrFanoutCleanupRecord
		}
		if target != "" {
			if _, err := k.FanoutInbox(root.FanoutID, target); err != nil {
				return nil, ErrFanoutCleanupRecord
			}
		}
		members = append(members, FanoutCleanupMember{
			Seq:                seq,
			AssignmentEpoch:    epoch,
			TargetNodeIdentity: target,
			InboxMessageID:     message,
			State:              state,
			FinishedAt:         finished,
		})
	}
	return &FanoutCleanupBatch{
		profile: s,
		root:    root,
		description: FanoutCleanupBatchDescription{
			FanoutID:     root.FanoutID,
			Bucket:       root.Bucket,
			Cursor:       root.CleanupCursor,
			ShardTotal:   root.ShardTotal,
			ExpireAt:     root.ExpireAt,
			ReconciledAt: root.ReconciledAt,
			RedisNow:     now,
			Members:      members,
		},
	}, nil
}

// fanoutCleanupRefusal 业务作用：让读写阶段对同一组确定的无写拒绝保持一致语义。
// 参数说明：
// - code：脚本交付的单个状态字段。
// 返回：已知拒绝的固定类别。无法识别时返回 nil，由调用入口决定读拒绝或写入未决。
func fanoutCleanupRefusal(code any) error {
	switch code {
	case "STALE":
		return ErrFanoutCleanupStale
	case "NOT_DUE":
		return ErrFanoutCleanupNotDue
	case "NOT_RECONCILED":
		return ErrFanoutCleanupNotReconciled
	case "COORDINATION":
		return ErrFanoutTerminalCoordination
	case "CLEANUP_UNSETTLED":
		return ErrFanoutCleanupUnsettled
	case "LIMIT", "CLOCK_MISMATCH", "STORAGE_MISMATCH", "STATE_MISMATCH", "MESSAGE_MISMATCH":
		return ErrFanoutCleanupRecord
	default:
		return nil
	}
}
