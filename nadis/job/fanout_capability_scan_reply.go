package job

// parseFanoutCapabilityReply 业务作用：仅接受原环形范围和原模式对应的完整回执，阻止矛盾的游标或候选交付。
// 参数说明：
// - raw：真实脚本的完整回执。
// - batch：本次冻结的游标、分片总数和窗口上限。
// - delivered：原根冻结的首投前缀，限制待补投候选。
// - observedAt：写路径的原观察时刻；零为只读路径。
// 返回：同一轮的全部候选或已确认推进。发送后出现异常形状时返回 Unknown。
func parseFanoutCapabilityReply(raw any, batch FanoutCapabilityBatchDescription, delivered int32, observedAt int64) (FanoutCapabilityBatchDescription, error) {
	invalid := ErrFanoutCapabilityRecord
	if observedAt > 0 {
		invalid = ErrFanoutCapabilityUnknown
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return FanoutCapabilityBatchDescription{}, invalid
	}
	if len(fields) == 1 {
		switch fields[0] {
		case "STALE":
			return FanoutCapabilityBatchDescription{}, ErrFanoutCapabilityStale
		case "RECORD", "LIMIT", "CLOCK_MISMATCH":
			return FanoutCapabilityBatchDescription{}, ErrFanoutCapabilityRecord
		}
	}
	if len(fields) < 3 {
		return FanoutCapabilityBatchDescription{}, invalid
	}
	now, err := fanoutDueNumber(fields[1])
	if err != nil || now <= 0 || now < observedAt {
		return FanoutCapabilityBatchDescription{}, invalid
	}
	batch.RedisNow = now
	if observedAt > 0 {
		if len(fields) != 4 || fields[0] != "ADVANCED" {
			return FanoutCapabilityBatchDescription{}, invalid
		}
		current, currentErr := fanoutDueNumber(fields[2])
		next, nextErr := fanoutDueNumber(fields[3])
		if currentErr != nil || nextErr != nil || current != int64(batch.Cursor) || next != int64(batch.NextCursor) {
			return FanoutCapabilityBatchDescription{}, invalid
		}
		return batch, nil
	}
	if len(fields) != 3 || fields[0] != "OK" {
		return FanoutCapabilityBatchDescription{}, invalid
	}
	rows, ok := fields[2].([]any)
	if !ok || len(rows) > int(batch.Scanned) {
		return FanoutCapabilityBatchDescription{}, invalid
	}
	batch.Members = make([]FanoutCapabilityMember, 0, len(rows))
	last, total := int64(-1), int64(batch.ShardTotal)
	for _, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok || len(row) != 8 {
			return FanoutCapabilityBatchDescription{}, invalid
		}
		seq, seqErr := fanoutDueNumber(row[0])
		target, targetOK := row[1].(string)
		startup, startupOK := row[2].(string)
		epoch, epochErr := fanoutDueNumber(row[3])
		assignments, countErr := fanoutDueNumber(row[4])
		heartbeat, heartbeatErr := fanoutDueNumber(row[5])
		message, messageOK := row[6].(string)
		if seqErr != nil || epochErr != nil || countErr != nil || heartbeatErr != nil || heartbeat <= 0 || seq >= total || assignments <= 0 || assignments > 1<<31-1 ||
			!targetOK || !startupOK || !messageOK || message != "" && !manualFireStreamID(message) ||
			!canonicalNameWithin(target, MaxNodeIdentityBytes) || !canonicalName(startup) {
			return FanoutCapabilityBatchDescription{}, invalid
		}
		offset := (seq + total - int64(batch.Cursor)) % total
		if offset <= last || offset >= int64(batch.Scanned) {
			return FanoutCapabilityBatchDescription{}, invalid
		}
		last = offset
		member := FanoutCapabilityMember{
			Seq:                     seq,
			TargetNodeIdentity:      target,
			TargetStartupID:         startup,
			TargetHeartbeatRevision: heartbeat,
			InboxMessageID:          message,
			AssignmentEpoch:         epoch,
			AssignmentCount:         int32(assignments),
		}
		switch row[7] {
		case "CAPABILITY":
			batch.Members = append(batch.Members, member)
		case "DELIVERY":
			if seq >= int64(delivered) || epoch <= 0 || message != "" {
				return FanoutCapabilityBatchDescription{}, invalid
			}
			batch.PendingDeliveries = append(batch.PendingDeliveries, member)
		default:
			return FanoutCapabilityBatchDescription{}, invalid
		}
	}
	return batch, nil
}
