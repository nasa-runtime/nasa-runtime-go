package naoutbox_mysql

import "nasa/natx"

const quotaDispatchIdentity = ` WHERE e.dispatched=0 AND e.dead=0 AND e.id=? AND BINARY e.event_id=BINARY ? AND BINARY e.tenant=BINARY ? AND BINARY e.channel=BINARY ?`
const quotaGlobalAuthority = ` AND IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE()),256))=CONNECTION_ID()`
const quotaLaneAuthority = ` AND IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE(),':',?),256))=CONNECTION_ID()`
const quotaReleaseJoin = ` INNER JOIN outbox_tenant_quota q ON q.tenant_id=e.tenant AND q.initialized=1 AND q.in_flight>0`

// quotaDispatchArgs 业务作用：绑定本轮原事件归因与原lane锁，防止发布期间身份漂移释放其它租户名额。
// 参数说明：
// - row：原读取并完整校验的持久事件。
// 返回：精确身份参数和固定锁条件；未分片只接受global事件。
func (s *dispatchState) quotaDispatchArgs(row dispatchRow) ([]any, string) {
	channel := s.channel
	if channel == "" {
		channel = "global"
	}
	args := []any{
		row.id,
		row.event.EventID,
		row.event.Tenant,
		channel,
	}
	if s.channel == "" {
		return args, quotaGlobalAuthority
	}
	return append(args, s.channel), quotaLaneAuthority
}

// acknowledgeDispatch 业务作用：按原锁确认精确成功前缀，受限租户的离流与名额释放必须在同一原子语句生效。
// 参数说明：
// - session：本轮仍持原锁的物理自动提交会话。
// - row：已经得到下游接纳的原事件。
// 返回：事件及所需账本更新的真实行数确认才nil；未知回包、欠账或身份漂移不增加确认数。
func (s *dispatchState) acknowledgeDispatch(session *natx.Session, row dispatchRow) error {
	statement := markDispatched
	args := []any{
		row.id,
		row.event.EventID,
	}
	expected := int64(1)
	if s.channel != "" {
		statement = markChannelDispatched
		args = append(args, s.channel, s.channel)
	}
	if s.quotas != nil && len(s.quotas.keys) != 0 {
		_, capped, err := s.quotas.quotas.LimitOf(row.event.Tenant)
		if err != nil {
			return ErrDispatchCorrupt
		}
		var authority string
		args, authority = s.quotaDispatchArgs(row)
		statement = `UPDATE outbox_event e SET e.dispatched=1,e.dispatched_at=CURRENT_TIMESTAMP` + quotaDispatchIdentity + authority
		if capped {
			// 多表UPDATE同时改变事件与账本，真实受影响行数为2；不能沿用单表的1行回执。
			statement = `UPDATE outbox_event e` + quotaReleaseJoin + ` SET e.dispatched=1,e.dispatched_at=CURRENT_TIMESTAMP,q.in_flight=q.in_flight-1` + quotaDispatchIdentity + authority
			expected = 2
		}
	}
	update, err := session.Exec(statement, args...)
	if err != nil {
		return err
	}
	count, err := update.RowsAffected()
	if err != nil {
		return err
	}
	if count != expected {
		return ErrDispatchAck
	}
	return nil
}

// recordFailure 业务作用：按冻结策略累计失败，只有真正进入死信的受限事件才原子释放名额。
// 参数说明：
// - session：本轮原物理会话。
// - row：本轮首个确定性拒绝事件。
// - maxAttempts：正的有符号INT阈值。
// 返回：更新回执确认后的计数和离流状态；欠账、漂移或未知回包不伪造确认。
func (s *dispatchState) recordFailure(session *natx.Session, row dispatchRow, maxAttempts int) (int, bool, error) {
	if s.quotas == nil || len(s.quotas.keys) == 0 {
		return recordDispatchFailure(session, row, maxAttempts, s.channel)
	}
	if err := checkDispatchAuthorityMode(session, s.channel); err != nil {
		return 0, false, err
	}
	args, authority := s.quotaDispatchArgs(row)
	identityArgs := args[:4]
	var previous int64
	if err := session.Scan(`SELECT e.attempts FROM outbox_event e`+quotaDispatchIdentity, identityArgs, &previous); err != nil {
		return 0, false, err
	}
	if previous < 0 || previous >= 2147483647 {
		return 0, false, ErrDispatchCorrupt
	}
	current := previous + 1
	dead := current >= int64(maxAttempts)
	_, capped, err := s.quotas.quotas.LimitOf(row.event.Tenant)
	if err != nil {
		return 0, false, ErrDispatchCorrupt
	}
	statement := `UPDATE outbox_event e SET e.attempts=?,e.dead=?,e.dead_at=IF(?,CURRENT_TIMESTAMP(6),e.dead_at)`
	expected := int64(1)
	if dead && capped {
		// 旧计数由CAS复验，离流裁决不依赖多表赋值顺序；欠账时整条语句不改变事件。
		statement = `UPDATE outbox_event e` + quotaReleaseJoin + ` SET e.attempts=?,e.dead=?,e.dead_at=IF(?,CURRENT_TIMESTAMP(6),e.dead_at),q.in_flight=q.in_flight-1`
		expected = 2
	}
	statement += quotaDispatchIdentity + ` AND e.attempts=?` + authority
	updateArgs := []any{
		current,
		dead,
		dead,
	}
	updateArgs = append(updateArgs, identityArgs...)
	updateArgs = append(updateArgs, previous)
	if s.channel != "" {
		updateArgs = append(updateArgs, s.channel)
	}
	update, err := session.Exec(statement, updateArgs...)
	if err != nil {
		return 0, false, err
	}
	count, err := update.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if count != expected {
		return 0, false, ErrDispatchAck
	}
	return int(current), dead, nil
}
