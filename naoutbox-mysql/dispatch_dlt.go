package naoutbox_mysql

import "nasa/natx"

const recordFailedDispatch = `UPDATE outbox_event SET attempts=?,dead=?,dead_at=IF(?,CURRENT_TIMESTAMP(6),dead_at)
 WHERE id=? AND BINARY event_id=BINARY ? AND BINARY channel=BINARY 'global' AND dispatched=0 AND dead=0 AND attempts=?
 AND IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE()),256))=CONNECTION_ID()`

const readFailedChannelDispatch = `SELECT attempts FROM outbox_event WHERE id=? AND BINARY event_id=BINARY ?
 AND BINARY channel=BINARY ? AND dispatched=0 AND dead=0`

const recordFailedChannelDispatch = `UPDATE outbox_event SET attempts=?,dead=?,dead_at=IF(?,CURRENT_TIMESTAMP(6),dead_at)
 WHERE id=? AND BINARY event_id=BINARY ? AND attempts=? AND BINARY channel=BINARY ? AND dispatched=0 AND dead=0
 AND IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE(),':',?),256))=CONNECTION_ID()`

// recordDispatchFailure 业务作用：在原共享锁下以精确身份与旧计数CAS原子记录失败轮次及死信时刻，防止溢出或重复改写已离流事件。
// 参数说明：
// - session：本轮仍持有原锁的物理会话。
// - row：本轮首个得到确定性拒绝的持久事件。
// - maxAttempts：已校验的正阈值，不超过有符号INT范围。
// - channel：空串使用未分片协议，其余为本轮冻结lane。
// 返回：原子更新回执确认后交付新计数与死信事实；失权、漂移、溢出或回包未知均不伪造确认。
func recordDispatchFailure(session *natx.Session, row dispatchRow, maxAttempts int, channel string) (int, bool, error) {
	if err := checkDispatchAuthorityMode(session, channel); err != nil {
		return 0, false, err
	}
	var previous int64
	statement := `SELECT attempts FROM outbox_event WHERE id=? AND BINARY event_id=BINARY ?
 AND BINARY channel=BINARY 'global' AND dispatched=0 AND dead=0`
	args := []any{
		row.id,
		row.event.EventID,
	}
	if channel != "" {
		statement = readFailedChannelDispatch
		args = append(args, channel)
	}
	if err := session.Scan(statement, args, &previous); err != nil {
		return 0, false, err
	}
	if previous < 0 || previous >= 2147483647 {
		// 已耗尽或非法的失败计数不能回绕，否则持久死信预算会被重新获得。
		return 0, false, ErrDispatchCorrupt
	}
	current := previous + 1
	dead := current >= int64(maxAttempts)
	// 计数与离流时刻必须同语句生效；旧计数CAS和服务端锁归属阻止漂移候选消耗另一轮的预算。
	statement = recordFailedDispatch
	args = []any{current, dead, dead, row.id, row.event.EventID, previous}
	if channel != "" {
		statement = recordFailedChannelDispatch
		args = append(args, channel, channel)
	}
	update, err := session.Exec(statement, args...)
	if err != nil {
		return 0, false, err
	}
	count, err := update.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if count != 1 {
		return 0, false, ErrDispatchAck
	}
	return int(current), dead, nil
}
