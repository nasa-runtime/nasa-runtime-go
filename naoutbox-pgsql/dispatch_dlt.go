package naoutbox_pgsql

import (
	"context"

	"nasa/natx"
)

const recordFailedDispatch = `UPDATE public.outbox_event SET attempts=$1,dead=$2,
 dead_at_ms=CASE WHEN $2 THEN FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000)::BIGINT ELSE dead_at_ms END
 WHERE id=$3 AND event_id=$4 AND channel=$6 AND NOT dispatched AND NOT dead AND attempts=$5`

const readFailedDispatch = `SELECT attempts FROM public.outbox_event
 WHERE id=$1 AND event_id=$2 AND channel=$3 AND NOT dispatched AND NOT dead FOR UPDATE`
const readFailedQuotaDispatch = `SELECT attempts FROM public.outbox_event
 WHERE id=$1 AND event_id=$2 AND channel=$3 AND NOT dispatched AND NOT dead AND tenant=$4 FOR UPDATE`
const recordFailedQuotaDispatch = recordFailedDispatch + ` AND tenant=$7`

// recordFailure 业务作用：在同一原owner行锁事务中复验首失败行，原子累计确定性预算并按阈值记录死信时刻。
// 参数说明：
// - ctx：原轮次剩余预算。
// - claim：本轮原owner与token。
// - row：已经得到确定性拒绝的首个持久事件。
// - maxAttempts：已验证的正INT范围阈值。
// 返回：事务明确提交后交付新计数及死信；漂移、失权、溢出、SQL或COMMIT未知均返回零确认与原证据。
func (s *dispatchState) recordFailure(ctx context.Context, claim dispatchClaim, row dispatchRow, maxAttempts int) (int, bool, error) {
	if claim.channel != s.channel {
		// 原token只授权自身lane，不能为另一通道累计预算或使事件离开待投集合。
		return 0, false, ErrDispatchAuthority
	}
	_, channel := dispatchAuthority(s.channel)
	var current int64
	var dead bool
	err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		// 权威行锁覆盖整个事件记账和提交，接管者不能在复验后插入新的token。
		if err := ensureOwner(txCtx, conn, claim); err != nil {
			return err
		}
		var previous int64
		read := readFailedDispatch
		readArgs := []any{
			row.id,
			row.event.EventID,
			channel,
		}
		if s.quotas != nil && len(s.quotas.keys) != 0 {
			// 先持有原租户账本锁再锁事件，避免对账读集合与失败计数在两个不同锁顺序下分离。
			if err := lockQuota(txCtx, conn, row.event.Tenant, s.quotas); err != nil {
				return err
			}
			read = readFailedQuotaDispatch
			readArgs = append(readArgs, row.event.Tenant)
		}
		if err := conn.QueryRowContext(txCtx, read, readArgs...).Scan(&previous); err != nil {
			return err
		}
		if previous < 0 || previous >= 2147483647 {
			// 非法或耗尽计数不能回绕，避免旧事件重新获得已经用尽的离流预算。
			return ErrDispatchCorrupt
		}
		current = previous + 1
		dead = current >= int64(maxAttempts)
		// 计数与dead_at_ms同语句更新，精确身份、状态与旧计数守卫不能被结果回执代替。
		statement := recordFailedDispatch
		args := []any{
			current,
			dead,
			row.id,
			row.event.EventID,
			previous,
			channel,
		}
		if s.quotas != nil && len(s.quotas.keys) != 0 {
			statement = recordFailedQuotaDispatch
			args = append(args, row.event.Tenant)
		}
		result, err := conn.ExecContext(txCtx, statement, args...)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return ErrDispatchAck
		}
		if dead {
			// 死信离流与名额释放同事务提交；欠账时整笔失败计数和dead状态一同回滚。
			return releaseQuota(txCtx, conn, row.event.Tenant, s.quotas)
		}
		return nil
	})
	if err != nil {
		// 本地变量只说明SQL曾执行，COMMIT未确认时不能把它们交付为持久记账事实。
		return 0, false, err
	}
	return int(current), dead, nil
}
