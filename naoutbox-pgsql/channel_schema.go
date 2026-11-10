package naoutbox_pgsql

import (
	"context"
	"database/sql"

	"nasa/naoutbox-core"
	"nasa/natx"
)

const storedChannelPairs = `SELECT DISTINCT
 CASE WHEN octet_length(aggregate_type) BETWEEN 1 AND 128 THEN aggregate_type COLLATE "C" ELSE NULL END,
 CASE WHEN octet_length(channel) BETWEEN 1 AND 64 THEN channel COLLATE "C" ELSE NULL END
 FROM public.outbox_event WHERE channel COLLATE "C"<>'global' LIMIT $1`

const mismatchedStoredChannel = `SELECT EXISTS(SELECT 1 FROM public.outbox_event
 WHERE aggregate_type COLLATE "C"=$1 AND channel COLLATE "C"<>$2 LIMIT 1)`

// validateStoredChannels 业务作用：有界复验已有lane与完整声明一致，拒绝将旧global历史或未知类型拆入新的顺序域。
// 参数说明：
// - ctx：原准备预算，覆盖所有查询和实际Rows.Close。
// - conn：原同源事务连接，不另取池。
// - policy：组件准备前冻结的完整进程策略。
// 返回：全部已存路由一致时nil；最多读取1025个有界去重对及1024次存在查询，冲突拒绝而不移动事件。
func validateStoredChannels(ctx context.Context, conn natx.DBTX, policy *channelPolicy) error {
	rows, err := conn.QueryContext(ctx, storedChannelPairs, naoutbox_core.MaxChannelRoutes+1)
	if err != nil {
		return err
	}
	count := 0
	for rows.Next() {
		var aggregateType, channel sql.NullString
		if err := rows.Scan(&aggregateType, &channel); err != nil {
			return closeRows(rows, err)
		}
		count++
		// 一份声明最多1024个类型，额外去重对不可能全部合法；SQL投影限制返回原文，不按表规模保留材料。
		if count > naoutbox_core.MaxChannelRoutes || !aggregateType.Valid || !channel.Valid || !naoutbox_core.ValidChannelName(channel.String) {
			return closeRows(rows, ErrMode)
		}
		expected, err := policy.routes.Resolve(aggregateType.String)
		if err != nil || expected != channel.String {
			// 未列出类型只能global，不能因lane名称合法就接纳另一个策略留下的事件。
			return closeRows(rows, ErrMode)
		}
	}
	if err := closeRows(rows, rows.Err()); err != nil {
		return err
	}
	for _, aggregateType := range policy.keys {
		channel, err := policy.routes.Resolve(aggregateType)
		if err != nil {
			return err
		}
		if channel == naoutbox_core.DefaultChannel {
			continue
		}
		var mismatch bool
		if err := conn.QueryRowContext(ctx, mismatchedStoredChannel, aggregateType, channel).Scan(&mismatch); err != nil {
			return err
		}
		if mismatch {
			// 已有global或其它lane历史与当前声明冲突，不能以当前没有积压为由重新解释原事件身份。
			return ErrMode
		}
	}
	return nil
}
