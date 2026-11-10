package naoutbox_pgsql

import (
	"context"
	"strings"

	"nasa/naoutbox-core"
)

const pollChannelDispatch = `SELECT id,
 CASE WHEN octet_length(event_id) BETWEEN 1 AND 128 THEN event_id ELSE NULL END,
 CASE WHEN octet_length(aggregate_type) BETWEEN 1 AND 128 THEN aggregate_type ELSE NULL END,
 CASE WHEN octet_length(aggregate_id) BETWEEN 1 AND 190 THEN aggregate_id ELSE NULL END,
 CASE WHEN octet_length(event_type) BETWEEN 1 AND 128 THEN event_type ELSE NULL END,
 CASE WHEN octet_length(payload)<=$1 THEN payload ELSE NULL END,octet_length(payload),
 CASE WHEN octet_length(traceparent) BETWEEN 1 AND 64 THEN traceparent ELSE NULL END,traceparent IS NOT NULL,
 CASE WHEN octet_length(tenant) BETWEEN 1 AND 256 THEN tenant ELSE NULL END
 FROM public.outbox_event WHERE channel=$3 AND NOT dispatched AND NOT dead ORDER BY id ASC LIMIT $2 FOR UPDATE`

// PostgreSQLLaneDispatcher固定单lane及原来源，副本共享唯一轮次，不创建续租或后台发布任务。
type PostgreSQLLaneDispatcher struct {
	dispatcher *PostgreSQLDispatcher
}

// dispatchAuthority 业务作用：将冻结协议转换为共享owner主键，区分未分片global与lane模式的global回退。
// 参数说明：
// - channel：空串选择未分片协议，其余为固定lane。
// 返回：固定owner_role及精确lane，只作本地解析，不授予租约。
func dispatchAuthority(channel string) (string, string) {
	if channel == "" {
		return "dispatch-global", naoutbox_core.DefaultChannel
	}
	return "dispatch-lane", channel
}

// NewPostgreSQLLaneDispatcher 业务作用：在已安装lane策略的进程中准备单通道租约投递，不混用global owner角色。
// 参数说明：
// - ctx：独立准备原预算。
// - config：同代际原来源与有界批次配置。
// - channel：核心名称边界内的精确lane，不支持通配或归一化。
// 返回：核对事件与owner表后的单轮执行器；非法名称、未开启lane策略或历史冲突拒绝。
func NewPostgreSQLLaneDispatcher(ctx context.Context, config DispatcherConfig, channel string) (*PostgreSQLLaneDispatcher, error) {
	if !naoutbox_core.ValidChannelName(channel) {
		observeConfiguration(false)
		return nil, reject(ctx, ErrInvalid)
	}
	dispatcher, err := newPostgreSQLDispatcher(ctx, config, strings.Clone(channel))
	if err != nil {
		return nil, err
	}
	return &PostgreSQLLaneDispatcher{dispatcher: dispatcher}, nil
}

// DispatchBatch 业务作用：在固定lane的持久租约及fencing下保序发布，原子确认真实接纳的精确前缀。
// 参数说明：
// - ctx：整轮原预算，不为控制事务或单条发布续期。
// - publisher：同步下游入口，明确接纳或业务去重后才返回nil。
// - limit：1至准备时MaxBatch的最多候选数。
// 返回：接纳与整前缀COMMIT确认分别计数；失权或提交未知不虚构确认，不自动重发。
func (d *PostgreSQLLaneDispatcher) DispatchBatch(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int) (DispatchResult, error) {
	if d == nil || d.dispatcher == nil {
		return DispatchResult{}, ErrInvalid
	}
	return d.dispatcher.DispatchBatch(ctx, publisher, limit)
}

// DispatchBatchWithDLT 业务作用：显式允许本lane首个确定性失败消耗预算并离开待投集合，接受后续事件越过该位置的取舍。
// 参数说明：
// - ctx：原轮次总预算，不为失败事务或日志续期。
// - publisher：同步发布端，未知或瞬态结果须保留Transient。
// - limit：1至准备时MaxBatch的最多候选数。
// - maxAttempts：1至2147483647的确定性失败阈值，共享参与者须采用一致策略。
// 返回：原成功前缀与首错；计数及死信仅在原lane的fenced事务COMMIT确认后交付，失权或未知提交不虚构确认。
func (d *PostgreSQLLaneDispatcher) DispatchBatchWithDLT(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int, maxAttempts int) (DispatchResult, error) {
	if d == nil || d.dispatcher == nil {
		return DispatchResult{}, ErrInvalid
	}
	return d.dispatcher.DispatchBatchWithDLT(ctx, publisher, limit, maxAttempts)
}

// InFlight 业务作用：观察固定lane轮次真实责任，包含无数据库事务的外部发布、defer与最终日志。
// 参数说明: 无。
// 返回：尚有轮次未退出时1，其余含零值为0；不是原SQL来源短事务数。
func (d *PostgreSQLLaneDispatcher) InFlight() int {
	if d == nil {
		return 0
	}
	return d.dispatcher.InFlight()
}

// String 业务作用：默认诊断不展开lane、owner或来源材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d PostgreSQLLaneDispatcher) String() string {
	return "naoutbox_pgsql.PostgreSQLLaneDispatcher"
}

// GoString 业务作用：详细格式化同样保留控制权威与持久材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d PostgreSQLLaneDispatcher) GoString() string {
	return d.String()
}
