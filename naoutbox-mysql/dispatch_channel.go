package naoutbox_mysql

import (
	"context"
	"strings"

	"nasa/naoutbox-core"
)

const claimChannelDispatch = `SELECT GET_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE(),':',?),256),0)`
const checkChannelDispatch = `SELECT IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE(),':',?),256))=CONNECTION_ID()`
const pollChannelDispatch = `SELECT id,event_id,aggregate_type,aggregate_id,event_type,
 IF(OCTET_LENGTH(payload)<=?,payload,NULL),OCTET_LENGTH(payload),traceparent,tenant
 FROM outbox_event WHERE BINARY channel=BINARY ? AND dispatched=0 AND dead=0 ORDER BY id ASC LIMIT ?`
const markChannelDispatched = `UPDATE outbox_event SET dispatched=1,dispatched_at=CURRENT_TIMESTAMP
 WHERE dispatched=0 AND dead=0 AND id=? AND BINARY event_id=BINARY ? AND BINARY channel=BINARY ?
 AND IS_USED_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE(),':',?),256))=CONNECTION_ID()`

// MySQLLaneDispatcher固定单lane与原来源，值副本共享唯一轮次资格；不同实例仍由数据库锁串行化。
type MySQLLaneDispatcher struct {
	dispatcher *MySQLDispatcher
}

// NewMySQLLaneDispatcher 业务作用：在已开启lane协议的冻结进程中准备单通道投递，包含使用独立锁的global回退通道。
// 参数说明：
// - ctx：独立准备原预算，不接受SQL作用域。
// - config：同代际来源与原生会话及有限批次预算。
// - channel：符合核心名称边界的精确lane，不支持通配或归一化。
// 返回：只持有单lane的无后台执行器；未声明lane模式、非法名称或持久事实冲突拒绝。
func NewMySQLLaneDispatcher(ctx context.Context, config DispatcherConfig, channel string) (*MySQLLaneDispatcher, error) {
	if !naoutbox_core.ValidChannelName(channel) {
		observeConfiguration(false)
		return nil, reject(ctx, ErrInvalid)
	}
	dispatcher, err := newMySQLDispatcher(ctx, config, strings.Clone(channel))
	if err != nil {
		return nil, err
	}
	return &MySQLLaneDispatcher{dispatcher: dispatcher}, nil
}

// DispatchBatch 业务作用：只取得固定lane的共享锁并保序发布其有限前缀，不阻塞其它lane的独立轮次。
// 参数说明：
// - ctx：原轮次总期限，覆盖取池、claim、SQL、发布、确认与实际退役。
// - publisher：仅在下游接纳或业务去重确认后返回nil的同步入口。
// - limit：1至准备时MaxBatch的最大候选数。
// 返回：下游接纳与数据库确认分别计数；未取得锁不发布，任何未确认前缀均可能再次投递。
func (d *MySQLLaneDispatcher) DispatchBatch(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int) (DispatchResult, error) {
	if d == nil || d.dispatcher == nil {
		return DispatchResult{}, ErrInvalid
	}
	return d.dispatcher.DispatchBatch(ctx, publisher, limit)
}

// DispatchBatchWithDLT 业务作用：显式允许本lane首个确定性失败消耗预算并离开待投集合，接受同lane后续事件越过它的取舍。
// 参数说明：
// - ctx：原轮次总期限，不为失败计数或确认续期。
// - publisher：同步发布端，未知或瞬态结果必须保留Transient语义。
// - limit：1至准备时MaxBatch的最多候选数。
// - maxAttempts：1至2147483647的确定性失败轮次阈值，共享参与者须采用一致策略。
// 返回：原成功前缀及首错；只有原lane锁下精确计数更新确认后才交付FailedAttempts和DeadLettered。
func (d *MySQLLaneDispatcher) DispatchBatchWithDLT(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int, maxAttempts int) (DispatchResult, error) {
	if d == nil || d.dispatcher == nil {
		return DispatchResult{}, ErrInvalid
	}
	return d.dispatcher.DispatchBatchWithDLT(ctx, publisher, limit, maxAttempts)
}

// InFlight 业务作用：观察本lane执行器及其副本尚未退出的真实轮次责任。
// 参数说明: 无。
// 返回：取池、发布、确认、退役或最终日志未退出时1，其余含零值为0。
func (d *MySQLLaneDispatcher) InFlight() int {
	if d == nil {
		return 0
	}
	return d.dispatcher.InFlight()
}

// String 业务作用：默认诊断不展开固定lane、SQL来源或其它材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d MySQLLaneDispatcher) String() string {
	return "naoutbox_mysql.MySQLLaneDispatcher"
}

// GoString 业务作用：详细格式化同样保留路由材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d MySQLLaneDispatcher) GoString() string {
	return d.String()
}
