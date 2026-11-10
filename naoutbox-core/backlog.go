package naoutbox_core

import "context"

// DurableOutboxBacklog提供持久后端的只读积压观测，不授予投递权威、配额或删除资格。
type DurableOutboxBacklog interface {
	// PendingCount 业务作用：观察仍可投递且非死信的持久积压，供监控与恢复判断参考。
	// 参数说明：
	// - ctx：原读取预算或后端允许的活跃同源事务context。
	// 返回：非负数量及读取结果；可见性沿后端事务隔离，错误不能解释为空积压。
	PendingCount(ctx context.Context) (uint64, error)
	// DeadCount 业务作用：观察持久死信集合大小，不改变事件或授权回放。
	// 参数说明：
	// - ctx：原读取预算或活跃同源事务context。
	// 返回：非负死信数；后端失败必须保留错误，不能以零值伪装读取成功。
	DeadCount(ctx context.Context) (uint64, error)
	// OldestPendingAgeMS 业务作用：按固定事件类型观察最老待投事件的数据库年龄，不从正文推导合同名。
	// 参数说明：
	// - ctx：原读取预算或活跃同源事务context。
	// - eventType：受信事件合同名，按后端声明的精确匹配规则查询。
	// 返回：数据库时钟计算的非负毫秒数，无匹配或未来时刻为0；无能力或读取失败返回错误。
	OldestPendingAgeMS(ctx context.Context, eventType string) (uint64, error)
}

// DurableOutboxChannelBacklog只观察精确持久lane，不授予claim、配额、删除或路由变更资格。
type DurableOutboxChannelBacklog interface {
	// PendingCountChannel 业务作用：读取单个固定lane当前可投递且非死信的数量，供积压监控参考。
	// 参数说明：
	// - ctx：原读取预算或后端允许的活跃同源事务context。
	// - channel：符合ValidChannelName边界的精确lane，不支持通配或归一化。
	// 返回：当前事务可见的非负数量，无匹配为0；读取失败必须保留错误，不能当作空积压。
	PendingCountChannel(ctx context.Context, channel string) (uint64, error)
}
