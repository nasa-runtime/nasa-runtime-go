package natxsqlite

import "context"

// OwnedStreamConfig的回调在原单次生命周期内执行，不授予connection或owner，须同步结束且不能等待本流自身完成。
type OwnedStreamConfig struct {
	Observer          *StatementObserver
	OnEntered         func(context.Context) error
	OnNativeCompleted func(context.Context, StatementReport)
}

type ownedStreamCompletionContext struct {
	context.Context
	scope context.Context
}

// Value 业务作用：完成观察保留标准取消树及原已封闭SQL域，观察阶段不能重新借用或恢复旧连接资格。
// 参数说明：
// - key：标准context内部键或原固定SQL域标记，不查询原请求可变Value。
// 返回：私有标准context值优先，否则读取原封闭借用的值；不交付连接或创建新执行域。
func (c ownedStreamCompletionContext) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.scope.Value(key)
}
