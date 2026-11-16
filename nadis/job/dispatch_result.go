package job

import "log/slog"

// Description 业务作用：显式交付冻结消息坐标及调用事实，便于宿主核对已接管消息而不改写原责任。
// 参数说明: 无。
// 返回：独立值副本；空或零句柄拒绝，Received只表示消息读取事实，不证明Handler成功或持久完成。
func (r *DispatchResult) Description() (DispatchResultDescription, error) {
	if r == nil || !r.valid {
		return DispatchResultDescription{}, ErrDispatchUnknown
	}
	return r.description, nil
}

// Execution 业务作用：交付本次真实委托的Handler领取、业务及完成回执，保持已知事实与错误分离。
// 参数说明: 无。
// 返回：独立外层值及原不可变回执引用；未调用Handler时可为空，须结合Description及Start判断。不授予新执行权。
func (r *DispatchResult) Execution() (HandlerExecutionResult, error) {
	if r == nil || !r.valid {
		return HandlerExecutionResult{}, ErrDispatchUnknown
	}
	return r.execution, nil
}

// Deferral 业务作用：显式交付未开始业务的普通延后回执，避免从无Handler调用推断消息已被丢弃。
// 参数说明: 无。
// 返回：原完整延后回执；没有执行延后时为nil，空或零结果句柄拒绝。不触发重新派发或自动重试。
func (r *DispatchResult) Deferral() (*RunDeferResult, error) {
	if r == nil || !r.valid {
		return nil, ErrDispatchUnknown
	}
	return r.deferral, nil
}

// String 业务作用：默认格式化不展开消息、Run或Worker坐标。
// 参数说明: 无。
// 返回：固定消费结果类别摘要。
func (r DispatchResult) String() string {
	return "job.DispatchResult"
}

// GoString 业务作用：详细格式化仍要求显式读取消息事实。
// 参数说明: 无。
// 返回：固定类别摘要。
func (r DispatchResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开读取或业务回执材料。
// 参数说明: 无。
// 返回：固定字符串属性，不读取数据库或调用业务。
func (r DispatchResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
