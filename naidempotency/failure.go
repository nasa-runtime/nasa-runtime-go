package naidempotency

type storeFailure struct {
	kind  error
	cause error
}

// Error 业务作用：固定输出失败分类，不展开后端或连接材料。
// 参数说明: 无。
// 返回：安全摘要；原错误证据仅经Unwrap读取。
func (e *storeFailure) Error() string {
	return e.kind.Error()
}

// Unwrap 业务作用：保留授权调用方识别原后端裁决的能力。
// 参数说明: 无。
// 返回：原错误链，宿主自行决定是否允许对外输出。
func (e *storeFailure) Unwrap() error {
	return e.cause
}

// Is 业务作用：使固定后端分类和原失败证据可分别匹配。
// 参数说明：
// - target：调用者匹配的固定错误。
// 返回：当前固定分类相同时true，原原因继续由errors.Is沿Unwrap检查。
func (e *storeFailure) Is(target error) bool {
	return target == e.kind
}

// GoString 业务作用：避免详细格式化展开私有后端错误。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e *storeFailure) GoString() string {
	return e.Error()
}
