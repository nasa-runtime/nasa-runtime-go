package naaudit

// AuditWriteError使普通错误摘要保持固定分类，原写入或事务证据只供宿主显式核对。
type AuditWriteError struct {
	cause error
}

// NewAuditWriteError 业务作用：保留原失败证据并阻止SQL、认证材料或审计正文进入默认诊断。
// 参数说明：
// - cause：原写入原因或明确事务阶段，本构造器不调用其任何方法。
// 返回：固定ErrWrite分类的错误；不把原因文本解释为重试、提交成功或输入确认权限。
func NewAuditWriteError(cause error) *AuditWriteError {
	return &AuditWriteError{cause: cause}
}

// Error 业务作用：让错误和空接收者默认输出固定安全摘要。
// 参数说明: 无。
// 返回：不包含原材料的ErrWrite文本。
func (e *AuditWriteError) Error() string {
	return ErrWrite.Error()
}

// String 业务作用：值形式的普通格式化同样隐藏原原因与审计正文。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e AuditWriteError) String() string {
	return ErrWrite.Error()
}

// GoString 业务作用：详细格式化不展开原错误链或调用宿主格式化方法。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e AuditWriteError) GoString() string {
	return ErrWrite.Error()
}

// Unwrap 业务作用：向授权宿主保留原写入失败及事务阶段，不自行遍历或输出。
// 参数说明: 无。
// 返回：原cause；空接收者为nil。
func (e *AuditWriteError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：识别固定审计写入未确认分类，不把任意原因遍历当作普通诊断的一部分。
// 参数说明：
// - target：调用者需要识别的错误类别。
// 返回：ErrWrite为true，其它原证据由宿主显式读取。
func (e *AuditWriteError) Is(target error) bool {
	return target == ErrWrite
}
