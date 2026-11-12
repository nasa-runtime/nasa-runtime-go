package namapper_core

import "log/slog"

// CacheSQLJSONValue 保存受检JSON值，只有显式JSON参数声明才能把它转换为实际SQL文本。
type CacheSQLJSONValue struct {
	state *cacheArgState
}

// NewCacheSQLJSONValue 业务作用：固定已受检JSON值的原材料，使SQL正文与缓存身份不经过第二次宿主序列化。
// 参数说明：
// - value：本包标量、列表或对象构造器产生的不可变CacheArg，沿用其字节、深度和节点预算。
// 返回：不公开JSON材料的独立值句柄；nil或零值参数拒绝，不执行SQL、不调用宿主转换。
func NewCacheSQLJSONValue(value *CacheArg) (CacheSQLJSONValue, error) {
	if value == nil || value.state == nil {
		return CacheSQLJSONValue{}, ErrCacheSQLBindingType
	}
	return CacheSQLJSONValue{state: value.state}, nil
}

// String 业务作用：默认格式化不泄露待绑定JSON、标量文本或其摘要。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v CacheSQLJSONValue) String() string {
	return "namapper_core.CacheSQLJSONValue"
}

// GoString 业务作用：详细格式化同样保持原JSON材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v CacheSQLJSONValue) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历JSON值或缓存身份。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v CacheSQLJSONValue) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
