// Package nabase 提供通用响应结构，日期工具由 nabase/date 子包提供。
// 响应中的可选字段保留缺失与空值的区别；本包不创建连接或后台任务。
package nabase

// BaseResponse 是泛型响应壳；T 为 data 的具体类型。
// 对应 Rust 的 BaseResponse<T>，用 Go 1.18+ 泛型表达。
type BaseResponse[T any] struct {
	// Code 业务状态码：200 成功，非 200 失败。始终序列化（不加 omitempty）。
	Code int `json:"code"`
	// Msg 提示信息；nil → 省略。用指针以区分「无」与「空字符串」。
	Msg *string `json:"msg,omitempty"`
	// Aes 需要加密时返回的 AES 密钥；nil → 省略。
	Aes *string `json:"aes,omitempty"`
	// Data 具体数据；nil → 省略。用 *T 保证零值（如 0）也能被序列化出来。
	Data *T `json:"data,omitempty"`
}

// Ok 构造成功响应：code=200，携带 data（对照 Rust ok / Java success）。
// 注意：取 data 的地址放入 *T，因此即便 data 是零值也会序列化为 "data":<零值>。
func Ok[T any](data T) BaseResponse[T] {
	return BaseResponse[T]{
		Code: 200,
		Data: &data, // 取址：保证零值 data 不被 omitempty 吞掉
	}
}

// Err 构造失败响应：指定 code + msg，无 data（对照 Rust err / Java error）。
// data 字段保持 nil，序列化时省略。
func Err[T any](code int, msg string) BaseResponse[T] {
	return BaseResponse[T]{
		Code: code,
		Msg:  &msg, // 取址放入 *string，使 msg 一定出现在输出里
	}
}

// WithAes 链式设置 AES 密钥并返回自身（对照 Rust with_aes / Java setAes）。
// 用于需要对响应体加密的场景：把密钥随响应一起下发。
func (r BaseResponse[T]) WithAes(aes string) BaseResponse[T] {
	r.Aes = &aes
	return r
}
