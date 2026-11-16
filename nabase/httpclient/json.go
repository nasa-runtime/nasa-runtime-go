package httpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
)

type JSONResponse[T any] struct {
	Response *Response
	Value    T
	Decoded  bool
}

// DoJSON 业务作用：在原始请求的同一额度内解码一个完整JSON值，保留原始响应与解码是否完成的独立事实。
// 参数说明：
// - ctx：包含发送、状态裁决及JSON回调的总预算父上下文。
// - client：明确选定的共享客户端。
// - request：冻结的普通或服务请求。
// - options：本次独立状态处理规则。
// 返回：已知原始响应及成功解码值；空正文、无效或多个JSON值明确失败，拒绝状态时不解码。Close失败仍保留已完成的解码事实。
func DoJSON[T any](ctx context.Context, client *Client, request *Request, options CallOptions) (*JSONResponse[T], error) {
	return executeJSON[T](ctx, client, callPlan{
		request: request,
		status:  options.Status,
	})
}

// GetJSON 业务作用：通过统一普通或lb目标入口执行GET并在真实调用内解码响应。
// 参数说明：
// - ctx：本次总调用父上下文。
// - client：明确选定的共享客户端。
// - target：普通HTTP(S)或lb目标，场景解释规则与Get一致。
// - options：本次状态裁决。
// 返回：完整原始响应和JSON解码事实；非法目标不发送，其他失败按统一错误分类交付。
func GetJSON[T any](ctx context.Context, client *Client, target string, options CallOptions) (*JSONResponse[T], error) {
	request, err := NewRequest(RequestConfig{URL: target})
	if err != nil {
		return nil, err
	}
	return DoJSON[T](ctx, client, request, options)
}

// PostJSON 业务作用：在取得真实调用额度后编码POST正文，并使用相同额度完成选址、发送与类型化响应解码。
// 参数说明：
// - ctx：包含编码及业务MarshalJSON、UnmarshalJSON的总预算父上下文。
// - client：明确选定的共享客户端。
// - config：普通或服务POST意图，Body必须为空，已有Content-Type只能为application/json。
// - payload：业务JSON输入图；直到调用返回前不得并发修改，图大小及自定义编码器内部资源由业务约束。
// - options：本次状态裁决。
// 返回：原始响应及解码事实；编码错误、超限或取消不发送，编码回调尚未退出时不会提前归还额度。
func PostJSON[T any](ctx context.Context, client *Client, config RequestConfig, payload any, options CallOptions) (*JSONResponse[T], error) {
	return executeJSON[T](ctx, client, callPlan{
		status: options.Status,
		prepare: func(ctx context.Context, limit int) (*Request, error) {
			request, err := preparePost(config, "application/json")
			if err != nil {
				return nil, err
			}
			writer := &encodingWriter{limit: limit}
			if err := json.NewEncoder(writer).Encode(payload); err != nil {
				return nil, newCallError(ErrEncode, errors.Join(err, ctx.Err()))
			}
			request.state.body = writer.data
			return request, nil
		},
	})
}

// executeJSON 业务作用：把JSON结果的发布置于完整解码及总期限复验之后，避免零值被误当成成功响应。
// 参数说明：
// - ctx：业务总调用父上下文。
// - client：选定的共享客户端。
// - operation：本次私有请求与状态计划，不含跨调用共享状态。
// 返回：原始响应存在时总是保留它；只有唯一JSON值成功且回调后未取消时Decoded为真，错误时Value保持零值。
func executeJSON[T any](ctx context.Context, client *Client, operation callPlan) (*JSONResponse[T], error) {
	result := &JSONResponse[T]{}
	operation.consume = func(ctx context.Context, response *Response) error {
		if err := ctx.Err(); err != nil {
			return newCallError(ErrContext, err)
		}
		if len(bytes.TrimSpace(response.Body)) == 0 {
			return ErrEmptyResponse
		}
		decoder := json.NewDecoder(bytes.NewReader(response.Body))
		var value T
		if err := decoder.Decode(&value); err != nil {
			return newCallError(ErrDecode, errors.Join(err, ctx.Err()))
		}
		var extra json.RawMessage
		if err := decoder.Decode(&extra); err != io.EOF {
			return newCallError(ErrDecode, errors.Join(err, ctx.Err()))
		}
		if err := ctx.Err(); err != nil {
			return newCallError(ErrContext, err)
		}
		// 解码完成且总期限仍有效后再发布，失败不能通过部分赋值伪装成可用业务值。
		result.Value, result.Decoded = value, true
		return nil
	}
	response, err := client.execute(ctx, operation)
	if response == nil {
		return nil, err
	}
	result.Response = response
	return result, err
}

type encodingWriter struct {
	data  []byte
	limit int
}

// Write 业务作用：限制JSON编码完成后由组件保留并发送的字节，不把编码器的单次大写入变成无界正文。
// 参数说明：
// - data：标准编码器提供的本次输出，自定义编码器的内部资源仍由业务负责。
// 返回：预算内完整保留；超限不保留本次数据并返回ErrEncode，不截断为可发送JSON。
func (w *encodingWriter) Write(data []byte) (int, error) {
	if len(data) > w.limit-len(w.data) {
		return 0, ErrEncode
	}
	w.data = append(w.data, data...)
	return len(data), nil
}

// String 业务作用：JSON结果默认格式化不展开业务值与原始响应。
// 参数说明: 无。
// 返回：固定类型摘要，业务字段仅通过显式访问交付。
func (r JSONResponse[T]) String() string {
	return "httpclient.JSONResponse"
}

// GoString 业务作用：详细格式化保持JSON业务值不透明。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r JSONResponse[T]) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式展开解码后的业务对象。
// 参数说明: 无。
// 返回：固定摘要，原始响应和业务值均不作为日志字段发布。
func (r JSONResponse[T]) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
