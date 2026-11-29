package httpclient

import (
	"context"
	"net/http"
)

// StatusHandler替代本次调用默认的2xx裁决，不影响其他并发调用。
type StatusHandler func(context.Context, int) error

type CallOptions struct {
	Status StatusHandler
}

// DoHeaders 业务作用：向以状态和响应头确认的端点发送一次请求，保留实际响应关闭责任。
// 参数说明：
// - ctx：选址、网络传输及响应关闭的预算。
// - request：已经冻结的业务请求。
// 返回：原状态及响应头，Body 和 Trailers 为空。协议、非2xx与关闭错误沿统一分类，完整头已取得时保留该证据。
func (c *Client) DoHeaders(ctx context.Context, request *Request) (*Response, error) {
	return c.execute(ctx, callPlan{
		request:     request,
		headersOnly: true,
	})
}

// DoWithOptions 业务作用：为一次原始请求显式选择状态裁决，不使用共享可变hook或隐式调用上下文。
// 参数说明：
// - ctx：包含状态回调的总调用父上下文。
// - request：已冻结且可并发复用的业务请求。
// - options：按值保留的本次选项；Status为空时仅2xx成功，非空时由其返回值裁决所有完整状态。
// 返回：完整响应及失败类别；回调异常返回ErrStatus，回调阻塞期间仍保留额度，回调后复验取消。
func (c *Client) DoWithOptions(ctx context.Context, request *Request, options CallOptions) (*Response, error) {
	return c.execute(ctx, callPlan{
		request: request,
		status:  options.Status,
	})
}

// preparePost 业务作用：在编码前验证POST目标及业务头，防止错误目标仍触发业务编码副作用或重复正文来源。
// 参数说明：
// - config：POST目标及显式头；Method为空或POST，Body必须为空。
// - contentType：便利调用固定的媒体类型。
// 返回：冻结的请求基础；歧义输入、已有Content-Type冲突或非法请求拒绝，默认User-Agent由统一冻结入口生成。
func preparePost(config RequestConfig, contentType string) (*Request, error) {
	if config.Method != "" && config.Method != http.MethodPost || len(config.Body) != 0 {
		return nil, ErrRequest
	}
	config.Method = http.MethodPost
	request, err := NewRequest(config)
	if err != nil {
		return nil, err
	}
	values, exists := request.state.headers["Content-Type"]
	if exists && (len(values) != 1 || values[0] != contentType) {
		return nil, ErrRequest
	}
	if !exists {
		request.state.headers.Set("Content-Type", contentType)
		headers, err := freezeHeaders(request.state.headers)
		if err != nil {
			return nil, err
		}
		request.state.headers = headers
	}
	return request, nil
}
