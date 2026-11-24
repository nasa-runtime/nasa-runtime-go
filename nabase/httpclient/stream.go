package httpclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
)

// StreamConsumer 在原外部 HTTP 调用内同步读取成功响应流，可以在流尚未结束时返回。
type StreamConsumer func(ctx context.Context, body io.Reader) error

// DoExternalStream 业务作用：在显式固定目标上按原 HTTP 期限和字节预算同步接收成功响应流。
// 参数说明：
// - ctx：整个调用的原期限，覆盖同步消费及实际关闭。
// - request：明确 External 的原冻结请求。
// - consume：同步读取响应正文的回调，只在本次调用内使用 reader，可在所需数据到齐时返回。
// 返回：实际资源退出后的响应和错误。成功响应流由回调消费，非成功响应沿用有界状态契约。
func (c *Client) DoExternalStream(ctx context.Context, request *Request, consume StreamConsumer) (*Response, error) {
	if request == nil || request.state == nil || request.state.kind != TargetExternal || consume == nil {
		return nil, ErrRequest
	}
	return c.execute(ctx, callPlan{
		request: request,
		stream:  consume,
	})
}

// readStreamResponse 业务作用：在响应头校验后应用有界流消费，保留原请求对正文关闭的所有权。
// 参数说明：
// - ctx：原 HTTP 调用的绝对预算。
// - raw：实际传输返回的成功 HTTP 响应，正文由原调用负责关闭。
// - limit：成功流累计可消费字节上限。
// - consume：在当前调用栈内读取正文的回调。
// 返回：经校验的状态和响应头。完整消费后可取得合法尾部；提前返回时接收部分正文不被保存。
func readStreamResponse(ctx context.Context, raw *http.Response, limit int, consume StreamConsumer) (*Response, error) {
	headerBudget := responseHeaderBudget{}
	headers, err := freezeResponseHeaders(raw.Header, &headerBudget)
	if err != nil {
		return nil, err
	}
	response := &Response{
		StatusCode: raw.StatusCode,
		Proto:      strings.Clone(raw.Proto),
		Headers:    headers,
	}
	if err := ctx.Err(); err != nil {
		return response, newCallError(ErrContext, err)
	}
	reader := &boundedStream{
		body: responseReader{
			ctx:    ctx,
			reader: raw.Body,
		},
		remaining: limit,
	}
	consumeErr := consume(ctx, reader)
	if reader.overflow {
		return response, ErrResponseLimit
	}
	if cause := ctx.Err(); cause != nil {
		return response, newCallError(ErrContext, errors.Join(consumeErr, cause))
	}
	if consumeErr != nil {
		return response, newCallError(ErrResponse, consumeErr)
	}
	if reader.eof {
		// Watch 等调用可提前结束，只在实际读至 EOF 后才读取可能在流尾更新的尾部。
		response.Trailers, err = freezeResponseHeaders(raw.Trailer, &headerBudget)
	}
	return response, err
}

type boundedStream struct {
	body      responseReader
	remaining int
	overflow  bool
	eof       bool
}

// Read 业务作用：整个成功流共用正文额度，在额度边界区分正常 EOF 和超限。
// 参数说明：
// - target：回调提供的本次读取缓冲区。
// 返回：实际可消费的字节及读取状态。用于确认超限的额外字节不交给调用方。
func (r *boundedStream) Read(target []byte) (int, error) {
	if len(target) == 0 {
		return 0, nil
	}
	if r.overflow {
		return 0, ErrResponseLimit
	}
	if r.eof {
		return 0, io.EOF
	}
	if r.remaining == 0 {
		var extra [1]byte
		n, err := r.body.Read(extra[:])
		if n != 0 {
			r.overflow = true
			return 0, ErrResponseLimit
		}
		r.eof = err == io.EOF
		return 0, err
	}
	n, err := r.body.Read(target[:min(len(target), r.remaining)])
	r.remaining -= n
	r.eof = err == io.EOF
	return n, err
}
