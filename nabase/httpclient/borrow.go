package httpclient

import (
	"context"

	"nasa/natelemetry"
)

// CallAdmission 核验借用句柄本次发送的宿主业务资格，接收原调用的总期限。
// 实现必须同步完成，不跨过此回调保存发起请求的资格，也不在其中执行 HTTP 操作。
type CallAdmission func(context.Context) error

// RecorderAdmission 同步核验原调用资格，可同时借入宿主记录器。归还回调在本次调用的跨度完成后执行。
// 可返回零值记录器沿用调用上下文。受理检查不得执行 HTTP 或保留发送资格。
type RecorderAdmission func(context.Context) (natelemetry.SpanRecorder, func(), error)

// BorrowWithAdmission 业务作用：交付共享 HTTP 池的受限业务句柄，所有普通、发现及类型化请求统一经过宿主门禁。
// 参数说明：
// - admission：每次请求真实额度取得后执行一次的宿主准入检查。
// 返回：使用原客户端状态和独立准入的调用句柄，物理停止权仍在原客户端。无效句柄或替换既有借用门禁时拒绝。
func (c *Client) BorrowWithAdmission(admission CallAdmission) (*Client, error) {
	if admission == nil {
		return nil, ErrClient
	}
	return c.BorrowWithRecorderAdmission(func(ctx context.Context) (natelemetry.SpanRecorder, func(), error) {
		return natelemetry.SpanRecorder{}, nil, admission(ctx)
	})
}

// BorrowWithRecorderAdmission 业务作用：共享原 HTTP 池并把宿主准入及记录器借用纳入每次调用的真实责任。
// 参数说明：
// - admission：取得调用额度后同步复验宿主资格，可交付原记录器与对应归还回调。
// 返回：可执行原客户端各类请求的业务句柄。无效或已有门禁时拒绝，移交的归还回调在终态及跨度完成后执行一次。
func (c *Client) BorrowWithRecorderAdmission(admission RecorderAdmission) (*Client, error) {
	if c == nil || c.state == nil || c.admission != nil || admission == nil {
		return nil, ErrClient
	}
	return &Client{
		state:     c.state,
		admission: admission,
	}, nil
}
