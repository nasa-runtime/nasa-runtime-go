package httpclient

import "context"

// CallAdmission 核验借用句柄本次发送的宿主业务资格，接收原调用的总期限。
// 实现必须同步完成，不跨过此回调保存发起请求的资格，也不在其中执行 HTTP 操作。
type CallAdmission func(context.Context) error

// BorrowWithAdmission 业务作用：交付共享 HTTP 池的受限业务句柄，所有普通、发现及类型化请求统一经过宿主门禁。
// 参数说明：
// - admission：每次请求真实额度取得后执行一次的宿主准入检查。
// 返回：使用原客户端状态和独立准入的调用句柄，物理停止权仍在原客户端。无效句柄或替换既有借用门禁时拒绝。
func (c *Client) BorrowWithAdmission(admission CallAdmission) (*Client, error) {
	if c == nil || c.state == nil || c.admission != nil || admission == nil {
		return nil, ErrClient
	}
	return &Client{
		state:     c.state,
		admission: admission,
	}, nil
}
