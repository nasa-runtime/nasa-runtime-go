package nanacos

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"net/url"

	"nasa/nabase/httpclient"
)

const (
	adminInstancePath = "/v3/admin/ns/instance"
	adminServicePath  = "/v3/admin/ns/service"
)

// adminEvidence 业务作用：从同一命名权威的管理端读取会对发现客户端隐藏的实例属性。
// 参数说明：
// - ctx：本轮确权及后续原操作的共同期限。
// - path：固定管理接口路径。
// - values：原作用域，显式声明实例范围或精确端点。
// 返回：可独立核对的状态码和结构化应答。鉴权失败、传输失败或结构不完整时拒绝使用证据。
func (c *Client) adminEvidence(ctx context.Context, path string, values url.Values) (int, namingResponse, error) {
	var evidence namingResponse
	token, credential, err := c.namingAuthorization(ctx)
	if err != nil {
		return 0, evidence, err
	}
	headers := nacosHeaders(c.userAgent)
	if token != "" {
		headers.Set("accessToken", token)
	}
	req, err := httpclient.NewRequest(httpclient.RequestConfig{
		Method:           http.MethodGet,
		URL:              c.requestURL(path),
		External:         true,
		Query:            values,
		Headers:          headers,
		MaxResponseBytes: c.responseLimit,
	})
	if err != nil {
		return 0, evidence, ErrRequest
	}
	response, err := c.http.DoWithOptions(ctx, req, httpclient.CallOptions{
		Status: func(_ context.Context, status int) error {
			switch status {
			case http.StatusOK, http.StatusBadRequest, http.StatusNotFound:
				return nil
			default:
				return ErrRequest
			}
		},
	})
	if err := ctx.Err(); err != nil {
		return 0, evidence, errors.Join(ErrRequest, err)
	}
	if response != nil && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
		c.revokeNamingCredential(credential)
		return 0, evidence, ErrAuthentication
	}
	if errors.Is(err, httpclient.ErrResponseLimit) {
		return 0, evidence, errors.Join(ErrRequest, httpclient.ErrResponseLimit)
	}
	if err != nil || response == nil {
		return 0, evidence, ErrRequest
	}
	if json.Unmarshal(response.Body, &evidence) != nil || evidence.Code == nil {
		return 0, evidence, ErrResponse
	}
	if err := ctx.Err(); err != nil {
		return 0, evidence, errors.Join(ErrRequest, err)
	}
	switch *evidence.Code {
	case 401, 403, 10001:
		c.revokeNamingCredential(credential)
		return 0, evidence, ErrAuthentication
	}
	return response.StatusCode, evidence, nil
}

// adminAddress 业务作用：只有携带完整管理属性的记录才能用于证明端点占用或原 owner 的状态。
// 参数说明：
// - row：同次管理接口交付的原实例记录。
// 返回：规范地址或管理证据错误。字段缺失不能转为已禁用、已缺席或临时实例。
func adminAddress(row instanceResponse) (netip.AddrPort, error) {
	ip, err := netip.ParseAddr(row.IP)
	if err != nil || !validAddress(ip, row.Port) || !validName(row.Cluster, 128) ||
		row.Weight == nil || row.Healthy == nil || row.Enabled == nil || row.Ephemeral == nil ||
		row.Metadata == nil || !validMetadata(row.Metadata) {
		return netip.AddrPort{}, ErrResponse
	}
	return netip.AddrPortFrom(ip.Unmap(), row.Port), nil
}
