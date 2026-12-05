package nasecret

import (
	"context"
	"errors"
	"io"
	"net/http"
)

// readVault 业务作用：用固定目标和借用期内的token执行唯一请求，真实关闭响应后再解析目标字段。
// 参数说明：
// - ctx：已经收紧到adapter总时限的本次context。
// - path：已验证的KV路径，不含查询、fragment或编码路径控制字符。
// - field：已验证的唯一字段名。
// - maximum：完整provider分片的剩余字节额度。
// 返回：独占字段字节；网络、状态、编码、容量或关闭失败不交付正文，原文缓冲总会清除。
func (p *vaultProviderState) readVault(ctx context.Context, path, field string, maximum int) ([]byte, error) {
	if maximum == 0 {
		// KV v2材料字段必须非空；零剩余额度没有合法交付结果，不先消费一次外部请求。
		return nil, ErrVaultLimit
	}
	target := p.base
	target.Path += "/v1/" + p.mount + "/data/" + path
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, ErrVaultConfiguration
	}
	request.Header.Set("X-Vault-Token", string(p.token))
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Accept-Encoding", "identity")
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	response, err := p.client.Do(request)
	if err != nil {
		return nil, vaultTransportError(ctx, err)
	}
	body, err := p.readVaultResponse(ctx, response)
	if err != nil {
		return nil, err
	}
	defer erase(body)
	// 响应真实Close已完成；JSON解码及任何成功交付都不能跳过网络资源的完成门禁。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return decodeVaultResponse(ctx, body, field, maximum)
}

// vaultTransportError 业务作用：将 HTTP 传输失败归入公开错误类别，避免泄露请求地址与材料路径。
// 参数说明：
// - ctx：本次请求的总预算与主动取消信号。
// - err：传输层的原始失败，可包含响应头或正文读取超时。
// 返回：请求已结束时保留其终止原因，传输期限耗尽时返回标准期限错误，其他失败归为后端不可用。
func vaultTransportError(ctx context.Context, err error) error {
	if canceled := ctx.Err(); canceled != nil {
		return canceled
	}
	// 响应头计时器可能先于总预算触发，只公开标准期限身份。
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ErrVaultUnavailable
}

// readVaultResponse 业务作用：在完整原文额度内读取唯一响应，并把真实Close作为原文交付的必要条件。
// 参数说明：
// - ctx：响应前后取消与期限，不能抢占已进入的Close。
// - response：本次唯一HTTP尝试取得的响应，Body关闭责任归本函数。
// 返回：仅2xx、identity编码、明确EOF且Close成功的原文；任意失败清除自有缓冲，Close错误与首要脱敏原因可同时保留。
func (p *vaultProviderState) readVaultResponse(ctx context.Context, response *http.Response) (result []byte, err error) {
	var owned []byte
	normal := false
	defer func() {
		closed := false
		defer func() {
			if !normal || !closed || err != nil {
				erase(owned)
				result = nil
			}
		}()
		// 即使状态拒绝、读失败或取消，也不能把已取得Body的关闭责任留给GC或调用方。
		if closeErr := response.Body.Close(); closeErr != nil {
			err = errors.Join(err, ErrVaultClose)
		}
		closed = true
	}()
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		normal = true
		return nil, ErrVaultUnavailable
	}
	if response.ContentLength > int64(p.maximum) {
		normal = true
		return nil, ErrVaultLimit
	}
	encoding := response.Header.Get("Content-Encoding")
	if encoding != "" && encoding != "identity" {
		normal = true
		return nil, ErrVaultResponse
	}
	scratch := make([]byte, min(32<<10, p.maximum+1))
	defer erase(scratch)
	empty := 0
	for {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		n, readErr := response.Body.Read(scratch[:min(len(scratch), p.maximum+1-len(owned))])
		if n < 0 || n > min(len(scratch), p.maximum+1-len(owned)) {
			normal = true
			return nil, ErrVaultResponse
		}
		if n > 0 {
			empty = 0
			owned = appendSecretBytes(owned, scratch[:n], p.maximum+1)
		} else {
			empty++
		}
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		if len(owned) > p.maximum {
			normal = true
			return nil, ErrVaultLimit
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			normal = true
			return nil, vaultTransportError(ctx, readErr)
		}
		if empty >= 100 {
			normal = true
			return nil, ErrVaultUnavailable
		}
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	normal = true
	return owned, nil
}
