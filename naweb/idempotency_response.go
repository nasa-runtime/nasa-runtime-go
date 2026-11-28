package naweb

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"nasa/naidempotency"
)

var idempotencyResponseHeaders = [...]string{
	"content-type",
	"location",
	"etag",
	"retry-after",
	"cache-control",
	"vary",
}

type idempotencyResponse struct {
	writer      http.ResponseWriter
	headers     http.Header
	frozen      http.Header
	data        []byte
	status      int
	passthrough bool
	overflow    bool
}

// newIdempotencyResponse 业务作用：为首次业务建立最多 1 MiB 的私有响应缓冲，保留最外层原响应出口。
// 参数说明：
// - writer：当前请求的真实出口，初始头由上游安全层持有。
// 返回：独立头部副本及有界待确认响应，不对线发送。
func newIdempotencyResponse(writer http.ResponseWriter) *idempotencyResponse {
	return &idempotencyResponse{
		writer:  writer,
		headers: writer.Header().Clone(),
	}
}

// Header 业务作用：使业务头在决定可重放性前只修改私有响应。
// 参数说明: 无。
// 返回：尚未提交状态时的私有头部，直接透传后返回真实响应头供原路由使用。
func (r *idempotencyResponse) Header() http.Header {
	if r.passthrough {
		return r.writer.Header()
	}
	return r.headers
}

// WriteHeader 业务作用：冻结最终状态与头部，只有无需存储的响应立即使用原出口。
// 参数说明：
// - status：原业务的最终 HTTP 状态。
// 返回：无返回值。可重放状态等待租约确认，不缓存的信息状态不会取得最终响应资格。
func (r *idempotencyResponse) WriteHeader(status int) {
	if r.status != 0 {
		return
	}
	if status < 100 || status > 999 {
		panic(fmt.Sprintf("invalid WriteHeader code %d", status))
	}
	if status < 200 && status != http.StatusSwitchingProtocols {
		return
	}
	r.status = status
	r.frozen = r.headers.Clone()
	if !storableIdempotencyStatus(status) {
		// 非确定结局继续返回原响应，但占位保留，不能据状态码推断业务未提交。
		r.passthrough = true
		r.commit()
	}
}

// Write 业务作用：为可重放状态收集受限完整正文，超限时保留业务可能已经产生的事实并标记固定替代响应。
// 参数说明：
// - data：业务本次产生的原响应字节。
// 返回：未送达的缓存内容由本层接纳并限界，非缓存状态沿真实出口写入结果。
func (r *idempotencyResponse) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(http.StatusOK)
	}
	if r.passthrough {
		return r.writer.Write(data)
	}
	if len(data) > 0 && (r.status == http.StatusNoContent || r.status == http.StatusNotModified) {
		return 0, http.ErrBodyNotAllowed
	}
	if r.overflow || len(data) > naidempotency.MaxBodyBytes-len(r.data) {
		// 超限后既不能交付正文前缀，也不能回退到无幂等业务响应。
		r.overflow = true
		r.data = nil
		return len(data), nil
	}
	if len(r.data) == 0 && len(data) > 0 {
		if _, exists := r.frozen["Content-Type"]; !exists && r.frozen.Get("Content-Encoding") == "" {
			r.frozen.Set("Content-Type", http.DetectContentType(data))
		}
	}
	r.data = append(r.data, data...)
	return len(data), nil
}

// commit 业务作用：在确定原响应可发布时一次性复制完整业务头及状态。
// 参数说明: 无。
// 返回：无返回值，真实出口遵守原 HTTP 服务器提交语义。
func (r *idempotencyResponse) commit() {
	headers := r.writer.Header()
	clear(headers)
	maps.Copy(headers, r.frozen)
	r.writer.WriteHeader(r.status)
}

// projection 业务作用：为已裁定可重放的响应投影有界且独立的正文及安全头部。
// 参数说明: 无。
// 返回：持久重放记录，排除凭据、Cookie、事务或连接控制相关头部。
func (r *idempotencyResponse) projection() naidempotency.StoredResponse {
	result := naidempotency.StoredResponse{
		Status: uint16(r.status),
		Body:   bytes.Clone(r.data),
	}
	headerBytes := 0
	for _, name := range idempotencyResponseHeaders {
		values := r.frozen.Values(name)
		for _, value := range values[:min(len(values), 4)] {
			size := len(name) + len(value)
			if validIdempotencyHeaderValue(value) && size <= naidempotency.MaxHeaderBytes-headerBytes {
				result.Headers = append(result.Headers, naidempotency.StoredHeader{
					Name:  name,
					Value: value,
				})
				headerBytes += size
			}
		}
	}
	return result
}

// publish 业务作用：在持久完成确认后将完整原响应交给真实客户端。
// 参数说明: 无。
// 返回：无返回值。连接写入失败不能撤销后端的已完成记录。
func (r *idempotencyResponse) publish() {
	r.commit()
	_, _ = r.writer.Write(r.data)
}

// storableIdempotencyStatus 业务作用：限定可重放的 HTTP 结局，排除瞬态服务失败、鉴权和限流。
// 参数说明：
// - status：原业务给出的最终 HTTP 状态。
// 返回：2xx、3xx 及六个允许的 4xx 为真，状态不能证明业务是否实际提交。
func storableIdempotencyStatus(status int) bool {
	if status >= 200 && status < 400 {
		return true
	}
	switch status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict, http.StatusGone, http.StatusPreconditionFailed,
		http.StatusUnprocessableEntity:
		return true
	default:
		return false
	}
}

// validIdempotencyHeaderValue 业务作用：只接受可安全放入 HTTP 重放的短文本值。
// 参数说明：
// - value：已被白名单选中的响应头原值。
// 返回：最多 1024 字节、无控制字符或非 ASCII 字节时为真，HTTP 水平制表符保留。
func validIdempotencyHeaderValue(value string) bool {
	if len(value) > 1024 {
		return false
	}
	for index := range value {
		if ch := value[index]; ch != '\t' && (ch < 0x20 || ch > 0x7e) {
			return false
		}
	}
	return true
}

// unstoreableIdempotencyResponse 业务作用：为实际已进入业务但正文超限的请求保留确定的可重放失败。
// 参数说明: 无。
// 返回：固定 500 问题；不会把业务响应的内容或凭据附加到失败记录。
func unstoreableIdempotencyResponse() naidempotency.StoredResponse {
	return naidempotency.StoredResponse{
		Status: http.StatusInternalServerError,
		Body:   []byte(`{"code":"idempotency_response_not_storable"}`),
		Headers: []naidempotency.StoredHeader{
			{
				Name:  "content-type",
				Value: "application/problem+json",
			},
		},
	}
}

// writeIdempotencyReplay 业务作用：用持久化状态与安全头重建响应，避免随后重新执行业务或从正文猜测媒体类型。
// 参数说明：
// - writer：当前已通过认证和范围验证的响应出口。
// - response：原幂等存储的已完成记录。
// 返回：无返回值。不可用的后端投影返回固定错误，受限头部不会将凭据带入新请求。
func writeIdempotencyReplay(writer http.ResponseWriter, response naidempotency.StoredResponse) {
	if response.Status < 200 || response.Status > 599 || len(response.Body) > naidempotency.MaxBodyBytes {
		writeIdempotencyProblem(writer, http.StatusServiceUnavailable, "idempotency_store_unavailable")
		return
	}
	headers := writer.Header()
	for _, name := range idempotencyResponseHeaders {
		headers.Del(name)
	}
	// 没有持久 Content-Type 时必须保持缺失，避免同一正文在首次响应和重放时产生不同的类型判断。
	headers["Content-Type"] = nil
	headerBytes := 0
	for index, header := range response.Headers {
		if index >= naidempotency.MaxHeaders {
			break
		}
		name := strings.ToLower(header.Name)
		size := len(name) + len(header.Value)
		if slices.Contains(idempotencyResponseHeaders[:], name) && validIdempotencyHeaderValue(header.Value) &&
			size <= naidempotency.MaxHeaderBytes-headerBytes {
			headers.Add(name, header.Value)
			headerBytes += size
		}
	}
	writer.WriteHeader(int(response.Status))
	_, _ = writer.Write(response.Body)
}

// writeIdempotencyProblem 业务作用：交付受限的 HTTP 幂等错误，正文不包含请求身份、租约或底层响应。
// 参数说明：
// - writer：当前 HTTP 响应出口。
// - status：本层选择的固定失败状态。
// - code：客户端可用于分支的固定错误码。
// 返回：无返回值。提交当前请求固定问题，未授权执行业务。
func writeIdempotencyProblem(writer http.ResponseWriter, status int, code string) {
	data, _ := json.Marshal(struct {
		Type   string `json:"type"`
		Title  string `json:"title"`
		Status int    `json:"status"`
		Code   string `json:"code"`
	}{
		Type:   "about:blank",
		Title:  http.StatusText(status),
		Status: status,
		Code:   code,
	})
	writer.Header().Set("Content-Type", "application/problem+json")
	writer.WriteHeader(status)
	_, _ = writer.Write(data)
}
