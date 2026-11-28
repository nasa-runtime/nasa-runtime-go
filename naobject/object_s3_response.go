package naobject

import (
	"net/http"
	"strings"
)

type objectTransportError struct {
	cause error
}

// Error 业务作用：隐藏原 SDK 传输细节及 URL，同时报告写入状态可能未知。
// 参数说明: 无。
// 返回：固定传输分类文本。
func (e objectTransportError) Error() string {
	return ErrObjectTransport.Error()
}

// Unwrap 业务作用：为显式诊断保留传输与取消原因，不在普通字符串中展开。
// 参数说明: 无。
// 返回：固定分类和原传输原因。
func (e objectTransportError) Unwrap() []error {
	return []error{ErrObjectTransport, e.cause}
}

// objectStatusOK 业务作用：识别对象远端确认的 HTTP 成功状态。
// 参数说明：
// - status：原服务状态码。
// 返回：200 至 299 时为真，重定向及错误保持独立。
func objectStatusOK(status int) bool {
	return status >= 200 && status < 300
}

// objectReadStatus 业务作用：在读取元数据或正文前区分对象缺失和其它远端失败。
// 参数说明：
// - status：本次 GET 或 HEAD 的实际状态。
// 返回：只在成功时放行，404 为原对象缺失，其它为固定状态错误。
func objectReadStatus(status int) error {
	if status == http.StatusNotFound {
		return ErrObjectNotFound
	}
	if !objectStatusOK(status) {
		return ObjectStatusError{StatusCode: status}
	}
	return nil
}

// objectMetadata 业务作用：把远端安全元数据和已确认的原对象长度组合为业务结果。
// 参数说明：
// - key：本次操作固定的原对象身份。
// - headers：尚处于实际响应作用域的头部。
// - size：本次已经验证的对象长度。
// 返回：独立、有限 ETag 与合法的可选小写摘要。格式非法时不交付部分结果。
func objectMetadata(key ObjectKey, headers http.Header, size uint64) (ObjectMetadata, error) {
	meta := ObjectMetadata{
		Key:  key,
		Size: size,
	}
	if values := headers.Values("ETag"); len(values) != 0 {
		if len(values[0]) > 256 {
			return ObjectMetadata{}, ErrObjectResponse
		}
		for _, ch := range []byte(values[0]) {
			if ch < 0x20 || ch > 0x7e {
				return ObjectMetadata{}, ErrObjectResponse
			}
		}
		tag := strings.Clone(values[0])
		meta.ETag = &tag
	}
	if values := headers.Values(objectChecksumHeader); len(values) != 0 {
		if len(values[0]) != 64 {
			return ObjectMetadata{}, ErrObjectResponse
		}
		for _, ch := range []byte(values[0]) {
			if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f') {
				return ObjectMetadata{}, ErrObjectResponse
			}
		}
		digest := strings.Clone(values[0])
		meta.SHA256 = &digest
	}
	return meta, nil
}

var _ ObjectStore = (*S3ObjectStore)(nil)
