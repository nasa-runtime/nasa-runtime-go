package naweb

import (
	"errors"
	"mime"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

const MaxDownloadFilenameBytes = 255

var ErrResponseHeaders = errors.New("naweb: response header declaration rejected")
var responseHeaderEvents [2]nalog.EventGate

// SetDownloadHeaders 业务作用：为完整下载文件名生成安全Content-Disposition和明确媒体类型，不把路径或控制字符写入响应头。
// 参数说明：
// - headers：尚未提交的本次响应头，调用期间由业务独占；最多256个已有字段。
// - filename：含扩展名的单个UTF-8文件名，最多255字节，不能含路径分隔符、控制字符或仅为点目录。
// - contentType：显式具体媒体类型，最多4096字节，不根据文件扩展名猜测。
// 返回：完整校验后一起设置Content-Disposition、Content-Type与nosniff；非法时原头不变。不写状态或正文，不读取文件。
func SetDownloadHeaders(headers http.Header, filename, contentType string) error {
	valid := headers != nil && len(headers) <= 256 && filename != "" && len(filename) <= MaxDownloadFilenameBytes && utf8.ValidString(filename) && filename != "." && filename != ".." && !strings.ContainsAny(filename, "/\\")
	if valid {
		for _, value := range filename {
			if unicode.IsControl(value) {
				valid = false
				break
			}
		}
	}
	if contentType == "" || len(contentType) > 4096 || !utf8.ValidString(contentType) {
		valid = false
	}
	if valid {
		for index := 0; index < len(contentType); index++ {
			if contentType[index] < 32 && contentType[index] != '\t' || contentType[index] == 127 {
				valid = false
				break
			}
		}
	}
	if valid {
		mediaType, _, err := mime.ParseMediaType(contentType)
		valid = err == nil && strings.Contains(mediaType, "/") && !strings.Contains(mediaType, "*")
	}
	if !valid {
		observeResponseHeaders(0, false)
		return ErrResponseHeaders
	}
	disposition := mime.FormatMediaType("attachment", map[string]string{"filename": filename})
	if disposition == "" {
		observeResponseHeaders(0, false)
		return ErrResponseHeaders
	}
	// 全部材料通过后才覆盖同名别名，避免混合旧下载声明或让歧义字段进入最终响应。
	replaceResponseHeader(headers, "Content-Disposition", disposition)
	replaceResponseHeader(headers, "Content-Type", strings.Clone(contentType))
	replaceResponseHeader(headers, "X-Content-Type-Options", "nosniff")
	observeResponseHeaders(0, true)
	return nil
}

// SetNoCacheHeaders 业务作用：一次设置浏览器与共享缓存的禁止存储声明，避免多个Set覆盖丢失已有禁止缓存语义。
// 参数说明：
// - headers：尚未提交且由本次响应独占的头，最多256个已有字段。
// 返回：设置Cache-Control、Pragma及Expires；空或超限目标拒绝且不修改。已提交响应无法由头map追溯更改，宿主须在Write前调用。
func SetNoCacheHeaders(headers http.Header) error {
	if headers == nil || len(headers) > 256 {
		observeResponseHeaders(1, false)
		return ErrResponseHeaders
	}
	replaceResponseHeader(headers, "Cache-Control", "no-store, no-cache, must-revalidate")
	replaceResponseHeader(headers, "Pragma", "no-cache")
	replaceResponseHeader(headers, "Expires", "0")
	observeResponseHeaders(1, true)
	return nil
}

// replaceResponseHeader 业务作用：整体替换大小写不敏感的一个响应字段，防止手工头集合留下别名值。
// 参数说明：
// - headers：已校验有限且独占的响应头。
// - name：组件固定的规范字段名。
// - value：已通过业务校验或组件固定的完整字段值。
// 返回：移除同名别名后发布唯一规范字段，不访问网络。
func replaceResponseHeader(headers http.Header, name, value string) {
	for key := range headers {
		if strings.EqualFold(key, name) {
			delete(headers, key)
		}
	}
	headers[name] = []string{value}
}

// observeResponseHeaders 业务作用：以固定下载和缓存来源记录声明拒绝及后续有效应用，不把文件名和媒体材料作为日志标签。
// 参数说明：
// - index：下载或缓存两个固定来源之一。
// - accepted：头声明是否已经完整应用。
// 返回：有限WARN或恢复INFO；没有正文和原始错误，日志在实际头变更之后输出。
func observeResponseHeaders(index int, accepted bool) {
	gate := &responseHeaderEvents[index]
	if accepted {
		if decision := gate.Recovery(); decision.Emit {
			webLogger.Info("HTTP response header declaration recovered", "source", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	} else if decision := gate.Failure(); decision.Emit {
		webLogger.Warn("HTTP response header declaration refused", "source", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}
