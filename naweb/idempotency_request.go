package naweb

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net/http"
	"strings"

	"nasa/naidempotency"
)

const idempotencyNamespacePrefix = "overflow-sha256:"

// validIdempotencyKey 业务作用：把客户端选择的重复请求键限制在确定的可互读 HTTP 语法。
// 参数说明：
// - key：未经裁剪或归一化的原头值。
// 返回：1 至 190 个 ASCII 可见字节时为真。
func validIdempotencyKey(key string) bool {
	if len(key) == 0 || len(key) > 190 {
		return false
	}
	for index := range key {
		if key[index] < 0x21 || key[index] > 0x7e {
			return false
		}
	}
	return true
}

// readIdempotencyRequest 业务作用：在业务开始前得到用于占位的完整原字节，并限制未知长度的读取。
// 参数说明：
// - request：原 HTTP 请求，该函数读取它的正文并关掉自己的读取范围。
// 返回：最多 1 MiB 的完整正文。长度超限、读取或关闭失败时不交付部分正文。
func readIdempotencyRequest(request *http.Request) ([]byte, error) {
	if request.ContentLength > naidempotency.MaxBodyBytes {
		return nil, ErrIdempotencyLayer
	}
	if request.Body == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(request.Body, naidempotency.MaxBodyBytes+1))
	closeErr := request.Body.Close()
	if err != nil || closeErr != nil || len(data) > naidempotency.MaxBodyBytes {
		return nil, ErrIdempotencyLayer
	}
	return data, nil
}

// boundedIdempotencyNamespace 业务作用：给过宽的认证身份与路由保留独立且可稳定重建的持久字段。
// 参数说明：
// - value：未经修改的原名称空间分量。
// - maximum：后端该分量的有效字节上限。
// 返回：预算内原文本，超限或占用保留前缀时返回带固定前缀的 SHA-256 摘要。
func boundedIdempotencyNamespace(value string, maximum int) string {
	if len(value) <= maximum && !strings.HasPrefix(value, idempotencyNamespacePrefix) {
		return value
	}
	digest := sha256.Sum256([]byte(value))
	return idempotencyNamespacePrefix + hex.EncodeToString(digest[:])
}

// fingerprintIdempotentRequest 业务作用：区分同一稳定路由下的实际目标、参数和正文，阻止跨资源重放。
// 参数说明：
// - request：用于指纹的原方法、转义路径、原查询及第一个 Content-Type。
// - routeID：已经按持久列宽处理的原方法和路由模板。
// - body：介质校验前的完整原始请求正文。
// 返回：六个字段依次以大端 uint64 长度隔离后取得的 SHA-256，不解释或规范化业务值。
func fingerprintIdempotentRequest(request *http.Request, routeID string, body []byte) naidempotency.RequestFingerprint {
	hash := sha256.New()
	for _, field := range [][]byte{
		[]byte(request.Method),
		[]byte(routeID),
		[]byte(request.URL.EscapedPath()),
		[]byte(request.URL.RawQuery),
		[]byte(request.Header.Get("Content-Type")),
		body,
	} {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(field)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(field)
	}
	var result naidempotency.RequestFingerprint
	hash.Sum(result[:0])
	return result
}
