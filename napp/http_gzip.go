package napp

import (
	"compress/gzip"
	"errors"
	"net/http"
	"strconv"
	"strings"
)

var ErrHTTPGzip = errors.New("napp: missing handler for HTTP response gzip")

type httpGzipWriter struct {
	output     http.ResponseWriter
	header     http.Header
	final      http.Header
	minimum    int
	accepts    bool
	status     int
	implicit   bool
	committed  bool
	pending    []byte
	compressed *gzip.Writer
}

// HTTPGzip 为明确选择的 HTTP 路由装配响应 gzip。
//
// 业务作用：只变换经双方协商且符合媒体、尺寸和缓存约束的响应，保留原编码及范围数据。
// 参数说明:
//   - minimum：触发压缩的最少明文字节；零允许所有非空的合规响应。
//   - next：产生原 HTTP 状态、头和正文的处理链。
//
// 返回：交付受限压缩入口，缺少原处理链时返回配置错误。
func HTTPGzip(minimum uint16, next http.Handler) (http.Handler, error) {
	if nilResourceValue(next) {
		return nil, ErrHTTPGzip
	}
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodHead || request.Method == http.MethodConnect || request.Header.Get("Upgrade") != "" {
			// 只有普通 HTTP 实体受本层变换，升级后的连接责任仍由原宿主管理。
			next.ServeHTTP(output, request)
			return
		}
		writer := &httpGzipWriter{
			output:  output,
			header:  output.Header().Clone(),
			minimum: int(minimum),
			accepts: acceptsHTTPGzip(request.Header.Values("Accept-Encoding")),
		}
		next.ServeHTTP(writer, request)
		writer.finish()
	}), nil
}

// Header 保存本次交付给后续处理链的响应头和 trailer。
//
// 业务作用：对等待大小裁决的响应仍按原 HTTP 时机冻结头。
// 参数说明: 无。
// 返回：当前原处理链可以设置的 HTTP 头部。
func (writer *httpGzipWriter) Header() http.Header {
	return writer.header
}

// Unwrap 保留标准 HTTP 传输控制的原宿主能力。
//
// 业务作用：实际读取和写入的截止点仍由原宿主或预算持有者管理。
// 参数说明: 无。
// 返回：供标准控制器继续查找连接能力的原 writer。
func (writer *httpGzipWriter) Unwrap() http.ResponseWriter {
	return writer.output
}

// WriteHeader 冻结首个最终状态及压缩判断所需的原头部。
//
// 业务作用：等待实体大小时仍保留原业务选定的 HTTP 状态；临时响应直接交付。
// 参数说明:
//   - status：原处理链选择的 HTTP 状态。
//
// 返回：普通 1xx 立即写出，最终状态在类型和大小结论成立后发布。
func (writer *httpGzipWriter) WriteHeader(status int) {
	if writer.status != 0 {
		return
	}
	if status < 100 || status > 999 {
		// 保留宿主对非法状态的处理语义，不让缓存把错误延后。
		writer.output.WriteHeader(status)
		return
	}
	if status < 200 && status != http.StatusSwitchingProtocols {
		copyHTTPResponseHeader(writer.output.Header(), writer.header)
		writer.output.WriteHeader(status)
		return
	}
	writer.begin(status)
}

// Write 接收业务原文，达到大小界限后流式写出。
//
// 业务作用：在压缩资格未知时只保留小于配置阈值的片段，后续直接写向已选择的网络出口。
// 参数说明:
//   - body：本次原处理链写入的原始实体片段。
//
// 返回：接受的原文长度和实际错误；响应只有一个变换决策。
func (writer *httpGzipWriter) Write(body []byte) (int, error) {
	if writer.status == 0 {
		writer.begin(0)
	}
	if !writer.committed {
		if len(body) < writer.minimum-len(writer.pending) {
			writer.pending = append(writer.pending, body...)
			return len(body), nil
		}
		if err := writer.publishPending(true); err != nil {
			return 0, err
		}
	}
	return writer.writeBody(body)
}

// Flush 把原处理链已经交付的片段送到实际传输。
//
// 业务作用：明确刷新的流式响应可以先发出，无需等待之后的业务片段达到阈值。
// 参数说明: 无。
// 返回：实际刷新结束；传输错误也可通过 FlushError 取得。
func (writer *httpGzipWriter) Flush() {
	_ = writer.FlushError()
}

// FlushError 在实际网络刷新前交付已有 gzip 或原始片段。
//
// 业务作用：未知长度流采用同一批次压缩决定，保持原显式刷新语义。
// 参数说明: 无。
// 返回：缓冲写入、编码刷新或底层传输的首个错误。
func (writer *httpGzipWriter) FlushError() error {
	if writer.status == 0 {
		writer.begin(0)
	}
	if !writer.committed {
		if err := writer.publishPending(true); err != nil {
			return err
		}
	}
	if writer.compressed != nil {
		if err := writer.compressed.Flush(); err != nil {
			return err
		}
	}
	return http.NewResponseController(writer.output).Flush()
}

// begin 冻结当前响应，并在证据足够时确定传输方式。
//
// 业务作用：原编码、不可变换、范围状态和非白名单媒体在复制正文前就退出压缩裁决。
// 参数说明:
//   - status：原最终状态；零表示由第一次写正文或刷新隐式产生 200。
//
// 返回：资格或准确长度已知时发布实际头部，否则保留到尺寸结论形成。
func (writer *httpGzipWriter) begin(status int) {
	writer.implicit = status == 0
	if writer.implicit {
		status = http.StatusOK
	}
	writer.status = status
	writer.final = writer.header.Clone()
	if !eligibleHTTPGzip(status, writer.final) {
		writer.commit(false)
		return
	}
	lengths := httpGzipHeaderValues(writer.final, "Content-Length")
	if len(lengths) == 1 {
		if length, err := strconv.ParseUint(lengths[0], 10, 64); err == nil {
			writer.commit(length > 0 && length >= uint64(writer.minimum))
		}
	}
}

// publishPending 只处理已取得实体变换结论的在途片段。
//
// 业务作用：先发布实际头与最终状态，再按同一编码交付此前有界接纳的原文。
// 参数说明:
//   - large：符合编码策略的实体已达到最小尺寸或明确开始未知长度流。
//
// 返回：当前接纳片段的实际写入结果。
func (writer *httpGzipWriter) publishPending(large bool) error {
	writer.commit(large)
	if len(writer.pending) == 0 {
		return nil
	}
	_, err := writer.writeBody(writer.pending)
	writer.pending = nil
	return err
}

// commit 选择一次真实输出编码并提交响应头。
//
// 业务作用：仅压缩获准实体，撤销仅适用于原实体的长度与范围声明，让缓存按客户端编码能力区分。
// 参数说明:
//   - eligible：当前正文允许按协商结果做 gzip 变换。
//
// 返回：冻结实际出口；隐式状态由原网络 writer 在写入时确认。
func (writer *httpGzipWriter) commit(eligible bool) {
	writer.committed = true
	header := writer.output.Header()
	if eligible && writer.accepts {
		// 变换后仅传输 gzip 表示，旧长度、范围和字节摘要不再有权描述新实体。
		discardEncodedHTTPMetadata(writer.final)
	}
	copyHTTPResponseHeader(header, writer.final)
	if eligible {
		if !containsHTTPGzipHeaderToken(httpGzipHeaderValues(header, "Vary"), "Accept-Encoding") {
			header.Add("Vary", "Accept-Encoding")
		}
		if writer.accepts {
			header.Set("Content-Encoding", "gzip")
			writer.compressed = gzip.NewWriter(writer.output)
		}
	}
	if !writer.implicit {
		writer.output.WriteHeader(writer.status)
	}
}

// writeBody 向已决定的唯一实体出口提交一段原文。
//
// 业务作用：一旦头部发布，连接错误不触发原文回退，也不会更换编码。
// 参数说明:
//   - body：业务产生的当前原文片段。
//
// 返回：编码器或原传输实际接受的字节数和错误。
func (writer *httpGzipWriter) writeBody(body []byte) (int, error) {
	if writer.compressed != nil {
		return writer.compressed.Write(body)
	}
	return writer.output.Write(body)
}

// finish 完成正常退出的实际 HTTP 实体及 trailing metadata。
//
// 业务作用：小响应带原始正文完成，gzip 响应在 trailer 之前确认编码尾部；网络异常使更外层终止原传输。
// 参数说明: 无。
// 返回：原 HTTP 处理正常退出后封口，编码写入失败时让宿主中断连接。
func (writer *httpGzipWriter) finish() {
	if writer.status == 0 {
		writer.begin(http.StatusOK)
	}
	if !writer.committed {
		if err := writer.publishPending(false); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
	if writer.compressed != nil {
		if err := writer.compressed.Close(); err != nil {
			panic(http.ErrAbortHandler)
		}
		// trailer 也可能携带原实体的摘要，不能从晚写的元数据重新引入它们。
		discardEncodedHTTPMetadata(writer.header)
	}
	copyHTTPResponseTrailers(writer.output.Header(), writer.final, writer.header)
}

// discardEncodedHTTPMetadata 清除仅能描述原文本表示的头部声明和值。
//
// 业务作用：gzip 表示只交付适用于当前编码的元数据，原范围、长度和摘要不会从 trailer 绕回。
// 参数说明:
//   - header：即将发布的头部快照，或实际处理完成后可读取的尾部元数据。
//
// 返回：原地保留仍适用的响应头及 trailer 声明。
func discardEncodedHTTPMetadata(header http.Header) {
	var trailers []string
	for name, values := range header {
		if strings.EqualFold(name, "Trailer") {
			for _, value := range values {
				for candidate := range strings.SplitSeq(value, ",") {
					field := strings.TrimSpace(candidate)
					if field != "" && !originalEncodingMetadata(field) {
						trailers = append(trailers, field)
					}
				}
			}
			delete(header, name)
		} else if originalEncodingMetadata(strings.TrimPrefix(name, http.TrailerPrefix)) {
			delete(header, name)
		}
	}
	if len(trailers) != 0 {
		header.Set("Trailer", strings.Join(trailers, ", "))
	}
}

// originalEncodingMetadata 判定当前字段是否描述压缩前的 HTTP 表示。
//
// 业务作用：变换后的实体仍可使用业务 trailer，实体相关的旧信息失去发布资格。
// 参数说明:
//   - name：未附带 Go trailer 前缀的实际头名。
//
// 返回：需要在 gzip 发布前移除时为 true。
func originalEncodingMetadata(name string) bool {
	switch strings.ToLower(name) {
	case "accept-ranges", "content-length", "content-md5", "digest", "content-digest", "etag":
		return true
	default:
		return false
	}
}

// eligibleHTTPGzip 验证实体可以进入本层压缩尺寸判断。
//
// 业务作用：密文的原 Content-Encoding 与 no-transform、其它已有编码及范围实体永远保留原传输形式。
// 参数说明:
//   - status：当前原最终响应状态。
//   - header：首次最终状态时冻结的实际响应头。
//
// 返回：文本与指定结构化媒体可以继续参与协商，其余保持原文及原编码。
func eligibleHTTPGzip(status int, header http.Header) bool {
	if status < 200 || status == http.StatusNoContent || status == http.StatusResetContent ||
		status == http.StatusNotModified || status == http.StatusPartialContent ||
		len(httpGzipHeaderValues(header, "Content-Encoding")) != 0 || len(httpGzipHeaderValues(header, "Content-Range")) != 0 ||
		containsHTTPGzipHeaderToken(httpGzipHeaderValues(header, "Cache-Control"), "no-transform") {
		return false
	}
	types := httpGzipHeaderValues(header, "Content-Type")
	if len(types) != 1 || !visibleHTTPHeaderText(types[0]) {
		return false
	}
	contentType, _, _ := strings.Cut(types[0], ";")
	contentType = strings.ToLower(strings.TrimSpace(contentType))
	if strings.HasPrefix(contentType, "text/") {
		return true
	}
	switch contentType {
	case "application/json", "application/xml", "application/javascript", "application/x-ndjson",
		"application/rss+xml", "application/atom+xml", "image/svg+xml":
		return true
	default:
		return false
	}
}

// acceptsHTTPGzip 按客户端明确给出的协议权重选择 gzip 或原表示。
//
// 业务作用：只有实际可接受的 gzip 或 x-gzip 有效，显式偏好的 identity 保留原响应。
// 参数说明:
//   - values：原请求的全部 Accept-Encoding 行。
//
// 返回：gzip 权重为正且至少等于 identity 权重时为真。
func acceptsHTTPGzip(values []string) bool {
	var gzipWeight, identity int
	for _, value := range values {
		if !visibleHTTPHeaderText(value) {
			continue
		}
		for part := range strings.SplitSeq(value, ",") {
			encoding, quality, explicit := strings.Cut(part, ";")
			weight := 1000
			if explicit {
				weight = httpGzipQuality(strings.TrimSpace(quality))
			}
			switch strings.ToLower(strings.TrimSpace(encoding)) {
			case "gzip", "x-gzip":
				gzipWeight = max(gzipWeight, weight)
			case "identity":
				identity = max(identity, weight)
			}
		}
	}
	return gzipWeight > 0 && gzipWeight >= identity
}

// httpGzipQuality 解析 HTTP 编码权重的精确千分值。
//
// 业务作用：非法权重不能被当作默认可压缩，也不会影响其它独立编码条目。
// 参数说明:
//   - value：已经去除外侧空白的原权重参数。
//
// 返回：合法权重从 0 至 1000；非法或显式零均不授予偏好。
func httpGzipQuality(value string) int {
	if len(value) < 3 || value[0] != 'q' && value[0] != 'Q' || value[1] != '=' {
		return 0
	}
	integer, fraction, _ := strings.Cut(value[2:], ".")
	if len(integer) != 1 || integer[0] != '0' && integer[0] != '1' || len(fraction) > 3 {
		return 0
	}
	result := int(integer[0]-'0') * 1000
	factor := 100
	for i := range len(fraction) {
		digit := fraction[i]
		if digit < '0' || digit > '9' {
			return 0
		}
		result += int(digit-'0') * factor
		factor /= 10
	}
	if result > 1000 {
		return 0
	}
	return result
}

// httpGzipHeaderValues 查找原 HTTP 头的全部等义字段。
//
// 业务作用：压缩安全门禁能识别手工写入的非规范大小写，不会因原编码头拼写而重复变换。
// 参数说明:
//   - header：需要检查的实际协议头。
//   - key：固定 HTTP 头名。
//
// 返回：响应声明过的值；有字段但没有值时保留其存在证据。
func httpGzipHeaderValues(header http.Header, key string) []string {
	var found []string
	for name, values := range header {
		if strings.EqualFold(name, key) {
			if len(values) == 0 {
				found = append(found, "")
			} else {
				found = append(found, values...)
			}
		}
	}
	return found
}

// containsHTTPGzipHeaderToken 检查逗号分隔的响应协议标识。
//
// 业务作用：识别明确禁压及已有缓存维度，避免重复写入或错把相似名称当作协议许可。
// 参数说明:
//   - values：原 Vary 或 Cache-Control 头部值。
//   - token：期望匹配的完整协议标识。
//
// 返回：列表任一项大小写不敏感地匹配完整标识时为真。
func containsHTTPGzipHeaderToken(values []string, token string) bool {
	for _, value := range values {
		for item := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(item), token) {
				return true
			}
		}
	}
	return false
}
