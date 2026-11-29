package napp

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"nasa/nabudget"
)

var ErrHTTPRequestBudget = errors.New("napp: invalid HTTP request budget")

// HTTPRequestBudget 沿同一个绝对期限保护 Go HTTP 处理与响应传输。
type HTTPRequestBudget struct {
	total time.Duration
}

type httpRequestBudgetKey struct{}

type httpBudgetWork struct {
	completed bool
	panicData any
}

type httpBudgetWriter struct {
	mu            sync.Mutex
	context       context.Context
	deadline      time.Time
	writeDeadline time.Time
	output        http.ResponseWriter
	transport     *http.ResponseController
	initialHeader http.Header
	header        http.Header
	closeConn     bool
	committed     bool
	closed        bool
}

// NewHTTPRequestBudget 冻结入站请求与响应体共享的总时长。
//
// 业务作用：使已配置端点从入口开始计算一次期限，后续处理不重新获得时间。
// 参数说明:
//   - total：正总时长，不能超过原请求预算的硬上限。
//
// 返回：成功交付可共享 HTTP 策略；无效时长返回配置错误。
func NewHTTPRequestBudget(total time.Duration) (*HTTPRequestBudget, error) {
	if total <= 0 || total > nabudget.MaxRequestDuration {
		return nil, ErrHTTPRequestBudget
	}
	return &HTTPRequestBudget{total: total}, nil
}

// HTTPRequestBudgetFromContext 借用当前请求已经建立的原总预算。
//
// 业务作用：让重试、下游调用及子操作沿用原截止点和取消树。
// 参数说明:
//   - ctx：当前真正的 HTTP 请求上下文或其派生值。
//
// 返回：现实存在时返回同一状态的句柄副本，缺席时返回 nil 和 false。
func HTTPRequestBudgetFromContext(ctx context.Context) (*nabudget.RequestBudget, bool) {
	if ctx == nil {
		return nil, false
	}
	value, found := ctx.Value(httpRequestBudgetKey{}).(nabudget.RequestBudget)
	if !found {
		return nil, false
	}
	return &value, true
}

// Middleware 为实际 HTTP 请求安装统一预算及响应发布门禁。
//
// 业务作用：响应提交前允许及时发送固定 504，提交后停止过期写入，直到原 Go 处理真实退出才归还资源。
// 参数说明:
//   - next：属于当前 HTTP 请求的原处理链。
//
// 返回：有效时交付请求入口。未初始化策略或缺少业务入口时返回配置错误。
func (policy *HTTPRequestBudget) Middleware(next http.Handler) (http.Handler, error) {
	if policy == nil || policy.total <= 0 || nilResourceValue(next) {
		return nil, ErrHTTPRequestBudget
	}
	total := policy.total
	return http.HandlerFunc(func(output http.ResponseWriter, request *http.Request) {
		budget, err := nabudget.NewRequest(request.Context(), total)
		if err != nil {
			writeHTTPBudgetTimeout(output, http.NewResponseController(output), request.ProtoMajor == 1)
			return
		}
		defer budget.Cancel()
		ctx := context.WithValue(budget.Context(), httpRequestBudgetKey{}, *budget)
		transport := http.NewResponseController(output)
		deadline := budget.Deadline()
		initial := output.Header().Clone()
		writer := &httpBudgetWriter{
			context:       ctx,
			deadline:      deadline,
			writeDeadline: deadline,
			output:        output,
			transport:     transport,
			initialHeader: initial,
			header:        initial.Clone(),
			closeConn:     request.ProtoMajor == 1,
		}
		// 将实际读阻塞纳入原期限；支持连接级截止点的宿主不依赖业务主动轮询取消。
		if err := transport.SetReadDeadline(writer.deadline); err == nil {
			defer func() {
				_ = transport.SetReadDeadline(time.Time{})
			}()
		}
		// 建立传输边界也占总时间，已经失去原期限时不得再进入业务。
		if quotaRequestEnded(ctx) {
			writer.expire()
			return
		}
		finished := make(chan httpBudgetWork, 1)
		go executeHTTPBudget(next, writer, request.WithContext(ctx), finished)
		select {
		case result := <-finished:
			writer.finish(result)
		case <-ctx.Done():
			// 同时取得正常退出时仍由原结果决定是否已交付正文。
			select {
			case result := <-finished:
				writer.finish(result)
			default:
				committed := writer.expire()
				// 已返回 504 的连接仍不允许旧工作逃离原资源 owner。
				<-finished
				if committed {
					panic(http.ErrAbortHandler)
				}
			}
		}
	}), nil
}

// executeHTTPBudget 执行原 HTTP 工作并报告真实退出。
//
// 业务作用：把原处理、异常和全部 defer 与预算等待者分开，避免超时宣告已经释放业务责任。
// 参数说明:
//   - next：本次 HTTP 业务处理链。
//   - writer：只允许原期限内发布的出口。
//   - request：携带统一绝对期限的实际请求。
//   - finished：唯一真实退出通知，必须有一个缓冲位置。
//
// 返回：结束时交付正常、panic 或 Goexit 的原状态。
func executeHTTPBudget(next http.Handler, writer http.ResponseWriter, request *http.Request, finished chan<- httpBudgetWork) {
	var result httpBudgetWork
	defer func() {
		if !result.completed {
			result.panicData = recover()
		}
		finished <- result
	}()
	next.ServeHTTP(writer, request)
	result.completed = true
}

// Header 向原处理链提供本请求独占的候选响应头。
//
// 业务作用：超时响应不与仍在执行的业务共享可改写头表。
// 参数说明: 无。
// 返回：仅允许原处理栈直接改写的 HTTP 头。
func (writer *httpBudgetWriter) Header() http.Header {
	return writer.header
}

// WriteHeader 在原预算内发布业务响应状态。
//
// 业务作用：一次性取得最终响应权，迟到状态不会覆盖固定超时或先前响应。
// 参数说明:
//   - status：原 HTTP 处理给出的实际状态码。
//
// 返回：有效时发布首个状态；已经停止则丢弃本次写入。
func (writer *httpBudgetWriter) WriteHeader(status int) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if writer.canWrite() && !writer.committed {
		writer.commit(status)
	}
}

// Write 只在同一绝对期限内向网络写入业务响应片段。
//
// 业务作用：阻止响应头提交后仍继续发送过期业务正文。
// 参数说明:
//   - content：原 handler 当前要交付的正文。
//
// 返回：实际写入量和错误，原期限终止后返回零和拒绝。
func (writer *httpBudgetWriter) Write(content []byte) (int, error) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.canWrite() {
		return 0, context.DeadlineExceeded
	}
	if !writer.committed {
		// 让 net/http 自行识别第一段正文的媒体类型，保持原隐式响应头行为。
		writer.commit(0)
	}
	return writer.output.Write(content)
}

// Flush 请求传输当前曾经被预算接受的响应缓冲。
//
// 业务作用：让事件流等同步写入继续经过原期限和响应权门禁。
// 参数说明: 无。
// 返回：与 http.Flusher 一致，传输错误可以从 FlushError 取得。
func (writer *httpBudgetWriter) Flush() {
	_ = writer.FlushError()
}

// FlushError 在确认原期限后调用宿主的实际刷新。
//
// 业务作用：避免流式刷新绕过首次发布或在原响应终止后发送数据。
// 参数说明: 无。
// 返回：宿主刷新结果，期限耗尽时返回拒绝。
func (writer *httpBudgetWriter) FlushError() error {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.canWrite() {
		return context.DeadlineExceeded
	}
	if !writer.committed {
		writer.commit(0)
	}
	return writer.transport.Flush()
}

// SetReadDeadline 允许原业务收窄当前连接的读取期限。
//
// 业务作用：子逻辑结束时仍保留外层请求总期限，避免零时间清除已生效的预算。
// 参数说明:
//   - deadline：子处理建议的读取截止点，零值表示回到原总期限。
//
// 返回：真实传输结果，原响应已关闭时拒绝。
func (writer *httpBudgetWriter) SetReadDeadline(deadline time.Time) error {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.canWrite() {
		return context.DeadlineExceeded
	}
	return writer.transport.SetReadDeadline(writer.clampDeadline(deadline))
}

// SetWriteDeadline 允许原业务收窄当前连接的写入期限。
//
// 业务作用：子处理的写期限不能越过外层绝对截止点。
// 参数说明:
//   - deadline：新的子写期限，零值表示回到原总期限。
//
// 返回：真实传输结果，原响应已关闭时拒绝。
func (writer *httpBudgetWriter) SetWriteDeadline(deadline time.Time) error {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.canWrite() {
		return context.DeadlineExceeded
	}
	writer.writeDeadline = writer.clampDeadline(deadline)
	return writer.transport.SetWriteDeadline(writer.writeDeadline)
}

// EnableFullDuplex 按原请求预算保留宿主支持的读写能力。
//
// 业务作用：允许同步业务在边读边写时仍处于同一绝对期限。
// 参数说明: 无。
// 返回：宿主启用结果，原响应已关闭时拒绝。
func (writer *httpBudgetWriter) EnableFullDuplex() error {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.canWrite() {
		return context.DeadlineExceeded
	}
	return writer.transport.EnableFullDuplex()
}

// clampDeadline 复验子操作只能缩短原请求期限。
//
// 业务作用：恢复默认和较长子期限都不能取消原绝对控制。
// 参数说明:
//   - deadline：建议的子期限，可为空。
//
// 返回：有效的原期限或更早子期限。
func (writer *httpBudgetWriter) clampDeadline(deadline time.Time) time.Time {
	if deadline.IsZero() || deadline.After(writer.deadline) {
		return writer.deadline
	}
	return deadline
}

// canWrite 检查原回应在锁内是否仍有发布资格。
//
// 业务作用：把实际截止点和原关闭状态共同作为写入门禁。
// 参数说明: 无。
// 返回：仍在预算且尚未关闭时为真，只允许在持有 writer.mu 时调用。
func (writer *httpBudgetWriter) canWrite() bool {
	return !writer.closed && !quotaRequestEnded(writer.context)
}

// commit 发布通过原期限检查的 HTTP 状态或首段正文的头准备。
//
// 业务作用：业务头的复制与网络发布顺序固定，最终响应一旦取得权威便不能改成另一状态。
// 参数说明:
//   - status：原状态；零表示由首段 Write 或 Flush 使用 HTTP 默认状态。
//
// 返回：持锁发布。临时信息状态继续允许最终状态，最终状态启动原网络写期限。
func (writer *httpBudgetWriter) commit(status int) {
	final := status == 0 || status >= 200 || status == http.StatusSwitchingProtocols
	if final {
		writer.committed = true
		_ = writer.transport.SetWriteDeadline(writer.writeDeadline)
	}
	header := writer.output.Header()
	clear(header)
	for key, values := range writer.header {
		header[key] = slices.Clone(values)
	}
	if status != 0 {
		writer.output.WriteHeader(status)
	}
}

// expire 撤销当前响应继续发布的资格。
//
// 业务作用：未提交时发送固定 504；已提交时保留原状态并在真实处理退出后中止剩余响应体。
// 参数说明: 无。
// 返回：已经发布业务状态时为真，调用方随后收口该传输。
func (writer *httpBudgetWriter) expire() bool {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	return writer.expireLocked()
}

// expireLocked 在持有网络写入锁时封闭原响应。
//
// 业务作用：在到期与真实退出相邻时使用同一套状态交付规则。
// 参数说明: 无。
// 返回：已提交业务状态时为真，未提交时交付固定的超时响应。
func (writer *httpBudgetWriter) expireLocked() bool {
	writer.closed = true
	if !writer.committed {
		// 临时 1xx 可能已写入其头，恢复原外层头后才发布固定超时。
		header := writer.output.Header()
		clear(header)
		for key, values := range writer.initialHeader {
			header[key] = values
		}
		writeHTTPBudgetTimeout(writer.output, writer.transport, writer.closeConn)
	}
	return writer.committed
}

// finish 在原 Go 处理退出后决定是否完成业务响应。
//
// 业务作用：按原期限封闭正常响应、转发原异常，并在实际超时后阻止替换或补写已提交响应。
// 参数说明:
//   - result：原处理栈已经真实退出的结局。
//
// 返回：实际完成或安全终止写入，异常继续由宿主 HTTP 边界处理。
func (writer *httpBudgetWriter) finish(result httpBudgetWork) {
	if quotaRequestEnded(writer.context) {
		if writer.expire() {
			panic(http.ErrAbortHandler)
		}
		return
	}
	if !result.completed {
		if result.panicData != nil {
			panic(result.panicData)
		}
		runtime.Goexit()
	}
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if !writer.canWrite() {
		if writer.expireLocked() {
			panic(http.ErrAbortHandler)
		}
		return
	}
	if !writer.committed {
		writer.commit(http.StatusOK)
	} else {
		// 正常结束前只转发 Go HTTP 声明的 trailer，不允许业务重新发布响应头。
		for _, declared := range writer.header.Values("Trailer") {
			for name := range strings.SplitSeq(declared, ",") {
				key := http.CanonicalHeaderKey(strings.TrimSpace(name))
				if values, found := writer.header[key]; found {
					writer.output.Header()[key] = slices.Clone(values)
				}
			}
		}
		for key, values := range writer.header {
			if strings.HasPrefix(key, http.TrailerPrefix) {
				writer.output.Header()[key] = slices.Clone(values)
			}
		}
	}
	writer.closed = true
}

// writeHTTPBudgetTimeout 发送尚未提交业务状态时的固定过期响应。
//
// 业务作用：允许客户端及时读完已知长度的 504，同时让应用继续等待真实清理。
// 参数说明:
//   - output：仍保有发送最终状态权的实际 HTTP writer。
//   - transport：同一个网络出口的标准控制器。
//   - closeConn：本连接一次只能服务当前请求，公开超时后不能由客户端复用。
//
// 返回：发送并尝试刷新固定响应，不从待处理业务读取头或正文。
func writeHTTPBudgetTimeout(output http.ResponseWriter, transport *http.ResponseController, closeConn bool) {
	const body = "request deadline exceeded"
	_ = transport.EnableFullDuplex()
	header := output.Header()
	if closeConn {
		// HTTP/1 的旧请求仍在排干时，新请求必须走别的连接，避免复用正在等待的会话。
		header.Set("Connection", "close")
	}
	header.Del("Content-Encoding")
	header.Set("Content-Type", "text/plain; charset=utf-8")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Cache-Control", "no-store")
	header.Set("Retry-After", "1")
	header.Set("Content-Length", strconv.Itoa(len(body)))
	output.WriteHeader(http.StatusGatewayTimeout)
	_, _ = output.Write([]byte(body))
	_ = transport.Flush()
}
