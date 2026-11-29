package nametrics_http

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	metrics "nasa/nametrics-core"
)

const MaxReadTimeout = time.Minute

var ErrInvalid = errors.New("nametrics-http: invalid handler configuration")

var handlerSequence atomic.Uint64

type Config struct {
	Reader         metrics.Reader
	AccessToken    *AccessToken
	MaxConcurrent  int
	ReadTimeout    time.Duration
	GroupLimits    metrics.GroupLimits
	SnapshotLimits metrics.SnapshotLimits
	TextLimits     metrics.PrometheusLimits
}

type Handler struct {
	state *handlerState
}

type handlerState struct {
	id             uint64
	token          *accessTokenState
	reader         *metrics.Collector
	slots          chan struct{}
	readTimeout    time.Duration
	snapshotLimits metrics.SnapshotLimits
	textLimits     metrics.PrometheusLimits
	counts         handlerCounters
	faults         handlerFaults
	lifetime       handlerLifetime
}

// DefaultConfig 业务作用：为宿主显式挂载的指标处理器预设有限采集、文本和实际响应并发预算。
// 参数说明: 无。
// 返回：并发1、读取与编码5秒、默认固定目录和1MiB标签/文本预算；Reader仍须显式提供。
func DefaultConfig() Config {
	return Config{
		MaxConcurrent:  1,
		ReadTimeout:    5 * time.Second,
		GroupLimits:    metrics.DefaultGroupLimits(),
		SnapshotLimits: metrics.DefaultSnapshotLimits(),
		TextLimits:     metrics.DefaultPrometheusLimits(),
	}
}

// NewHandler 业务作用：完整审计借用读者后准备HTTP适配，确保请求不能临时扩展指标目录或标签域。
// 参数说明：
// - config：固定读者、可选原Bearer校验资格、1至64并发、1毫秒至1分钟读取预算及独立容量上限。
// 返回：可由宿主挂载的处理器；无效或不足预算拒绝，不监听端口、安装路由或取得读者关闭权限。
func NewHandler(config Config) (*Handler, error) {
	normal := false
	defer func() {
		if !normal {
			// 元数据属于借用读者，异常退出仍须保留原栈并报告准备失败，不能伪造已可挂载的处理器。
			observePreparation(false, true)
		}
	}()
	if config.Reader == nil || config.MaxConcurrent < 1 || config.MaxConcurrent > metrics.MaxCollectorConcurrent || config.ReadTimeout < time.Millisecond || config.ReadTimeout > MaxReadTimeout || config.SnapshotLimits.MaxLabelBytes < 1 || config.SnapshotLimits.MaxLabelBytes > metrics.MaxSnapshotLabelBytes || config.TextLimits.MaxBytes < 1 || config.TextLimits.MaxBytes > metrics.MaxPrometheusBytes {
		normal = true
		observePreparation(false, false)
		return nil, ErrInvalid
	}
	var token *accessTokenState
	if config.AccessToken != nil {
		token = config.AccessToken.state
		if token == nil {
			normal = true
			observePreparation(false, false)
			return nil, ErrInvalid
		}
	}
	// 元数据调用属于宿主代码，先保留原凭据资格，后续清空公开句柄不能把已配置验证降为匿名。
	collection := metrics.DefaultCollectorConfig()
	collection.Readers = []metrics.Reader{config.Reader}
	collection.GroupLimits = config.GroupLimits
	collection.MaxConcurrent = config.MaxConcurrent
	reader, err := metrics.NewCollector(collection)
	if err != nil {
		normal = true
		observePreparation(false, err != metrics.ErrInvalid && err != metrics.ErrCapacity && err != metrics.ErrConflict)
		return nil, err
	}
	id, err := nextHandlerID()
	if err != nil {
		normal = true
		observePreparation(false, false)
		return nil, err
	}
	state := &handlerState{
		id:             id,
		token:          token,
		reader:         reader,
		slots:          make(chan struct{}, config.MaxConcurrent),
		readTimeout:    config.ReadTimeout,
		snapshotLimits: config.SnapshotLimits,
		textLimits:     config.TextLimits,
		lifetime: handlerLifetime{
			idle: make(chan struct{}),
			done: make(chan struct{}),
		},
	}
	normal = true
	observePreparation(true, false)
	httpLogger.Info("Metrics handler prepared", "operation", "handler_prepared", "owner_id", id, "max_concurrent", config.MaxConcurrent, "authentication", token != nil)
	return &Handler{state: state}, nil
}

// nextHandlerID 业务作用：为进程内独立处理器分配不可回绕的观测身份，避免把不同实例的容量事实混合。
// 参数说明: 无。
// 返回：正数身份；空间耗尽返回ErrInvalid，不复用旧身份。
func nextHandlerID() (uint64, error) {
	for {
		current := handlerSequence.Load()
		if current == ^uint64(0) {
			return 0, ErrInvalid
		}
		if handlerSequence.CompareAndSwap(current, current+1) {
			return current + 1, nil
		}
	}
}

// ServeHTTP 业务作用：取得完整有界指标正文后再发布成功响应，并保留真实采集、写入和终态日志责任。
// 参数说明：
// - writer：宿主管理的同步响应写入者及网络写期限。
// - request：GET或HEAD请求，原context中的任务标识继续用于日志与读者预算。
// 返回：开放时授权GET交付文本、HEAD交付同正文长度的头；凭据不符401，停止后新请求503，取消不提前释放实际责任。
func (h *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if h == nil || h.state == nil || request == nil {
		observePreparation(false, false)
		writeFailure(writer, http.StatusServiceUnavailable, false)
		return
	}
	state := h.state
	parent := request.Context()
	head := request.Method == http.MethodHead
	tracked, stopped := state.enterRequest()
	normal, admitted := false, false
	outcome := scrapeUnobserved
	defer func() {
		if tracked {
			// 生命周期计费还覆盖未通过方法、认证或采集容量门禁的既有响应及其终态日志。
			defer state.leaveRequest()
		}
		if admitted {
			// 即使终态日志异常退出也保留解除责任的defer；日志真实返回前不开放下一份采集容量。
			defer func() {
				<-state.slots
			}()
		}
		if !normal && outcome == scrapeUnobserved {
			outcome = scrapeFailed
		}
		if outcome != scrapeUnobserved {
			state.counts.outcomes[outcome].add(1)
		}
		if !normal {
			state.counts.abnormal.add(1)
			state.observe(parent, faultAbnormal)
		}
	}()
	if !tracked {
		state.counts.rejected.add(1)
		category := faultCapacity
		if stopped {
			state.counts.stoppedRejections.add(1)
			category = faultStopped
		} else {
			outcome = scrapeBusy
		}
		state.observe(parent, category)
		if !writeFailure(writer, http.StatusServiceUnavailable, head) {
			state.counts.writesFailed.add(1)
			state.observe(parent, faultWrite)
		}
		normal = true
		return
	}
	if request.Method != http.MethodGet && !head {
		state.counts.rejected.add(1)
		state.observe(parent, faultMethod)
		writer.Header().Set("Allow", "GET, HEAD")
		if !writeFailure(writer, http.StatusMethodNotAllowed, false) {
			state.counts.writesFailed.add(1)
			state.observe(parent, faultWrite)
		}
		normal = true
		return
	}
	if state.token != nil && !authorize(state.token, request.Header) {
		// 凭据必须先于采集额度生效，未授权请求不能消耗或探测原读者的实际采集责任。
		state.counts.rejected.add(1)
		state.counts.unauthorized.add(1)
		outcome = scrapeUnauthorized
		state.observe(parent, faultAuthorization)
		writer.Header().Set("WWW-Authenticate", "Bearer")
		if !writeFailure(writer, http.StatusUnauthorized, head) {
			state.counts.writesFailed.add(1)
			state.observe(parent, faultWrite)
		}
		normal = true
		return
	}
	select {
	case state.slots <- struct{}{}:
		admitted = true
	default:
		state.counts.rejected.add(1)
		outcome = scrapeBusy
		state.observe(parent, faultBusy)
		if !writeFailure(writer, http.StatusServiceUnavailable, head) {
			state.counts.writesFailed.add(1)
			state.observe(parent, faultWrite)
		}
		normal = true
		return
	}
	// 外层槽必须覆盖采集、编码、响应写入及其真实defer和日志；预算到期不能提前开放同一份容量。
	state.counts.accepted.add(1)
	ctx, cancel := context.WithTimeout(parent, state.readTimeout)
	defer cancel()
	snapshot, err := state.reader.Snapshot(ctx, state.snapshotLimits)
	if err != nil {
		outcome = state.readFailure(parent, ctx, false, err)
		if !writeFailure(writer, http.StatusServiceUnavailable, head) {
			state.counts.writesFailed.add(1)
			state.observe(parent, faultWrite)
		}
		normal = true
		return
	}
	body, err := snapshot.Prometheus(ctx, state.textLimits)
	if err != nil {
		outcome = state.readFailure(parent, ctx, true, err)
		if !writeFailure(writer, http.StatusServiceUnavailable, head) {
			state.counts.writesFailed.add(1)
			state.observe(parent, faultWrite)
		}
		normal = true
		return
	}
	writer.Header().Set("Content-Type", metrics.PrometheusContentType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Length", strconv.Itoa(len(body)))
	writer.WriteHeader(http.StatusOK)
	if !head {
		n, writeErr := writer.Write(body)
		if writeErr != nil || n != len(body) {
			// 头或部分正文已发布，不能再追加错误页冒充另一份完整响应。
			state.counts.writesFailed.add(1)
			outcome = scrapeFailed
			state.observe(parent, faultWrite)
			normal = true
			return
		}
		state.counts.bytesWritten.add(uint64(len(body)))
	}
	state.counts.responsesWritten.add(1)
	outcome = scrapeOK
	state.recover(parent)
	httpLogger.DebugContext(parent, "Metrics response handler completed", "operation", "response_written", "owner_id", state.id, "body_bytes", len(body), "head", head)
	normal = true
}

// readFailure 业务作用：按原请求与派生预算事实记录固定失败原因，不调用读者错误的任意方法。
// 参数说明：
// - parent：原HTTP请求预算。
// - ctx：本次读取和编码的派生预算。
// - encoding：是否已经完成来源读取而处于文本编码阶段。
// - failure：只与本库已知容量哨兵比较，不格式化、不解包或做宿主错误分类。
// 返回：当前请求的唯一指标结局。客户端取消沿原诊断记录且不计出口失败，实际槽保留至返回。
func (s *handlerState) readFailure(parent, ctx context.Context, encoding bool, failure error) scrapeOutcome {
	if parent.Err() != nil {
		s.counts.canceled.add(1)
		httpLogger.DebugContext(parent, "Metrics request canceled", "operation", "request_canceled", "owner_id", s.id)
		return scrapeUnobserved
	}
	if encoding {
		s.counts.encodingsFailed.add(1)
	} else {
		s.counts.collectionsFailed.add(1)
	}
	switch {
	case ctx.Err() != nil:
		s.observe(parent, faultTimeout)
		return scrapeTimeout
	case failure == metrics.ErrCapacity || failure == metrics.ErrPrometheusCapacity:
		s.observe(parent, faultCapacity)
	case failure == metrics.ErrCollectorBusy:
		s.observe(parent, faultBusy)
		return scrapeBusy
	case encoding:
		s.observe(parent, faultEncoding)
	default:
		s.observe(parent, faultCollection)
	}
	return scrapeFailed
}

// writeFailure 业务作用：只交付固定且有界的协议错误，避免来源错误、路径或凭据进入响应。
// 参数说明：
// - writer：宿主响应写入者。
// - status：本包固定401、405或503状态。
// - head：HEAD只发布头而不写正文。
// 返回：所有同步写入完整返回时true；短写或错误false，不重试、不追加第二个响应。
func writeFailure(writer http.ResponseWriter, status int, head bool) bool {
	body := "metrics unavailable\n"
	if status == http.StatusMethodNotAllowed {
		body = "method not allowed\n"
	} else if status == http.StatusUnauthorized {
		body = "unauthorized\n"
	}
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Length", strconv.Itoa(len(body)))
	writer.WriteHeader(status)
	if head {
		return true
	}
	n, err := writer.Write([]byte(body))
	return err == nil && n == len(body)
}

// String 业务作用：处理器默认诊断不展开借用读者、目录或业务标签。
// 参数说明: 无。
// 返回：固定类型摘要。
func (h Handler) String() string {
	return "nametrics_http.Handler"
}

// GoString 业务作用：详细格式化同样保留来源及其固定身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (h Handler) GoString() string {
	return h.String()
}
