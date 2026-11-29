package nametrics_http

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"nasa/nabase/httpclient"
	metrics "nasa/nametrics-core"
)

var (
	// ErrRemoteWriteRejected 表示接收端明确拒绝或本地发布资格无效。
	ErrRemoteWriteRejected = errors.New("nametrics-http: remote write rejected")
	// ErrRemoteWriteRetryable 表示接收端限流、服务端失败或当前操作未取得应答。
	ErrRemoteWriteRetryable = errors.New("nametrics-http: remote write can be retried")
)

// RemoteWriteOptions 固定单批写入使用的目标、原传输和发送预算。
type RemoteWriteOptions struct {
	Client    *httpclient.Client
	Endpoint  string
	Timeout   time.Duration
	Limits    metrics.RemoteWriteLimits
	UserAgent *string
	// Token 每次返回可由发送方清理的独立凭据字节，nil 表示匿名。
	Token func(context.Context) ([]byte, error)
}

// RemoteWriter 向同一受信接收端执行显式单次远端指标写入。
type RemoteWriter struct {
	client  *httpclient.Client
	target  string
	headers http.Header
	timeout time.Duration
	limits  metrics.RemoteWriteLimits
	token   func(context.Context) ([]byte, error)
}

// RemoteWriteReceipt 表达原接收端状态和批次确认事实，不持有响应正文或凭据。
type RemoteWriteReceipt struct {
	StatusCode int
	Accepted   bool
}

// NewRemoteWriter 业务作用：在任何采集或凭据访问前固定 Prometheus 接收端与协议头。
// 参数说明：
// - options：宿主提供的有界 HTTP 客户端、显式端点和可选发送参数，缺省超时3秒。
// 返回：不执行网络的写入能力，非法目标或容量拒绝，原 HTTP 客户端保持宿主所有权。
func NewRemoteWriter(options RemoteWriteOptions) (*RemoteWriter, error) {
	if options.Timeout == 0 {
		options.Timeout = 3 * time.Second
	}
	if options.Limits == (metrics.RemoteWriteLimits{}) {
		options.Limits = metrics.DefaultRemoteWriteLimits()
	}
	if options.Client == nil || options.Timeout < 0 || options.Timeout > httpclient.MaxTimeout ||
		options.Limits.MaxSeries < 1 || options.Limits.MaxSeries > metrics.MaxMetricSeries ||
		options.Limits.MaxBytes < 1 || options.Limits.MaxBytes > metrics.MaxRemoteWriteBytes {
		return nil, ErrInvalid
	}
	headers := make(http.Header, 4)
	headers.Set("Content-Encoding", "snappy")
	headers.Set("Content-Type", "application/x-protobuf")
	headers.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	if options.UserAgent != nil {
		headers.Set("User-Agent", *options.UserAgent)
	}
	request, err := options.Client.NewRequest(httpclient.RequestConfig{
		URL:      options.Endpoint,
		Method:   http.MethodPost,
		External: true,
		Headers:  headers,
	})
	if err != nil {
		return nil, ErrInvalid
	}
	target, err := request.Description()
	if err != nil {
		return nil, ErrInvalid
	}
	return &RemoteWriter{
		client:  options.Client,
		target:  target.URL,
		headers: target.Headers,
		timeout: options.Timeout,
		limits:  options.Limits,
		token:   options.Token,
	}, nil
}

// Send 业务作用：对一个已冻结完整快照执行一次有界编码和远端提交。
// 参数说明：
// - ctx：编码、令牌获取和该次提交的取消与期限。
// - snapshot：同一来源完整快照。
// - timestampMillis：本批统一的 Unix 毫秒值，调用方负责跨批顺序。
// 返回：原端点的状态与确认。拒绝、取消或接收端失败返回区别明确的错误；不会自动重试。
func (w *RemoteWriter) Send(ctx context.Context, snapshot *metrics.Snapshot, timestampMillis int64) (RemoteWriteReceipt, error) {
	if ctx == nil || w == nil || w.client == nil {
		return RemoteWriteReceipt{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	batch, err := snapshot.RemoteWrite(ctx, timestampMillis, w.limits)
	if err != nil {
		return RemoteWriteReceipt{}, err
	}
	return w.sendBatch(ctx, batch)
}

// sendBatch 业务作用：在单次尝试预算内把同一份冻结协议正文交给固定接收端。
// 参数说明：
// - ctx：本批跨尝试的剩余预算。
// - batch：完整且只读的 Snappy 协议正文。
// 返回：原端状态和接收事实，失败时携带重试分类。总预算已结束时不再提取凭据或发送。
func (w *RemoteWriter) sendBatch(ctx context.Context, batch []byte) (RemoteWriteReceipt, error) {
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return RemoteWriteReceipt{}, errors.Join(ErrRemoteWriteRetryable, err)
	}
	headers := w.headers.Clone()
	if w.token != nil {
		if err := setRemoteWriteAuthorization(ctx, headers, w.token); err != nil {
			return RemoteWriteReceipt{}, err
		}
	}
	request, err := w.client.NewRequest(httpclient.RequestConfig{
		URL:      w.target,
		Method:   http.MethodPost,
		External: true,
		Headers:  headers,
		Body:     batch,
	})
	if err != nil {
		return RemoteWriteReceipt{}, errors.Join(ErrRemoteWriteRejected, err)
	}
	response, err := w.client.DoHeaders(ctx, request)
	return confirmedRemoteWrite(response, err)
}

// setRemoteWriteAuthorization 业务作用：只向固定端点发送经校验的单次 Bearer 凭据。
// 参数说明：
// - ctx：当前请求与凭据读取共享的期限。
// - headers：本次独占的协议头。
// - token：宿主授权的凭据获取回调，返回本次可清理的独立字节。
// 返回：授权头已设置或原请求应停止；错误及日志不包含原凭据。
func setRemoteWriteAuthorization(ctx context.Context, headers http.Header, token func(context.Context) ([]byte, error)) error {
	value, err := token(ctx)
	defer clear(value)
	if err != nil || ctx.Err() != nil || len(value) == 0 || len(value) > MaxAccessTokenBytes {
		return errors.Join(ErrRemoteWriteRejected, ctx.Err())
	}
	for _, char := range value {
		if char < 0x21 || char > 0x7e {
			return ErrRemoteWriteRejected
		}
	}
	headers.Set("Authorization", "Bearer "+string(value))
	return nil
}

// confirmedRemoteWrite 业务作用：用原状态裁决接收结果，避免已明确接收的批次因局部清理失败而被重发。
// 参数说明：
// - response：原端点已确认的响应头，可能未取得。
// - err：真实传输及清理的结果。
// 返回：2xx保留确认，429/5xx或传输无确认可供宿主按批次预算重试，其它状态明确拒绝。
func confirmedRemoteWrite(response *httpclient.Response, err error) (RemoteWriteReceipt, error) {
	if response == nil {
		if errors.Is(err, httpclient.ErrRequest) || errors.Is(err, httpclient.ErrClient) || errors.Is(err, httpclient.ErrClosed) {
			return RemoteWriteReceipt{}, errors.Join(ErrRemoteWriteRejected, err)
		}
		return RemoteWriteReceipt{}, errors.Join(ErrRemoteWriteRetryable, err)
	}
	status := response.StatusCode
	receipt := RemoteWriteReceipt{
		StatusCode: status,
		Accepted:   status >= 200 && status < 300,
	}
	if receipt.Accepted {
		return receipt, err
	}
	if status == http.StatusTooManyRequests || status >= 500 && status < 600 {
		return receipt, errors.Join(ErrRemoteWriteRetryable, err)
	}
	return receipt, errors.Join(ErrRemoteWriteRejected, err)
}

// String 业务作用：默认文本输出不展开接收端、协议头或凭据回调。
// 参数说明: 无。
// 返回：固定发送器类型名。
func (w RemoteWriter) String() string {
	return "nametrics_http.RemoteWriter"
}

// GoString 业务作用：详细文本输出保持发送目标和凭据身份私有。
// 参数说明: 无。
// 返回：固定发送器类型名。
func (w RemoteWriter) GoString() string {
	return w.String()
}

// LogValue 业务作用：只向结构化诊断交付发送器的固定类型。
// 参数说明: 无。
// 返回：不含地址、协议头或凭据的安全文本。
func (w RemoteWriter) LogValue() slog.Value {
	return slog.StringValue(w.String())
}
