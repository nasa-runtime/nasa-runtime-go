package oauth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	MaxRemoteTimeout     = 365 * 24 * time.Hour
	MaxRemoteFetches     = 16
	MaxRemoteHeaderBytes = 64 << 10
)

var (
	ErrRemoteSourceInvalid = errors.New("oauth: invalid remote key source")
	ErrRemoteSourceClosed  = errors.New("oauth: remote key source admission closed")
	ErrRemoteSourceBusy    = errors.New("oauth: remote key source capacity exhausted")
	ErrRemoteFetchFailed   = errors.New("oauth: remote key fetch failed")
	ErrRemoteFetchTimedOut = errors.New("oauth: remote key fetch timed out")
	ErrRemoteFetchAborted  = errors.New("oauth: remote key fetch exited abnormally")
	ErrRemoteSourceClose   = errors.New("oauth: remote key source close observation failed")
	ErrFetchedKeysInvalid  = errors.New("oauth: fetched keys unavailable")
	remoteSourceSequence   atomic.Uint64
)

type RemoteKeySourceOptions struct {
	URI              string
	AllowedHosts     []string
	Timeout          time.Duration
	MaxResponseBytes int
	MaxKeys          int
	MaxInFlight      int
	RootCAs          *x509.CertPool
}

// RemoteKeySource 拥有固定URL的私有HTTP客户端及有限实际调用，不接收外部RoundTripper或关闭借用资源。
type RemoteKeySource struct {
	state *remoteKeySourceState
}

type remoteKeySourceState struct {
	id                uint64
	metadata          bool
	uri               *url.URL
	timeout           time.Duration
	maxBytes          int
	maxKeys           int
	limit             int
	client            *http.Client
	transport         *http.Transport
	mu                sync.Mutex
	pending           int
	started           uint64
	completed         uint64
	failed            uint64
	closing           bool
	announcing        bool
	announced         bool
	finalizing        bool
	closed            bool
	closeErr          error
	nativeCloseFailed atomic.Bool
	nativeAborted     atomic.Bool
	done              chan struct{}
	faults            remoteFaults
}

type RemoteKeySourceSnapshot struct {
	OwnerID           uint64
	Pending           int
	Started           uint64
	Completed         uint64
	Failed            uint64
	Closing           bool
	Closed            bool
	CloseFailed       bool
	NativeCloseFailed bool
}

// FetchedKeys 绑定完整受检集合与远端完整正文的实际取得时刻，不在延后交付时刷新证据时间。
type FetchedKeys struct {
	state *fetchedKeysState
}

type fetchedKeysState struct {
	keys       *keySetState
	source     *remoteKeySourceState
	observedAt time.Time
}

// DefaultRemoteKeySourceOptions 业务作用：提供固定远程JWKS来源的有限网络、正文与并发缺省。
// 参数说明: 无。
// 返回：3秒、1MiB、128项、单次实际并发；URI必须由宿主明确填写，不执行网络。
func DefaultRemoteKeySourceOptions() RemoteKeySourceOptions {
	return RemoteKeySourceOptions{
		Timeout:          3 * time.Second,
		MaxResponseBytes: MaxJWKSBytes,
		MaxKeys:          MaxKeys,
		MaxInFlight:      1,
	}
}

// NewRemoteKeySource 业务作用：冻结URL、显式TLS根与完整限额，建立不借用环境代理、凭据或自定义传输的独立来源。
// 参数说明：
// - options：固定URL、精确host范围、正预算和可选RootCAs；根证书池在任何日志回调之前复制。
// 返回：可并发调用的来源，不首拉、不安装注册表、不启动刷新循环；声明失败无HTTP副作用。
func NewRemoteKeySource(options RemoteKeySourceOptions) (source *RemoteKeySource, err error) {
	defer func() {
		observeRemotePlan(err == nil && source != nil)
	}()
	return newRemoteSource(options, MaxJWKSBytes, false)
}

// newRemoteSource 业务作用：为固定JWKS或metadata入口建立同一原生网络责任域，完整预检先于任何可重入观测。
// 参数说明：
// - options：已由对应入口约束的固定来源与TLS配置。
// - bodyLimit：当前协议允许的正文硬上限，不能由远端响应扩展。
// - metadata：固定观测类别；不改变URL、拨号、关闭或实际容量门禁。
// 返回：拥有私有传输的来源；构造无网络副作用，调用方仍须承担排干。
func newRemoteSource(options RemoteKeySourceOptions, bodyLimit int, metadata bool) (*RemoteKeySource, error) {
	uri, err := validateRemoteSourceOptions(options, bodyLimit)
	if err != nil {
		return nil, err
	}
	return prepareRemoteSource(options, uri, metadata)
}

// validateRemoteSourceOptions 业务作用：为装配声明纯内存预检完整网络限额与固定地址，不提前取得原生资源。
// 参数说明：
// - options：待冻结的原声明，调用期间不得并发改写。
// - bodyLimit：当前协议的正文硬上限。
// 返回：完整受检URL；失败不创建客户端、证书副本、日志或后台任务。
func validateRemoteSourceOptions(options RemoteKeySourceOptions, bodyLimit int) (*url.URL, error) {
	if options.Timeout <= 0 || options.Timeout > MaxRemoteTimeout || options.MaxResponseBytes <= 0 || options.MaxResponseBytes > bodyLimit || options.MaxKeys <= 0 || options.MaxKeys > MaxKeys || options.MaxInFlight <= 0 || options.MaxInFlight > MaxRemoteFetches {
		return nil, ErrRemoteSourceInvalid
	}
	return remoteURL(options.URI, options.AllowedHosts)
}

// prepareRemoteSource 业务作用：在完整纯预检后复制显式信任目录并取得固定原生传输责任。
// 参数说明：
// - options：与受检URL对应的原限额和显式CA池。
// - uri：仅由完整预检形成的独立URL。
// - metadata：固定协议观测类别。
// 返回：尚未联网的独立来源；私有客户端和关闭责任不交给外部替换。
func prepareRemoteSource(options RemoteKeySourceOptions, uri *url.URL, metadata bool) (*RemoteKeySource, error) {
	var roots *x509.CertPool
	if options.RootCAs != nil {
		roots = options.RootCAs.Clone()
	}
	id, err := nextRemoteSourceID()
	if err != nil {
		return nil, err
	}
	dialer := &net.Dialer{
		Timeout:       options.Timeout,
		Resolver:      &net.Resolver{PreferGo: true},
		FallbackDelay: -1,
	}
	if uri.Scheme == "http" {
		dialer.ControlContext = func(_ context.Context, _ string, endpoint string, _ syscall.RawConn) error {
			return loopbackEndpoint(endpoint)
		}
	}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			RootCAs:    roots,
			MinVersion: tls.VersionTLS12,
			NextProtos: []string{"http/1.1"},
		},
		TLSHandshakeTimeout:    options.Timeout,
		ResponseHeaderTimeout:  options.Timeout,
		MaxResponseHeaderBytes: MaxRemoteHeaderBytes,
		MaxConnsPerHost:        options.MaxInFlight,
		DisableCompression:     true,
		// 每次请求独立关闭连接，避免未受理的后续响应或空闲通道正文进入传输层默认诊断。
		DisableKeepAlives: true,
		TLSNextProto:      map[string]func(string, *tls.Conn) http.RoundTripper{},
	}
	state := &remoteKeySourceState{
		id:        id,
		metadata:  metadata,
		uri:       uri,
		timeout:   options.Timeout,
		maxBytes:  options.MaxResponseBytes,
		maxKeys:   options.MaxKeys,
		limit:     options.MaxInFlight,
		transport: transport,
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		done: make(chan struct{}),
	}
	// 传输层可能分离请求取消信号；拨号与TLS始终使用私有调用票据中的原预算，并跟踪实际关闭。
	transport.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		call, ok := ctx.Value(remoteCallKey{}).(*remoteCallState)
		if !ok || call.source != state {
			return nil, ErrRemoteSourceInvalid
		}
		return call.dial(dialer, network, endpoint, nil)
	}
	transport.DialTLSContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		call, ok := ctx.Value(remoteCallKey{}).(*remoteCallState)
		if !ok || call.source != state {
			return nil, ErrRemoteSourceInvalid
		}
		config := transport.TLSClientConfig.Clone()
		config.ServerName = uri.Hostname()
		return call.dial(dialer, network, endpoint, config)
	}
	source := &RemoteKeySource{state: state}
	remoteLogger.Info("remote authorization source prepared", "operation", state.operation("source_ready"), "owner_id", id, "capacity", options.MaxInFlight)
	return source, nil
}

// nextRemoteSourceID 业务作用：分配固定进程内诊断身份，计数耗尽时拒绝新来源而不回绕复用身份。
// 参数说明: 无。
// 返回：唯一正本地编号；不是来源可信证明、租约或fencing令牌。
func nextRemoteSourceID() (uint64, error) {
	for {
		current := remoteSourceSequence.Load()
		if current == ^uint64(0) {
			return 0, ErrCapacity
		}
		if remoteSourceSequence.CompareAndSwap(current, current+1) {
			return current + 1, nil
		}
	}
}

// Fetch 业务作用：按固定来源获取完整JWKS并保留实际读取、正文关闭、取消桥接及日志退出责任。
// 参数说明：
// - ctx：本次调用预算与显式日志任务context；值不传入HTTP客户端，nil拒绝。
// 返回：预算内完整受检集合及原取得时刻；任何拒绝不交付部分材料，不更新注册表、不重试或跟随重定向。
func (s *RemoteKeySource) Fetch(ctx context.Context) (result *FetchedKeys, err error) {
	if s == nil || s.state == nil || ctx == nil {
		return nil, ErrRemoteSourceInvalid
	}
	state := s.state
	err = state.fetch(ctx, func(body []byte, received time.Time) (int, error) {
		keys, err := newKeySet(body, state.maxKeys)
		if err != nil {
			return 0, err
		}
		result = &FetchedKeys{state: &fetchedKeysState{
			keys:       keys.state,
			source:     state,
			observedAt: received,
		}}
		return len(keys.state.keys), nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// fetch 业务作用：在原固定来源的真实责任域内完成网络、协议解码与同步观测，失败不授予材料交付资格。
// 参数说明：
// - ctx：调用者预算及显式日志任务关联，值不传入HTTP。
// - validate：组件内部的完整协议校验，不接受外部插件或替换传输。
// 返回：实际清理完成且预算仍有效才nil；异常退出仍保留关闭责任并按失败计费。
func (state *remoteKeySourceState) fetch(ctx context.Context, validate func([]byte, time.Time) (int, error)) (err error) {
	deadline := time.Now().Add(state.timeout)
	if ctx.Err() != nil {
		return remoteParentError(ctx)
	}
	if parentDeadline, exists := ctx.Deadline(); exists && parentDeadline.Before(deadline) {
		deadline = parentDeadline
	}
	parentDone := ctx.Done()
	call, cancel := context.WithDeadline(context.Background(), deadline)
	state.mu.Lock()
	if state.closing || state.pending == state.limit {
		failure := ErrRemoteSourceBusy
		if state.closing {
			failure = ErrRemoteSourceClosed
		}
		state.mu.Unlock()
		cancel()
		state.observe(ctx, failure, 0, 0)
		return failure
	}
	// 原来源先预约实际名额，再创建唯一取消桥接，防止拒绝请求产生不受容量约束的后台任务。
	state.pending++
	state.started = remoteCount(state.started)
	state.mu.Unlock()
	finished, bodyReturned := false, false
	defer func() {
		if !finished {
			err = ErrRemoteFetchAborted
		}
		state.finishFetch(err)
	}()
	lifetime := newRemoteCall(call, state)
	lifetime.cancel = cancel
	bridgeDone := make(chan struct{})
	go func() {
		defer close(bridgeDone)
		select {
		case <-parentDone:
			cancel()
		case <-call.Done():
		}
	}()
	defer func() {
		cancel()
		<-bridgeDone
		if closeErr := lifetime.closeAndWait(); closeErr != nil {
			err = closeErr
			state.observe(ctx, err, 0, 0)
		}
		if state.nativeAborted.Load() {
			err = ErrRemoteFetchAborted
			state.observe(ctx, err, 0, 0)
		}
		if !bodyReturned {
			return
		}
		if err == nil {
			if !time.Now().Before(deadline) {
				err = ErrRemoteFetchTimedOut
			} else {
				select {
				case <-parentDone:
					err = context.Canceled
				default:
				}
			}
			if err != nil {
				state.observe(ctx, err, 0, 0)
			}
		}
		finished = true
	}()
	select {
	case <-parentDone:
		cancel()
	default:
	}
	native := context.WithValue(call, remoteCallKey{}, lifetime)
	body, received, err := state.read(native)
	if budgetErr := remoteCallError(call); budgetErr != nil {
		err = budgetErr
	}
	var items int
	if err == nil {
		items, err = validate(body, received)
	}
	state.observe(ctx, err, len(body), items)
	// 解析与同步日志不得把已经结束的调用预算变成新的发布资格，取得时刻也不按延后交付重算。
	if err == nil {
		if budgetErr := remoteCallError(call); budgetErr != nil {
			err = budgetErr
			state.observe(ctx, err, 0, 0)
		}
	}
	bodyReturned = true
	return err
}

// read 业务作用：使用私有原生传输执行一次GET，长度声明与实际流量双重限制，正文真实Close后才返回。
// 参数说明：
// - ctx：无调用者值和trace回调的固定原预算。
// 返回：完整原始正文及其实际接收时刻；状态、编码、长度、网络或关闭失败均不交付部分结果。
func (s *remoteKeySourceState) read(ctx context.Context) (body []byte, received time.Time, err error) {
	if err := remoteCallError(ctx); err != nil {
		return nil, time.Time{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.uri.String(), nil)
	if err != nil {
		return nil, time.Time{}, ErrRemoteFetchFailed
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Cache-Control", "no-cache")
	response, err := s.client.Do(request)
	if err != nil {
		return nil, time.Time{}, ErrRemoteFetchFailed
	}
	defer func() {
		if closeErr := response.Body.Close(); closeErr != nil && err == nil {
			body, received, err = nil, time.Time{}, ErrRemoteFetchFailed
		}
	}()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, time.Time{}, ErrRemoteFetchFailed
	}
	encoding := response.Header.Values("Content-Encoding")
	if len(encoding) > 1 || len(encoding) == 1 && encoding[0] != "" && !strings.EqualFold(encoding[0], "identity") {
		return nil, time.Time{}, ErrRemoteFetchFailed
	}
	if response.ContentLength > int64(s.maxBytes) {
		return nil, time.Time{}, ErrCapacity
	}
	// 不信任Content-Length的完整性，未知或虚报的流仍只接收上限加一个探测字节。
	body, err = io.ReadAll(io.LimitReader(response.Body, int64(s.maxBytes)+1))
	if err != nil {
		return nil, time.Time{}, ErrRemoteFetchFailed
	}
	if len(body) > s.maxBytes {
		return nil, time.Time{}, ErrCapacity
	}
	return body, time.Now(), nil
}

// remoteCallError 业务作用：以组件自建预算和单调截止时刻判断调用失效，不依赖定时通知恰好及时调度。
// 参数说明：
// - ctx：组件创建的原生调用context。
// 返回：期限耗尽为固定超时，原取消为context.Canceled；仍有效为nil，不保留任意网络错误链。
func remoteCallError(ctx context.Context) error {
	if deadline, exists := ctx.Deadline(); exists && !time.Now().Before(deadline) {
		return ErrRemoteFetchTimedOut
	}
	if err := ctx.Err(); err != nil {
		if err == context.Canceled {
			return context.Canceled
		}
		return ErrRemoteFetchTimedOut
	}
	return nil
}

// remoteParentError 业务作用：把父context的标准取消合同收敛到固定类别，不展开调用者错误正文。
// 参数说明：
// - ctx：调用前已经结束的父context。
// 返回：标准期限耗尽为固定超时，其余失效按取消处理，不启动任何网络或桥接任务。
func remoteParentError(ctx context.Context) error {
	if ctx.Err() == context.DeadlineExceeded {
		return ErrRemoteFetchTimedOut
	}
	return context.Canceled
}

// KeySet 业务作用：交付同一次完整远程响应的原受检集合，不暴露可变公钥或来源客户端。
// 参数说明: 无。
// 返回：独立只读句柄；零值结果拒绝，来源随后关闭不改写已经取得的材料。
func (f *FetchedKeys) KeySet() (*KeySet, error) {
	if f == nil || f.state == nil {
		return nil, ErrFetchedKeysInvalid
	}
	return &KeySet{state: f.state.keys}, nil
}

// ObservedAt 业务作用：为后续新鲜度窗口提供完整正文实际取得的单调时刻，防止解析或日志延迟续长证据。
// 参数说明: 无。
// 返回：原time.Now值的独立副本；零值结果拒绝，不代表远端签发时刻、租约或外部fencing权威。
func (f *FetchedKeys) ObservedAt() (time.Time, error) {
	if f == nil || f.state == nil {
		return time.Time{}, ErrFetchedKeysInvalid
	}
	return f.state.observedAt, nil
}
