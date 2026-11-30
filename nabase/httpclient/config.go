package httpclient

import (
	"crypto/x509"
	"errors"
	"hash/maphash"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

const (
	MaxTimeout       = 24 * time.Hour
	MaxInFlight      = 4096
	MaxResponseBytes = 16 << 20
	MaxServices      = 65536
	MaxInstances     = 4096
)

// MaxHTTPSBodyBytes 是专用 HTTPS 客户端可显式选择的请求或响应正文上限。
const MaxHTTPSBodyBytes = 64 << 20

var (
	ErrConfig            = errors.New("nabase/httpclient: configuration rejected")
	ErrClient            = errors.New("nabase/httpclient: client unavailable")
	ErrClientOwnership   = errors.New("nabase/httpclient: client ownership required")
	ErrContext           = errors.New("nabase/httpclient: context unavailable")
	ErrBusy              = errors.New("nabase/httpclient: capacity exhausted")
	ErrDiscoveryDisabled = errors.New("nabase/httpclient: discovery unavailable")
	ErrDiscovery         = errors.New("nabase/httpclient: discovery failed")
	ErrNoInstances       = errors.New("nabase/httpclient: no available instance")
	ErrServiceCapacity   = errors.New("nabase/httpclient: service directory exhausted")
	ErrTransport         = errors.New("nabase/httpclient: transport outcome unknown")
	ErrResponse          = errors.New("nabase/httpclient: response incomplete")
	ErrResponseLimit     = errors.New("nabase/httpclient: response budget exceeded")
	ErrBodyClose         = errors.New("nabase/httpclient: response close failed")
	ErrStatus            = errors.New("nabase/httpclient: HTTP status rejected")
	ErrEncode            = errors.New("nabase/httpclient: request encoding failed")
	ErrDecode            = errors.New("nabase/httpclient: JSON response decoding failed")
	ErrEmptyResponse     = errors.New("nabase/httpclient: JSON response empty")
	ErrClosed            = errors.New("nabase/httpclient: admission stopped")
	ErrClose             = errors.New("nabase/httpclient: close incomplete")
	ErrAdmission         = errors.New("nabase/httpclient: discovery admission rejected")
)

type Config struct {
	HTTPHostAsService bool
	Timeout           time.Duration
	MaxInFlight       int
	MaxRequestBytes   int
	MaxResponseBytes  int
	MaxServices       int
	MaxInstances      int
}

type Client struct {
	state     *clientState
	admission RecorderAdmission
}

type clientState struct {
	id        uint64
	config    Config
	transport http.RoundTripper
	discovery Discovery
	observed  *observedSource
	httpsOnly bool
	tlsRoots  *x509.CertPool
	mu        sync.Mutex
	active    int
	stopped   bool
	closed    bool
	owned     *http.Transport
	drained   chan struct{}
	done      chan struct{}
	closeErr  error
	services  map[string]uint64
	seed      maphash.Seed
	failures  [19]nalog.EventGate
	busy      nalog.EventGate
	stopping  nalog.EventGate
	waiting   nalog.EventGate
}

var clientSequence atomic.Uint64

// DefaultConfig 业务作用：给显式HTTP客户端提供总期限、真实并发及输入输出和服务目录的有限缺省预算。
// 参数说明: 无。
// 返回：10秒、64并发、16MiB请求、2MiB响应、1024服务与1024候选；只返回数据，不建池或连接发现后端。
func DefaultConfig() Config {
	return Config{
		Timeout:          10 * time.Second,
		MaxInFlight:      64,
		MaxRequestBytes:  MaxRequestBodyBytes,
		MaxResponseBytes: 2 << 20,
		MaxServices:      1024,
		MaxInstances:     1024,
	}
}

// NewClient 业务作用：借用已有并发安全传输创建普通HTTP调用能力，明确与发现模式隔离。
// 参数说明：
// - config：完整正预算；不通过零值推断无限期限或容量。
// - transport：由宿主持有并负责关闭的共享RoundTripper，本组件不修改或接管其配置。
// 返回：只装配本地额度的客户端；非法预算或空传输拒绝，无网络操作。不隐式使用全局默认客户端或创建连接池。
func NewClient(config Config, transport http.RoundTripper) (*Client, error) {
	return newClient(config, transport, nil, nil, false)
}

// NewDiscoveryClient 业务作用：把注册发现消费能力与共享HTTP传输绑定到同一显式客户端，支持服务调用及普通远程调用。
// 参数说明：
// - config：总调用和有限服务目录预算。
// - transport：宿主提供并负责关闭的并发安全共享传输。
// - discovery：提供当前实例事实的共享发现后端；注册、连接、缓存和关闭由其原owner负责。
// 返回：本地装配的双模式客户端；非法或空依赖拒绝，不发发现或HTTP请求。显式外部调用不查询该发现后端。
func NewDiscoveryClient(config Config, transport http.RoundTripper, discovery Discovery) (*Client, error) {
	if nilDependency(discovery) {
		return nil, ErrConfig
	}
	return newClient(config, transport, discovery, nil, false)
}

// newClient 业务作用：在借用资源前完整验证固定预算，创建不可变客户端及有界服务选址状态。
// 参数说明：
// - config：将按值冻结的运行预算。
// - transport：明确借用的HTTP传输。
// - discovery：可选的借用发现能力，空值表示只能普通直连。
// - observed：可选共享观察源，与 discovery 入口互斥。
// - httpsOnly：是否由专用 HTTPS 连接池承担更高的正文预算。
// 返回：有效客户端；预算、依赖或进程内关联身份耗尽时拒绝，不发布半份客户端或触碰外部资源。
func newClient(config Config, transport http.RoundTripper, discovery Discovery, observed *observedSource, httpsOnly bool) (*Client, error) {
	requestLimit, responseLimit := MaxRequestBodyBytes, MaxResponseBytes
	if httpsOnly {
		requestLimit, responseLimit = MaxHTTPSBodyBytes, MaxHTTPSBodyBytes
	}
	if config.Timeout <= 0 || config.Timeout > MaxTimeout ||
		config.MaxInFlight <= 0 || config.MaxInFlight > MaxInFlight ||
		config.MaxRequestBytes <= 0 || config.MaxRequestBytes > requestLimit ||
		config.MaxResponseBytes <= 0 || config.MaxResponseBytes > responseLimit ||
		config.MaxServices <= 0 || config.MaxServices > MaxServices ||
		config.MaxInstances <= 0 || config.MaxInstances > MaxInstances ||
		nilDependency(transport) || discovery != nil && observed != nil ||
		config.HTTPHostAsService && discovery == nil && observed == nil {
		return nil, ErrConfig
	}
	var id uint64
	for {
		current := clientSequence.Load()
		if current == ^uint64(0) {
			return nil, ErrClient
		}
		if clientSequence.CompareAndSwap(current, current+1) {
			id = current + 1
			break
		}
	}
	result := &Client{state: &clientState{
		id:        id,
		config:    config,
		transport: transport,
		discovery: discovery,
		observed:  observed,
		httpsOnly: httpsOnly,
		drained:   make(chan struct{}),
		done:      make(chan struct{}),
		services:  make(map[string]uint64),
		seed:      maphash.MakeSeed(),
	}}
	httpLogger.Info("HTTP client prepared", "client_id", id, "discovery", discovery != nil || observed != nil)
	return result, nil
}

// nilDependency 业务作用：拒绝接口中藏有的空指针依赖，避免已经受理请求后才通过调用空实现失败。
// 参数说明：
// - value：仅检查是否存在的传输或发现接口，不调用其方法。
// 返回：接口本身或其可空具体值为空时为真，无反射写入或资源动作。
func nilDependency(value any) bool {
	if value == nil {
		return true
	}
	actual := reflect.ValueOf(value)
	switch actual.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return actual.IsNil()
	default:
		return false
	}
}
