package napp

import (
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"nasa/naweb"
)

const (
	MaxLocalRateLimitClients = 100_000
	localRateLimitSweep      = time.Minute
)

// LocalRateLimitOptions 配置单副本每个实际客户端 IP 的令牌桶。
type LocalRateLimitOptions struct {
	RequestsPerSecond float64
	Burst             float64
	MaxClients        int
	SweepInterval     time.Duration
	TrustedProxies    []netip.Prefix
	MaxProxyHops      int
}

// LocalRateLimit 持有当前应用副本独立的客户端容量和令牌。
type LocalRateLimit struct {
	state *localRateLimitState
}

type localRateLimitState struct {
	mu         sync.Mutex
	entries    map[netip.Addr]localRateLimitBucket
	lastSweep  time.Time
	rate       float64
	burst      float64
	maxClients int
	sweep      time.Duration
	proxies    *naweb.ProxyPolicy
	fullBypass uint64
}

type localRateLimitBucket struct {
	tokens     float64
	lastRefill time.Time
}

// LocalRateLimitSnapshot 观察本副本的有界客户端表及其容量放行。
type LocalRateLimitSnapshot struct {
	TrackedClients   int
	CapacityBypasses uint64
}

// NewLocalRateLimit 构造独立的单副本客户端限流器。
//
// 业务作用：限制同一实际网络客户端的突发和持续速率，控制可追踪的客户端数量。
// 参数说明:
//   - options：有限正补充速率、至少一个令牌的突发、表容量、清扫间隔和可信代理。
//
// 返回：冻结的本地令牌桶；非法数值或信任配置拒绝，不连接 Redis 或启动后台任务。
func NewLocalRateLimit(options LocalRateLimitOptions) (*LocalRateLimit, error) {
	if options.MaxClients == 0 {
		options.MaxClients = MaxLocalRateLimitClients
	}
	if options.SweepInterval == 0 {
		options.SweepInterval = localRateLimitSweep
	}
	if options.MaxProxyHops == 0 {
		options.MaxProxyHops = naweb.MaxForwardedHops
	}
	if math.IsNaN(options.RequestsPerSecond) || math.IsInf(options.RequestsPerSecond, 0) || options.RequestsPerSecond <= 0 ||
		math.IsNaN(options.Burst) || options.Burst < 1 || options.Burst > 1<<53 ||
		options.MaxClients < 1 || options.MaxClients > MaxLocalRateLimitClients || options.SweepInterval < time.Millisecond {
		return nil, ErrRateLimitConfig
	}
	proxies, err := naweb.NewProxyPolicy(options.TrustedProxies, options.MaxProxyHops)
	if err != nil {
		return nil, ErrRateLimitConfig
	}
	return &LocalRateLimit{
		state: &localRateLimitState{
			entries:    make(map[netip.Addr]localRateLimitBucket),
			lastSweep:  time.Now(),
			rate:       options.RequestsPerSecond,
			burst:      options.Burst,
			maxClients: options.MaxClients,
			sweep:      options.SweepInterval,
			proxies:    proxies,
		},
	}, nil
}

// Middleware 在实际 HTTP 正文前施加本地客户端速率限制。
//
// 业务作用：按可信代理和真实对端决定客户端，超额不会进入业务和后续共享配额。
// 参数说明:
//   - next：下游原 HTTP 处理器。
//
// 返回：有效配置交付固定门禁。非法连接元数据、过期请求或令牌不足则完成固定拒绝响应。
func (limit *LocalRateLimit) Middleware(next http.Handler) (http.Handler, error) {
	if limit == nil || limit.state == nil || nilResourceValue(next) {
		return nil, ErrRateLimitConfig
	}
	state := limit.state
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := request.Context()
		if quotaRequestEnded(ctx) {
			writeQuotaResponse(writer, http.StatusServiceUnavailable, "rate limit service unavailable")
			return
		}
		client, err := state.proxies.ClientIP(request)
		if err != nil {
			// 非法可信代理链不能让当前请求跳过网络来源门禁。
			writeQuotaResponse(writer, http.StatusBadRequest, "invalid client address")
			return
		}
		wait := state.take(client)
		if wait != 0 {
			writer.Header().Set("Retry-After", strconv.FormatUint(wait, 10))
			writeQuotaResponse(writer, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		// 已消费的令牌保留计量，原请求失去资格后不进入后续业务。
		if quotaRequestEnded(ctx) {
			writeQuotaResponse(writer, http.StatusServiceUnavailable, "rate limit service unavailable")
			return
		}
		next.ServeHTTP(writer, request)
	}), nil
}

// Snapshot 观察当前实际跟踪的客户端数量和容量放行次数。
//
// 业务作用：让应用确认本副本的内存控制与缺席桶处理，无需取得任何客户端地址。
// 参数说明: 无。
// 返回：同一次锁内的独立统计，未初始化时返回零值。
func (limit *LocalRateLimit) Snapshot() LocalRateLimitSnapshot {
	if limit == nil || limit.state == nil {
		return LocalRateLimitSnapshot{}
	}
	state := limit.state
	state.mu.Lock()
	defer state.mu.Unlock()
	return LocalRateLimitSnapshot{
		TrackedClients:   len(state.entries),
		CapacityBypasses: state.fullBypass,
	}
}

// take 按单调时间尝试消费一个本地令牌。
//
// 业务作用：原子补充和扣减，清扫时只移除已经回满的桶，避免给活跃客户端提前补足额度。
// 参数说明:
//   - client：由原可信代理规则确认的实际客户端地址。
//
// 返回：准入时为零，拒绝时为向上取整的等待秒数；表满时仅从未登记的地址可绕过本层。
func (state *localRateLimitState) take(client netip.Addr) uint64 {
	state.mu.Lock()
	defer state.mu.Unlock()
	now := time.Now()
	if now.Sub(state.lastSweep) >= state.sweep {
		for address, bucket := range state.entries {
			if bucket.tokens+now.Sub(bucket.lastRefill).Seconds()*state.rate >= state.burst {
				delete(state.entries, address)
			}
		}
		state.lastSweep = now
	}
	bucket, exists := state.entries[client]
	if !exists {
		if len(state.entries) >= state.maxClients {
			// 表满后保留已登记客户端的约束，新地址不分配状态，由下游共享配额等门禁继续处理。
			if state.fullBypass < math.MaxUint64 {
				state.fullBypass++
			}
			return 0
		}
		bucket.tokens = state.burst
	} else {
		bucket.tokens = min(state.burst, bucket.tokens+now.Sub(bucket.lastRefill).Seconds()*state.rate)
	}
	bucket.lastRefill = now
	if bucket.tokens >= 1 {
		bucket.tokens--
		state.entries[client] = bucket
		return 0
	}
	state.entries[client] = bucket
	seconds := math.Ceil((1 - bucket.tokens) / state.rate)
	if seconds >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return max(uint64(seconds), 1)
}
