package napp

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
	"nasa/nadis"
	"nasa/nalog"
)

const redisRateLimitScript = `local current = redis.call('INCR', KEYS[1])
     if current == 1 then
       redis.call('PEXPIRE', KEYS[1], ARGV[1])
     end
     local ttl = redis.call('PTTL', KEYS[1])
     return {current, ttl}`

const (
	maxRateLimitNamespaceBytes = 128
	maxRateLimitSubjectBytes   = 512
	rateLimitDigestPrefix      = "ratelimit:v2:"
)

var ErrRateLimitConfig = errors.New("napp: invalid distributed rate limit configuration")
var errRateLimitScope = errors.New("napp: distributed rate limit resource outside original application admission")

type redisRateLimitEval func(context.Context, string, int64) (any, error)

// RateLimitFailurePolicy 在共享计量不可用时选择是否继续放行。
type RateLimitFailurePolicy uint8

const (
	// RateLimitFailOpen 允许当前操作继续，调用方仍需服从原请求期限。
	RateLimitFailOpen RateLimitFailurePolicy = iota
	// RateLimitFailClosed 在无法确认配额时拒绝当前操作。
	RateLimitFailClosed
)

// RateLimitOutcome 描述一次准入和在拒绝时可用的等待建议。
type RateLimitOutcome struct {
	Allowed    bool
	RetryAfter time.Duration
}

// RateLimitProvider 按共享主体计量一次调用。
type RateLimitProvider interface {
	// Check 在共享窗口内计入一次命中并判断是否超过额度。
	//
	// 业务作用：在多副本间合并主体配额，包括被超额拒绝的命中。
	// 参数说明:
	//   - ctx：原请求或任务的期限及取消信号。
	//   - subject：调用方已核实的配额主体，敏感凭据须先摘要。
	//   - limit：共享窗口的正最大命中数。
	//   - window：首次命中后到期的窗口时长。
	//
	// 返回：本次准入，以及拒绝时建议的等待时长。
	Check(ctx context.Context, subject string, limit uint32, window time.Duration) RateLimitOutcome
}

// RedisRateLimitOptions 固定共享命名空间和后端故障政策。
type RedisRateLimitOptions struct {
	Namespace     string
	FailurePolicy RateLimitFailurePolicy
}

// RedisRateLimitProvider 使用同一 Redis 物理来源原子计量固定窗口。
type RedisRateLimitProvider struct {
	eval          redisRateLimitEval
	namespace     string
	policy        RateLimitFailurePolicy
	backendErrors atomic.Uint64
	invalidConfig atomic.Uint64
	faults        [2]nalog.EventGate
	metricsOwner  uint64
}

// RedisRateLimitSnapshot 是当前提供方已观察到的固定故障计数。
type RedisRateLimitSnapshot struct {
	BackendErrors uint64
	InvalidConfig uint64
}

// NewRedisRateLimitProvider 构造共享 Redis 固定窗口配额提供方。
//
// 业务作用：在业务准入前固定物理来源、命名空间和后端故障政策。
// 参数说明:
//   - client：所有副本实际共享的 Redis 客户端，生命周期由调用方管理。
//   - options：逻辑命名空间及固定放行或拒绝政策。
//
// 返回：配置有效时返回提供方；非法客户端、命名空间或政策返回固定配置错误。
func NewRedisRateLimitProvider(client redis.UniversalClient, options RedisRateLimitOptions) (*RedisRateLimitProvider, error) {
	if nilResourceValue(client) {
		return nil, ErrRateLimitConfig
	}
	return newRedisRateLimitProvider(options, func(ctx context.Context, key string, millis int64) (any, error) {
		return nadis.EvalOnce(ctx, client, redisRateLimitScript, []string{key}, millis)
	})
}

// newRedisRateLimitProvider 固定配额的实际执行入口。
//
// 业务作用：独立和原应用借用的 Redis 来源共用同一个窗口、错误政策和协议键。
// 参数说明:
//   - options：逻辑命名空间及已经选择的故障政策。
//   - eval：实际执行一次固定脚本的原来源入口。
//
// 返回：命名及政策有效时交付提供方，非法配置不建立部分对象。
func newRedisRateLimitProvider(options RedisRateLimitOptions, eval redisRateLimitEval) (*RedisRateLimitProvider, error) {
	if !utf8.ValidString(options.Namespace) || options.FailurePolicy > RateLimitFailClosed {
		return nil, ErrRateLimitConfig
	}
	return &RedisRateLimitProvider{
		eval:      eval,
		namespace: strings.Clone(options.Namespace),
		policy:    options.FailurePolicy,
	}, nil
}

// Check 依据实际 Redis 结果裁决一次配额消费。
//
// 业务作用：让首次命中原子开启窗口，后续每次命中均计数，未知回执不重发也不退款。
// 参数说明:
//   - ctx：本次业务原上下文。
//   - subject：原配额主体的 UTF-8 文本。
//   - limit：本窗口允许的正命中数。
//   - window：正窗口，Redis 仅使用整毫秒部分。
//
// 返回：已观察到的配额决策，或依预先冻结的故障政策裁决，拒绝附带最少一毫秒等待。
func (provider *RedisRateLimitProvider) Check(ctx context.Context, subject string, limit uint32, window time.Duration) RateLimitOutcome {
	if provider == nil || provider.eval == nil {
		return RateLimitOutcome{RetryAfter: max(window, time.Millisecond)}
	}
	millis := window.Milliseconds()
	if millis < 1 {
		return provider.invalid(ctx, time.Second)
	}
	if ctx == nil || limit == 0 || !utf8.ValidString(subject) {
		return provider.invalid(ctx, window)
	}
	if ctx.Err() != nil {
		return provider.unavailable(ctx, window)
	}
	key := redisRateLimitKey(provider.namespace, subject)
	reply, err := provider.eval(ctx, key, millis)
	if err == errRateLimitScope {
		// 原应用门禁拒绝不代表后端故障，故障放行政策不能替代应用准入。
		return RateLimitOutcome{RetryAfter: max(window, time.Millisecond)}
	}
	if err != nil || ctx.Err() != nil {
		return provider.unavailable(ctx, window)
	}
	values, ok := reply.([]any)
	if !ok || len(values) != 2 {
		// 缺少实际计数或合法窗口时不能将不完整应答视作已确认的放行。
		return provider.unavailable(ctx, window)
	}
	current, validCount := values[0].(int64)
	ttl, validTTL := values[1].(int64)
	if !validCount || !validTTL || current < 1 || ttl < -2 {
		return provider.unavailable(ctx, window)
	}
	provider.observe(ctx, 0, true)
	provider.observe(ctx, 1, true)
	if current <= int64(limit) {
		return RateLimitOutcome{Allowed: true}
	}
	if ttl <= 0 || ttl > (time.Duration(1<<63-1)).Milliseconds() {
		ttl = millis
	}
	return RateLimitOutcome{RetryAfter: time.Duration(ttl) * time.Millisecond}
}

// Snapshot 读取当前提供方已经观察到的限流后端和配置故障。
//
// 业务作用：为应用提供固定维度的故障诊断，无需连接 Redis 或读取主体。
// 参数说明: 无。
// 返回：两个独立累计值；没有提供方时两项均为零。
func (provider *RedisRateLimitProvider) Snapshot() RedisRateLimitSnapshot {
	if provider == nil {
		return RedisRateLimitSnapshot{}
	}
	return RedisRateLimitSnapshot{
		BackendErrors: provider.backendErrors.Load(),
		InvalidConfig: provider.invalidConfig.Load(),
	}
}

// invalid 在未向 Redis 发送前观察无效的计量配置。
//
// 业务作用：把部署参数异常与实际 Redis 传输故障区分开。
// 参数说明:
//   - ctx：原请求上下文，缺席时仅用于固定日志。
//   - retry：可向客户端交付的保守等待建议。
//
// 返回：依据已固定的故障政策裁决，累计配置故障。
func (provider *RedisRateLimitProvider) invalid(ctx context.Context, retry time.Duration) RateLimitOutcome {
	provider.invalidConfig.Add(1)
	provider.observe(ctx, 1, false)
	return provider.failureOutcome(retry)
}

// unavailable 收敛本次不可确认的计量结果。
//
// 业务作用：不公开原后端信息，也不根据错误推断是否已经计数。
// 参数说明:
//   - ctx：原 Redis 请求的上下文。
//   - retry：故障期间建议等待的原窗口。
//
// 返回：依据已经声明的故障政策放行或拒绝，累计后端故障。
func (provider *RedisRateLimitProvider) unavailable(ctx context.Context, retry time.Duration) RateLimitOutcome {
	provider.backendErrors.Add(1)
	provider.observe(ctx, 0, false)
	return provider.failureOutcome(retry)
}

// failureOutcome 按已经审计的政策处理不可确认的计量。
//
// 业务作用：保障后端故障时的行为由部署选择，不能由原请求决定。
// 参数说明:
//   - retry：没有可信剩余窗口时建议的保守等待时间。
//
// 返回：开放政策放行；关闭政策拒绝且提供正等待建议。
func (provider *RedisRateLimitProvider) failureOutcome(retry time.Duration) RateLimitOutcome {
	if provider.policy == RateLimitFailOpen {
		return RateLimitOutcome{Allowed: true}
	}
	return RateLimitOutcome{RetryAfter: max(retry, time.Millisecond)}
}

// observe 按固定事件域记录配额故障或实际恢复。
//
// 业务作用：限制重复诊断并保持主体、Redis 键和后端详情私有。
// 参数说明:
//   - ctx：当前请求的日志关联，可为空。
//   - category：后端或配置的固定事件位置。
//   - healthy：本次有真实成功计量作为恢复依据时为真。
//
// 返回：完成有限诊断，日志结果不改变原计量决策。
func (provider *RedisRateLimitProvider) observe(ctx context.Context, category int, healthy bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	name := [...]string{"backend_error", "invalid_config"}[category]
	policy := [...]string{"open", "closed"}[provider.policy]
	gate := &provider.faults[category]
	if healthy {
		if event := gate.Recovery(); event.Emit {
			applicationLogger.InfoContext(ctx, "distributed rate limit recovered", "operation", "rate_limit", "event", name, "failure_policy", policy, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
		return
	}
	if event := gate.Failure(); event.Emit {
		applicationLogger.WarnContext(ctx, "distributed rate limit unavailable", "operation", "rate_limit", "event", name, "failure_policy", policy, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}

// redisRateLimitKey 派生同一主体在原固定窗口中的 Redis 物理键。
//
// 业务作用：保留普通历史键及其尚未到期的计数，长文本和分隔符组合使用有界且跨端一致的摘要键。
// 参数说明:
//   - namespace：配额来源的原命名空间。
//   - subject：同一配额域内已核实的主体原文。
//
// 返回：原单冒号拼接键或固定前缀的分段 SHA-256 键。
func redisRateLimitKey(namespace, subject string) string {
	if len(namespace) > 0 && len(namespace) <= maxRateLimitNamespaceBytes && !strings.Contains(namespace, ":") &&
		len(subject) > 0 && len(subject) <= maxRateLimitSubjectBytes && !strings.Contains(subject, ":") {
		return namespace + ":" + subject
	}
	return rateLimitDigestPrefix + rateLimitDigest("", namespace, subject)
}

// rateLimitDigest 对配额来源的若干文本应用固定长度分界。
//
// 业务作用：使空值、分隔符与 UTF-8 字节组合保持跨端一致且不能改变字段边界。
// 参数说明:
//   - domain：固定散列用途；原 Redis 键合同使用空用途。
//   - segments：按原协议顺序参与散列的文本。
//
// 返回：固定长度的小写 SHA-256 十六进制文本，不回传输入字节。
func rateLimitDigest(domain string, segments ...string) string {
	var length [16]byte
	digest := sha256.New()
	_, _ = io.WriteString(digest, domain)
	for _, segment := range segments {
		binary.BigEndian.PutUint64(length[8:], uint64(len(segment)))
		_, _ = digest.Write(length[:])
		_, _ = io.WriteString(digest, segment)
	}
	return hex.EncodeToString(digest.Sum(nil))
}
