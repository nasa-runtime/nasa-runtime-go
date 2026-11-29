package naweb

import (
	"context"
	"errors"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxModernCryptoReplayEntries = 1 << 20
	maxModernCryptoReplayTTL     = 365 * 24 * time.Hour
)

var (
	ErrModernCryptoReplayCapacity = errors.New("naweb: crypto replay capacity exhausted")
	ErrModernCryptoReplayBackend  = errors.New("naweb: crypto replay storage unconfirmed")
)

// ModernCryptoReplayKey 是通过请求 AEAD 认证的占位身份，隐含方向 request。
type ModernCryptoReplayKey struct {
	TenantScope string
	KeyScope    string
	KeyID       string
	RequestID   [16]byte
}

// ModernCryptoReplayGuard 确认占位的实际结果，后端状态未知时不授予业务执行资格。
type ModernCryptoReplayGuard interface {
	// Reserve 业务作用：原子保留一个已认证请求的重放域，阻止重复交付。
	// 参数说明：
	// - ctx：本次存储操作的截止上下文。
	// - key：由可信路由及通过 AEAD 认证的请求建立的独立重放域。
	// - ttl：覆盖接受时间窗与业务处理期限的保留时间。
	// 返回：首次确认返回 true，有效重复返回 false，存储拒绝或未知返回错误且不放行业务。
	Reserve(ctx context.Context, key ModernCryptoReplayKey, ttl time.Duration) (bool, error)
	// Readiness 业务作用：确认存储当前可以执行重放占位。
	// 参数说明：
	// - ctx：本次探测的截止上下文。
	// 返回：可确认时返回空值；探测不占用任何业务请求标识。
	Readiness(ctx context.Context) error
}

// MemoryModernCryptoReplayGuard 提供单进程共享、无后台任务的有界占位表。
type MemoryModernCryptoReplayGuard struct {
	state *memoryModernCryptoReplayState
}

type memoryModernCryptoReplayState struct {
	mu      sync.Mutex
	limit   int
	entries map[ModernCryptoReplayKey]time.Time
	next    time.Time
}

// NewMemoryModernCryptoReplayGuard 业务作用：为单进程部署建立独立有界的重放存储。
// 参数说明：
// - maxEntries：最多同时保留的请求标识数，范围为 1 至 1,048,576。
// 返回：共享原占位状态的句柄；容量非法拒绝，重新创建存储会建立新占位域。
func NewMemoryModernCryptoReplayGuard(maxEntries int) (*MemoryModernCryptoReplayGuard, error) {
	if maxEntries < 1 || maxEntries > maxModernCryptoReplayEntries {
		return nil, ErrModernCryptoConfig
	}
	return &MemoryModernCryptoReplayGuard{
		state: &memoryModernCryptoReplayState{
			limit:   maxEntries,
			entries: make(map[ModernCryptoReplayKey]time.Time),
		},
	}, nil
}

// Reserve 业务作用：在共享互斥域检查并保留原请求，容量耗尽时保留已有防重放证据。
// 参数说明：
// - ctx：存储操作使用的上下文。
// - key：通过 AEAD 认证的路由与请求身份。
// - ttl：从占位时刻计算的保留时间，上限为 365 天。
// 返回：原子首次占位、原占位仍有效或失败；重复请求不延长期限。
func (guard *MemoryModernCryptoReplayGuard) Reserve(ctx context.Context, key ModernCryptoReplayKey, ttl time.Duration) (bool, error) {
	if guard == nil || guard.state == nil || ctx == nil || !key.valid() || ttl <= 0 || ttl > maxModernCryptoReplayTTL {
		return false, ErrModernCryptoConfig
	}
	state := guard.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	now := time.Now()
	if !state.next.IsZero() && !state.next.After(now) {
		state.expire(now)
	}
	if _, exists := state.entries[key]; exists {
		return false, nil
	}
	// 只回收实际到期占位；满载不能清掉仍有效的请求，否则同一请求可再次进入业务。
	if len(state.entries) == state.limit {
		return false, ErrModernCryptoReplayCapacity
	}
	expires := now.Add(ttl)
	state.entries[key] = expires
	if state.next.IsZero() || expires.Before(state.next) {
		state.next = expires
	}
	return true, nil
}

// Readiness 业务作用：核对单进程原占位表已构造且本次探测仍有效。
// 参数说明：
// - ctx：本次探测的上下文。
// 返回：可用时为空值；不新增占位，也不承诺同一时刻仍有新增容量。
func (guard *MemoryModernCryptoReplayGuard) Readiness(ctx context.Context) error {
	if guard == nil || guard.state == nil || ctx == nil {
		return ErrModernCryptoConfig
	}
	return ctx.Err()
}

// expire 业务作用：按同一单调时钟移除已到期重放证据，保存下一次可回收时刻。
// 参数说明：
// - now：持有原表互斥锁后取得的当前时刻。
// 返回：原表只保留有效记录，并更新最早到期时间。
func (state *memoryModernCryptoReplayState) expire(now time.Time) {
	state.next = time.Time{}
	for key, expiration := range state.entries {
		if !expiration.After(now) {
			delete(state.entries, key)
			continue
		}
		if state.next.IsZero() || expiration.Before(state.next) {
			state.next = expiration
		}
	}
}

// valid 业务作用：验证参与占位的可信租户域、密钥域与 kid 有界且可稳定编码。
// 参数说明: 无。
// 返回：所有域符合密钥环合同则为 true。
func (key ModernCryptoReplayKey) valid() bool {
	return validModernCryptoScope(key.TenantScope) && validModernCryptoScope(key.KeyScope) && validModernCryptoKeyID(key.KeyID)
}

// validModernCryptoScope 业务作用：限定由认证或静态配置确定的安全域，不改写原字节。
// 参数说明：
// - scope：待进入密钥或重放域的原 UTF-8 文本。
// 返回：1 至 128 字节且不含控制字符时为 true。
func validModernCryptoScope(scope string) bool {
	if len(scope) == 0 || len(scope) > 128 || !utf8.ValidString(scope) {
		return false
	}
	for _, char := range scope {
		if unicode.IsControl(char) {
			return false
		}
	}
	return true
}
