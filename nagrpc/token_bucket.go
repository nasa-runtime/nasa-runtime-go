package nagrpc

import "time"

type tokenBucket struct {
	rate       uint32
	burst      float64
	tokens     float64
	lastRefill time.Time
}

// newTokenBucket 业务作用：为已经验证的准入边界建立可立即使用的有限初始容量。
// 参数说明：
// - rate：每秒允许补充的令牌数，零值保留可选门禁的无速率模式。
// - burst：该准入域可保存的最大令牌数。
// - now：初始化时的单调时刻。
// 返回：独立的初始满桶。
func newTokenBucket(rate, burst uint32, now time.Time) tokenBucket {
	return tokenBucket{
		rate:       rate,
		burst:      float64(burst),
		tokens:     float64(burst),
		lastRefill: now,
	}
}

// take 业务作用：按真实经过的单调时长补充额度，并尝试立即消费一次许可。
// 参数说明：
// - now：当前受管准入时刻。
// 返回：无需等待即可允许时为 true。共享调用者须串行访问此桶。
func (b *tokenBucket) take(now time.Time) bool {
	if b.rate == 0 {
		return true
	}
	b.tokens = min(b.burst, b.tokens+now.Sub(b.lastRefill).Seconds()*float64(b.rate))
	b.lastRefill = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
