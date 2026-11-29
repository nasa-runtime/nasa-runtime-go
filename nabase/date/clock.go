package date

import (
	"cmp"
	"math"
	"sync"
	"time"
)

const maxMonotonicDuration = time.Duration(math.MaxInt64)

var systemMonotonicBase = sync.OnceValue(time.Now)

// MonotonicInstant 保存相对于一组时钟共同基准的非负偏移。零值是该组的基准。
// 只有同一基准生成的时刻能比较，偏移不能用于跨进程协议或分布式控制权。
type MonotonicInstant struct {
	sinceBase time.Duration
}

// NewMonotonicInstant 业务作用：让注入时钟在自己的基准上构造可比较的相对时刻。
// 参数说明：
// - sinceBase：调用方时钟基准的非负偏移。
// 返回：非负偏移返回原值和 true，负值返回零时刻和 false。
func NewMonotonicInstant(sinceBase time.Duration) (MonotonicInstant, bool) {
	if sinceBase < 0 {
		return MonotonicInstant{}, false
	}
	return MonotonicInstant{sinceBase: sinceBase}, true
}

// SinceBase 业务作用：读取该时刻相对私有基准的偏移，供同组时钟的边界判断。
// 参数说明: 无。
// 返回：原非负偏移。
func (instant MonotonicInstant) SinceBase() time.Duration {
	return instant.sinceBase
}

// Compare 业务作用：比较同基准的两个单调时刻，供期限和到期顺序判断。
// 参数说明：
// - other：与当前时刻使用相同私有基准的另一时刻。
// 返回：当前时刻更早、相同或更晚时分别为 -1、0、1。
func (instant MonotonicInstant) Compare(other MonotonicInstant) int {
	return cmp.Compare(instant.sinceBase, other.sinceBase)
}

// SaturatingDurationSince 业务作用：计算同基准内的非负耗时，避免逆序观察产生负预算。
// 参数说明：
// - earlier：与当前时刻使用相同基准的起点。
// 返回：当前时刻晚于起点时返回精确差值，否则返回零。
func (instant MonotonicInstant) SaturatingDurationSince(earlier MonotonicInstant) time.Duration {
	return max(0, instant.sinceBase-earlier.sinceBase)
}

// CheckedAdd 业务作用：从当前单调时刻构造精确的未来期限。
// 参数说明：
// - delta：相对当前时刻的非负增量。
// 返回：所求期限可表达时返回精确时刻和 true，负增量或溢出时返回零时刻和 false。
func (instant MonotonicInstant) CheckedAdd(delta time.Duration) (MonotonicInstant, bool) {
	if delta < 0 || delta > maxMonotonicDuration-instant.sinceBase {
		return MonotonicInstant{}, false
	}
	return MonotonicInstant{sinceBase: instant.sinceBase + delta}, true
}

// SaturatingAdd 业务作用：构造不会因较大间隔而回绕的未来时刻。
// 参数说明：
// - delta：相对当前时刻的增量，负值按零处理。
// 返回：返回精确时刻，溢出时固定在 Go time.Duration 的最大时刻。
func (instant MonotonicInstant) SaturatingAdd(delta time.Duration) MonotonicInstant {
	increase := min(max(0, delta), maxMonotonicDuration-instant.sinceBase)
	return MonotonicInstant{sinceBase: instant.sinceBase + increase}
}

// MonotonicClock 提供同一基准的非递减时刻，用于进程内期限、TTL、退避与耗时。
type MonotonicClock interface {
	// MonotonicNow 业务作用：读取计量本地期限的当前单调时刻。
	// 参数说明: 无。
	// 返回：同一基准的非递减偏移。
	MonotonicNow() MonotonicInstant
}

// UTCClock 提供可能因校时回拨的墙钟，用于协议时间窗和审计时间戳。
type UTCClock interface {
	// UTCNow 业务作用：读取供协议和审计使用的 UTC 墙钟。
	// 参数说明: 无。
	// 返回：当前 UTC 时间，可以回拨。
	UTCNow() time.Time
}

// SystemClock 实现两种时钟。零值可直接使用，多份句柄共享进程级单调基准。
type SystemClock struct{}

// MonotonicNow 业务作用：取得操作系统单调时钟相对于当前进程固定基准的时刻。
// 参数说明: 无。
// 返回：同一进程的时钟句柄可以比较此偏移。
func (SystemClock) MonotonicNow() MonotonicInstant {
	return MonotonicInstant{sinceBase: time.Since(systemMonotonicBase())}
}

// UTCNow 业务作用：取得操作系统实际墙钟时间，供时间戳和协议时间窗使用。
// 参数说明: 无。
// 返回：当前 UTC 墙钟时刻，保留真实系统校时行为。
func (SystemClock) UTCNow() time.Time {
	return time.Now().UTC()
}
