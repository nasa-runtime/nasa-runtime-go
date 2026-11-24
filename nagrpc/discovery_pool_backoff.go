package nagrpc

import (
	"errors"
	"math/rand/v2"
	"time"

	"nasa/nadisc"
)

var (
	ErrDiscoveryBackoff         = errors.New("nagrpc: discovery connection is in backoff")
	ErrDiscoveryBackoffCapacity = errors.New("nagrpc: discovery backoff records exhausted")
)

type discoveryDialFailure struct {
	delay    time.Duration
	until    time.Time
	observed nadisc.Candidate
}

// reserveBackoffLocked 业务作用：在开始真实握手前预约本实例失败记录，保持退避总量和累计间隔有界。
// 参数说明：
// - id：本次拨号的完整实例身份，调用方持有池锁。
// 返回：本次失败后使用的抖动间隔。冷却中或失败目录满且没有可回收项时拒绝，不发起拨号。
func (s *discoveryPoolState) reserveBackoffLocked(id discoveryInstanceID) (time.Duration, error) {
	now := time.Now()
	prior, exists := s.failures[id]
	if exists && now.Before(prior.until) {
		return 0, ErrDiscoveryBackoff
	}
	if !exists && len(s.failures) == s.options.MaxConnections {
		// 仍在冷却或持有拨号的记录必须保留，不能靠新目标耗尽目录来绕开保护。
		var evict discoveryInstanceID
		var earliest time.Time
		for candidate, failure := range s.failures {
			if failure.until.IsZero() || now.Before(failure.until) {
				continue
			}
			if earliest.IsZero() || failure.until.Before(earliest) {
				evict, earliest = candidate, failure.until
			}
		}
		if earliest.IsZero() {
			return 0, ErrDiscoveryBackoffCapacity
		}
		delete(s.failures, evict)
	}
	delay := s.options.InitialConnectBackoff
	if exists {
		delay = min(prior.delay*2, s.options.MaxConnectBackoff)
	}
	s.failures[id] = discoveryDialFailure{delay: delay}
	jitter := time.Duration(rand.IntN(51) + 50)
	return delay * jitter / 100, nil
}
