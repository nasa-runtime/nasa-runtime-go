package job

import (
	"errors"
	"log/slog"
	"time"
)

var ErrExecutorAuthorityExpired = errors.New("nadis/job: executor local authority expired")

type ExecutorLiveness struct {
	Remaining         time.Duration
	HeartbeatRevision int64
}

// Liveness 业务作用：复验当前注册表最后采用的保守单调存活窗口，过期后永久关闭登记及心跳入口。
// 参数说明: 无。
// 返回：当前观察时刻的剩余预算与采用修订；未确认、未决、撤权或过期均拒绝。快照不提供持续授权，不证明Handler、订阅、节点资格或执行租约。
func (r *ExecutorRegistry) Liveness() (result ExecutorLiveness, err error) {
	if r == nil || r.state == nil {
		return result, ErrExecutorRegistry
	}
	s := r.state
	s.mu.Lock()
	err = s.checkLivenessLocked(time.Now())
	if err == nil && (s.authorityStarted.IsZero() || s.registrationUncertain || s.pendingHeartbeat != nil) {
		err = ErrExecutorHeartbeatUnconfirmed
	}
	if err == nil {
		result = ExecutorLiveness{
			Remaining:         s.remainingLocked(time.Now()),
			HeartbeatRevision: s.authorityRevision,
		}
		if result.Remaining == 0 {
			s.admission.close()
			s.authorityExpired, s.withdrawn = true, true
			result, err = ExecutorLiveness{}, ErrExecutorAuthorityExpired
		}
	}
	s.mu.Unlock()
	if err == ErrExecutorAuthorityExpired {
		s.observeAuthorityExpiry()
	}
	return result, err
}

// remainingLocked 业务作用：只用进程单调时钟消耗已确认窗口，避免墙钟回拨与巨大时长相加改变截止。
// 参数说明：
// - now：持有控制锁时取得的当前单调时刻。
// 返回：非负剩余预算；没有窗口、时钟倒退或预算耗尽均为零。调用方必须持有控制锁。
func (s *executorRegistryState) remainingLocked(now time.Time) time.Duration {
	if s.authorityStarted.IsZero() {
		return 0
	}
	elapsed := now.Sub(s.authorityStarted)
	if elapsed < 0 || elapsed >= s.authorityBudget {
		return 0
	}
	return s.authorityBudget - elapsed
}

// checkLivenessLocked 业务作用：先撤销已耗尽的本地窗口，再判断入口状态，禁止任何后续确认复活旧进程权威。
// 参数说明：
// - now：控制锁内的当前单调时刻。
// 返回：初次登记尚无窗口或既有窗口仍活跃时nil；过期或撤权为固定错误。调用方持锁，日志只能解锁后输出。
func (s *executorRegistryState) checkLivenessLocked(now time.Time) error {
	if s.authorityExpired || (!s.authorityStarted.IsZero() && s.remainingLocked(now) == 0) {
		// 过期是本实例的终态；远端迟到成功不能重新开放本地入口，全部注销责任继续保留。
		s.admission.close()
		s.authorityExpired, s.withdrawn = true, true
		return ErrExecutorAuthorityExpired
	}
	if s.withdrawn {
		return ErrExecutorWithdrawn
	}
	return nil
}

// adoptLivenessLocked 业务作用：仅在旧窗口尚未耗尽时采用本次完整回执的保守预算，持久事实与本地授权分别处理。
// 参数说明：
// - started：真实EVAL之前取得的本地单调时刻。
// - remainingMillis：本次回执ExpireAt减RedisNow，已通过协议范围校验。
// - revision：完整回执的心跳修订。
// 返回：本地窗口仍可采用时nil；旧窗口或新预算已经耗尽则永久撤权并返回过期，调用方仍须交付原完整持久回执。调用方必须持锁。
func (s *executorRegistryState) adoptLivenessLocked(started time.Time, remainingMillis, revision int64) error {
	now := time.Now()
	if s.authorityExpired || (!s.authorityStarted.IsZero() && s.remainingLocked(now) == 0) {
		s.admission.close()
		s.authorityExpired, s.withdrawn = true, true
		return ErrExecutorAuthorityExpired
	}
	if remainingMillis <= 0 || remainingMillis > MaxRuntimeDurationMillis {
		s.admission.close()
		s.authorityExpired, s.withdrawn = true, true
		return ErrExecutorAuthorityExpired
	}
	budget := time.Duration(remainingMillis) * time.Millisecond
	elapsed := now.Sub(started)
	if elapsed < 0 || elapsed >= budget {
		s.admission.close()
		s.authorityExpired, s.withdrawn = true, true
		return ErrExecutorAuthorityExpired
	}
	// 起点在网络命令之前，完整往返都从服务端剩余窗口扣除；不把接收时刻当成新窗口起点。
	s.authorityStarted, s.authorityBudget, s.authorityRevision = started, budget, revision
	return nil
}

// recheckLiveness 业务作用：在命令及终态日志真实返回后复验旧窗口，阻塞输出不能交付已经过期的本地成功。
// 参数说明: 无。
// 返回：发现过期时先撤权；调用方须在锁外记录，不取消命令、不丢弃已知回执或未知清理责任。
func (s *executorRegistryState) recheckLiveness() bool {
	s.mu.Lock()
	err := s.checkLivenessLocked(time.Now())
	s.mu.Unlock()
	return err == ErrExecutorAuthorityExpired
}

// observeAuthorityExpiry 业务作用：在本地保护已经生效后记录有界过期事件，输出阻塞不持有控制锁。
// 参数说明: 无。
// 返回：固定gate限频WARN，不输出身份、修订、时刻或原始材料，不恢复已过期入口。
func (s *executorRegistryState) observeAuthorityExpiry() {
	if decision := s.authorityExpiry.Failure(); decision.Emit {
		jobLogger.Warn(
			"RedisJob executor local authority expired",
			"source_id", s.profile.layout.source.id,
			"layout_id", s.profile.layout.id,
			"operation", "executor_liveness",
			"admission_withdrawn", true,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// String 业务作用：默认格式化不隐式输出本地存活预算与修订。
// 参数说明: 无。
// 返回：固定类别摘要。
func (v ExecutorLiveness) String() string {
	return "job.ExecutorLiveness"
}

// GoString 业务作用：详细格式化仍要求显式读取存活事实。
// 参数说明: 无。
// 返回：固定类别摘要。
func (v ExecutorLiveness) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构日志不自动展开保守预算或修订。
// 参数说明: 无。
// 返回：固定字符串属性。
func (v ExecutorLiveness) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
