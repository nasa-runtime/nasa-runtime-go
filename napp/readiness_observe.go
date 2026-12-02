package napp

import (
	"time"

	"nasa/nalog"
)

// Observe 业务作用：以当前单调时刻登记本项探测结果，按冻结阈值推进状态并更新新鲜度。
// 参数说明：
// - state：Ready和NotReady分别累计连续次数，Unknown计失败，Degraded立即发布并清零连击。
// - reason：固定原因枚举，不接受动态错误文本。
// 返回：更新完成后nil；非法观测不改变原证据，普通有效观测清除先前租约期限，不取得外部控制权。
func (c ReadinessContributor) Observe(state DependencyState, reason ReadinessReason) error {
	return c.observeReadiness(state, reason, time.Time{})
}

// refreshReadinessEvidence 业务作用：在原资源权威仍被保护时同步刷新本地就绪证据，不延长外部租约。
// 参数说明：
// - state：当前保护范围内复验的依赖状态。
// - reason：对应的固定原因分类。
// 返回：无。只更新原登记内存，在权威保护范围内不执行 I/O 或同步日志。
func (c ReadinessContributor) refreshReadinessEvidence(state DependencyState, reason ReadinessReason) {
	registry := c.registry
	registry.mu.Lock()
	registry.entries[c.index].advanceReadiness(state, reason, time.Now())
	registry.mu.Unlock()
}

// ObserveReadyUntil 业务作用：发布附带绝对单调期限的就绪证据，读取端独立拒绝已经过期的权威。
// 参数说明：
// - deadline：携带Go单调部分的time.Now派生时刻，最远365天；应传入原权威的最早失效时刻。
// 返回：未来期限按恢复阈值推进Ready，过期证据计失败且立即受期限约束；纯墙钟时刻拒绝，不续租外部资源。
func (c ReadinessContributor) ObserveReadyUntil(deadline time.Time) error {
	if deadline == deadline.Round(0) || deadline.Sub(time.Now()) > 365*24*time.Hour {
		if c.registry != nil && c.registry.mu != nil {
			observeReadinessCall(c.registry, c.registry.observationFault, "readiness_observe", ErrReadinessObservation)
		} else {
			observeReadinessPlan(ErrReadinessObservation)
		}
		return ErrReadinessObservation
	}
	return c.observeReadiness(DependencyReady, ReadinessHealthy, deadline)
}

// observeReadiness 业务作用：在单个目录写锁内发布阈值、新鲜度和租约的一致证据，锁外承担同步日志责任。
// 参数说明：
// - state：已经由公开入口限定语义的原始依赖状态。
// - reason：固定原因枚举。
// - deadline：零值表示普通探测，非零表示必须保留的原租约期限。
// 返回：合法观测先发布状态后日志；日志异常不会撤销已生效的保护或伪造观察未发生。
func (c ReadinessContributor) observeReadiness(state DependencyState, reason ReadinessReason, deadline time.Time) error {
	r := c.registry
	if r == nil || r.mu == nil || c.index < 0 {
		observeReadinessPlan(ErrReadinessObservation)
		return ErrReadinessObservation
	}
	if state > DependencyNotReady || reason > ReadinessGRPCAcceptStalled {
		observeReadinessCall(r, r.observationFault, "readiness_observe", ErrReadinessObservation)
		return ErrReadinessObservation
	}
	r.mu.Lock()
	if c.index >= len(r.entries) {
		r.mu.Unlock()
		observeReadinessPlan(ErrReadinessObservation)
		return ErrReadinessObservation
	}
	entry := r.entries[c.index]
	now := time.Now()
	previousState, previousReason := entry.effectiveReadiness(now)
	if !deadline.IsZero() && !deadline.After(now) {
		// 已失效租约不能推进恢复；即使失败阈值尚未到达，期限也必须保留给读取端立即拒绝。
		state, reason = DependencyNotReady, ReadinessUnavailable
	}
	entry.advanceReadiness(state, reason, now)
	entry.validUntil = deadline
	currentState, currentReason := entry.effectiveReadiness(now)
	revision := entry.revision
	var decision nalog.EventDecision
	if currentState == DependencyReady {
		decision = entry.fault.Recovery()
		if currentState != previousState || currentReason != previousReason {
			decision.Emit = true
		}
	} else {
		decision = entry.fault.Failure()
	}
	if currentState == DependencyReady {
		// 在目录提交当前确认后唤醒等待者，避免诊断日志阻塞业务准入裁决。
		select {
		case entry.startupChanged <- struct{}{}:
		default:
		}
	}
	r.mu.Unlock()
	observeReadinessCall(r, r.observationFault, "readiness_observe", nil)
	observeDependencyState(r, c.index, revision, currentState, currentReason, decision)
	return nil
}

// advanceReadiness 业务作用：按连续结果推进发布状态，使用饱和计数避免长期运行后的整数回绕。
// 参数说明：
// - state：原始探测结果。
// - reason：达到发布条件时替换的固定原因。
// - now：持有目录写锁时取得的单调时刻。
// 返回：更新新鲜度、连击及诊断序号；未达到阈值时保留既有发布状态。
func (e *readinessEntry) advanceReadiness(state DependencyState, reason ReadinessReason, now time.Time) {
	e.observed = now
	e.validUntil = time.Time{}
	if e.revision != ^uint64(0) {
		e.revision++
	}
	switch state {
	case DependencyReady:
		e.failures = 0
		if e.successes != ^uint32(0) {
			e.successes++
		}
		if e.successes >= e.definition.Policy.RecoveryThreshold {
			e.published, e.reason = DependencyReady, reason
		}
	case DependencyDegraded:
		e.successes, e.failures = 0, 0
		e.published, e.reason = DependencyDegraded, reason
	default:
		e.successes = 0
		if e.failures != ^uint32(0) {
			e.failures++
		}
		if e.failures >= e.definition.Policy.FailureThreshold {
			e.published, e.reason = DependencyNotReady, reason
		}
	}
}

// effectiveReadiness 业务作用：在读取时复验证据截止点，避免发布者停顿或失败阈值延长已失效的租约。
// 参数说明：
// - now：持有目录读锁或写锁时取得的同一单调读取时刻。
// 返回：陈旧或租约到期时，关键项NotReady、非关键项Degraded及WatchStale；否则返回既有发布结论。
func (e *readinessEntry) effectiveReadiness(now time.Time) (DependencyState, ReadinessReason) {
	stale := e.definition.Policy.StaleAfter > 0 && !e.observed.IsZero() && now.Sub(e.observed) >= e.definition.Policy.StaleAfter
	if stale || !e.validUntil.IsZero() && !now.Before(e.validUntil) {
		if e.definition.Policy.AffectsReady {
			return DependencyNotReady, ReadinessWatchStale
		}
		return DependencyDegraded, ReadinessWatchStale
	}
	return e.published, e.reason
}
