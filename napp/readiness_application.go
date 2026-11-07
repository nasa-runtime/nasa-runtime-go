package napp

import "time"

// AttachReadiness 业务作用：在Start之前把动态依赖聚合固定到本代应用，防止旧贡献者授权另一个应用实例。
// 参数说明：
// - registry：完整冻结且未绑定其它应用的注册表，同一应用重复绑定同一实例幂等。
// 返回：成功后IsReady、Snapshot.Ready及Admit合并依赖证据；启动后、替换现有目录或跨应用复用均拒绝。
func (a *Application) AttachReadiness(registry *ReadinessRegistry) (err error) {
	changed := false
	defer func() {
		observeReadinessPlan(err)
		if changed {
			a.logger.Info("application readiness attached", "operation", "readiness_attached", "registry_id", registry.id)
		}
	}()
	if a == nil || a.gate == nil || registry == nil || registry.mu == nil {
		return ErrReadinessPlan
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.started || a.stopping {
		return ErrStarted
	}
	if a.readiness != nil && a.readiness != registry {
		return ErrReadinessBound
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.applicationID != 0 && registry.applicationID != a.id {
		return ErrReadinessBound
	}
	// 目录归属与应用引用在同一受保护步骤固定，停止后也不复用旧贡献者的证据。
	registry.applicationID = a.id
	changed = a.readiness == nil
	a.readiness = registry
	return nil
}

// IsReady 业务作用：把生命周期开放状态与当前依赖证据合并为即时就绪观察。
// 参数说明: 无。
// 返回：应用已开放且全部关键依赖满足阈值和期限时true；不是后续操作的永久准入凭据。
func (a *Application) IsReady() bool {
	if a == nil || a.gate == nil {
		return false
	}
	a.mu.Lock()
	registry := a.readiness
	a.mu.Unlock()
	return a.gate.Ready() && (registry == nil || registry.readinessReady())
}

// Admit 业务作用：在生命周期门禁及动态依赖读锁内复验资格并登记短本地业务，避免仅查询就绪后继续使用过期证据。
// 参数说明：
// - accept：非阻塞受理动作，不得执行业务正文、I/O或重入所属Gate、Application和ReadinessRegistry。
// 返回：关闭、未启动或依赖不就绪时拒绝；受理后返回动作原错误，实际外部副作用仍须复验自己的权威。
func (a *Application) Admit(accept func() error) (err error) {
	if a == nil || a.gate == nil || accept == nil {
		observeReadinessPlan(ErrReadinessObservation)
		return ErrReadinessObservation
	}
	accepted := false
	defer func() {
		observeReadinessAdmission(a, accepted, err)
	}()
	a.mu.Lock()
	registry := a.readiness
	a.mu.Unlock()
	return a.gate.Admit(func() error {
		if registry != nil {
			registry.mu.RLock()
			defer registry.mu.RUnlock()
			// 复验与受理共用读锁，观测写入不能穿过该本地受理边界；期限仍以此刻证据为准。
			if !registry.readinessReadyLocked(time.Now()) {
				return ErrDependenciesNotReady
			}
		}
		accepted = true
		return accept()
	})
}

// readinessReady 业务作用：无分配地读取全部关键依赖当前是否允许新业务。
// 参数说明: 无。
// 返回：在目录读锁下按单调时刻复验的布尔值，不执行日志或网络I/O。
func (r *ReadinessRegistry) readinessReady() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.readinessReadyLocked(time.Now())
}

// readinessReadyLocked 业务作用：让就绪观察与业务受理共享同一证据计算，不用发布者最后一次布尔值替代期限复验。
// 参数说明：
// - now：持有目录锁时取得的单调时刻。
// 返回：不存在关键Unknown或NotReady时true；调用者负责持有目录读锁或写锁。
func (r *ReadinessRegistry) readinessReadyLocked(now time.Time) bool {
	for index := range r.entries {
		entry := &r.entries[index]
		state, _ := entry.effectiveReadiness(now)
		if entry.definition.Policy.AffectsReady && (state == DependencyUnknown || state == DependencyNotReady) {
			return false
		}
	}
	return true
}
