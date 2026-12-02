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
	if hosted := a.initializerReadiness; hosted != nil {
		hosted.mu.RLock()
		defer hosted.mu.RUnlock()
		// 固定监听器和显式依赖共享目录上限及名称，不能让两个贡献者为同一身份发布证据。
		if len(registry.entries)+len(hosted.entries) > MaxReadinessDependencies {
			return ErrReadinessPlan
		}
		for name := range hosted.byName {
			if _, exists := registry.byName[name]; exists {
				return ErrReadinessPlan
			}
		}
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
	defer a.mu.Unlock()
	return a.gate.Ready() && (a.readiness == nil || a.readiness.readinessReady()) && (a.initializerReadiness == nil || a.initializerReadiness.readinessReady())
}

// Admit 业务作用：在固定应用绑定、生命周期门禁及两份动态依赖读锁内复验资格并登记短本地业务，避免仅查询就绪后继续使用过期证据。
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
	return a.admitReady(func() error {
		accepted = true
		return accept()
	})
}

// admitReady 业务作用：为本地业务与传输预约共用一次生命周期和依赖证据复验，供持有传输责任的调用者无日志受理。
// 参数说明：
// - accept：已校验的短本地受理动作，不得执行 I/O 或重入应用及关联目录。
// 返回：门禁拒绝或动作的原结果；锁内不执行日志。
func (a *Application) admitReady(accept func() error) error {
	return a.admitWithReadiness(false, ReadinessContributor{}, "", accept)
}

// admitWithReadiness 业务作用：根据原调用权威复验本应用的准入及依赖，支持由框架产生外部注册证据。
// 参数说明：
// - transport：仅原框架注册探针可以使用尚未开放业务时的传输资格。
// - excluded：本代应用内建的唯一证据贡献者，空值表示复验全部依赖。
// - component：允许排除其外部确认的原组件名；空值不排除组件。
// - accept：短本地受理动作，不执行 I/O 或重入应用及目录。
// 返回：应用开放且其它全部关键证据成立时执行动作，否则拒绝。
func (a *Application) admitWithReadiness(transport bool, excluded ReadinessContributor, component string, accept func() error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	// 目录绑定与受理共用应用锁，不能在等待Gate期间继续使用绑定前取得的空目录快照。
	registry, hosted := a.readiness, a.initializerReadiness
	return a.gate.admit(transport, func() error {
		if registry != nil {
			registry.mu.RLock()
			defer registry.mu.RUnlock()
		}
		if hosted != nil {
			hosted.mu.RLock()
			defer hosted.mu.RUnlock()
		}
		// 两份目录同时持读锁后再复验，任何一份观测都不能穿过本次受理；期限使用同一单调时刻。
		now := time.Now()
		skip := -1
		if hosted != nil && excluded.registry == hosted {
			skip = excluded.index
		}
		bootstrapping := transport && !a.gate.open
		if registry != nil && !registry.readinessReadyLocked(now, -1, component, transport, bootstrapping) ||
			hosted != nil && !hosted.readinessReadyLocked(now, skip, component, transport, bootstrapping) {
			return ErrDependenciesNotReady
		}
		return accept()
	})
}

// readinessReady 业务作用：无分配地读取全部关键依赖当前是否允许新业务。
// 参数说明: 无。
// 返回：在目录读锁下按单调时刻复验的布尔值，不执行日志或网络I/O。
func (r *ReadinessRegistry) readinessReady() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.readinessReadyLocked(time.Now(), -1, "", false, false)
}

// readinessReadyLocked 业务作用：让就绪观察与业务受理共享同一证据计算，不用发布者最后一次布尔值替代期限复验。
// 参数说明：
// - now：持有目录锁时取得的单调时刻。
// - skip：唯一允许为自身生成证据的内建项，负数表示不跳过。
// - component：仅在本地资格观察时排除自身外部确认用的组件名。
// - registration：仅实际发布者的本地资格检查跳过远端注册证据。
// - bootstrapping：仅框架启动探针可以跳过需要本次发布或业务开闸才能产生的证据。
// 返回：不存在关键Unknown或NotReady时true；调用者负责持有目录读锁或写锁。
func (r *ReadinessRegistry) readinessReadyLocked(now time.Time, skip int, component string, registration, bootstrapping bool) bool {
	for index := range r.entries {
		if index == skip {
			continue
		}
		entry := r.entries[index]
		if registration && entry.registrationOutput {
			// 远端确认由各发布者并行产生；本地资格不能依赖其它发布者已有确认，否则启动及恢复可互相阻塞。
			continue
		}
		if bootstrapping && entry.startupOutput {
			// 启动探针不等待尚未开放的业务循环产生的证据，否则首代无法进入运行。
			continue
		}
		if component != "" && entry.definition.Component == component {
			// 注册中心的确认依赖同一资格探针，读取本地资格时先跳过该确认以解除反馈循环。
			continue
		}
		state, _ := entry.effectiveReadiness(now)
		if entry.definition.Policy.AffectsReady && (state == DependencyUnknown || state == DependencyNotReady) {
			return false
		}
	}
	return true
}

// markStartupOutput 业务作用：标记框架启动探针需要产生或必须等业务开闸才能产生的原证据。
// 参数说明: 无。
// 返回：登记完成。公开就绪和业务准入仍按原策略使用该证据。
func (c ReadinessContributor) markStartupOutput() {
	c.registry.mu.Lock()
	defer c.registry.mu.Unlock()
	c.registry.entries[c.index].startupOutput = true
}

// markRegistrationOutput 业务作用：让发现发布者按本地资格独立推进，应用仍统一消费远端证据。
// 参数说明：
// - changed：当前应用启动等待的通知队列，目标无需启动确认时为空。
// 返回：登记完成。公开就绪和业务准入仍复验原证据。
func (c ReadinessContributor) markRegistrationOutput(changed chan<- struct{}) {
	c.registry.mu.Lock()
	defer c.registry.mu.Unlock()
	entry := c.registry.entries[c.index]
	entry.registrationOutput = true
	entry.startupChanged = changed
}
