package napp

// registerComponentReadiness 业务作用：在原组件准备阶段为同代应用一次性登记固定就绪证据。
// 参数说明：
// - app：当前资源目录的原应用。
// - scope：已进入原所有者准备阶段的精确作用域。
// - definitions：当前组件独占的就绪名称和证据策略，按返回句柄顺序排列。
// 返回：按原顺序的全部贡献者。重名、超额、停止或阶段结束时不登记任何条目。
func registerComponentReadiness(app *Application, scope *Scope, definitions []ReadinessDependency) ([]ReadinessContributor, error) {
	app.mu.Lock()
	defer app.mu.Unlock()
	app.gate.mu.RLock()
	defer app.gate.mu.RUnlock()
	if app.stopping || app.gate.closed || scope.owner.prepareClosed.Load() {
		// 只允许仍在准备的组件登记权威，阻止停止后向原就绪目录插入新依赖。
		return nil, ErrClosed
	}
	external := app.readiness
	if external != nil {
		external.mu.RLock()
		defer external.mu.RUnlock()
	}
	registry := app.initializerReadiness
	if registry == nil {
		registry = newReadinessRegistry(0)
		registry.applicationID = app.id
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	count := len(registry.entries) + len(definitions)
	if external != nil {
		count += len(external.entries)
	}
	if count > MaxReadinessDependencies {
		return nil, ErrReadinessPlan
	}
	names := make(map[string]struct{}, len(definitions))
	for _, definition := range definitions {
		if _, exists := names[definition.Name]; exists {
			return nil, ErrReadinessPlan
		}
		if _, exists := registry.byName[definition.Name]; exists {
			return nil, ErrReadinessPlan
		}
		if external != nil {
			if _, exists := external.byName[definition.Name]; exists {
				return nil, ErrReadinessPlan
			}
		}
		names[definition.Name] = struct{}{}
	}
	// 整批身份通过后才登记 Unknown，任何调用方都不能观察到只完成一部分的就绪目录。
	contributors := make([]ReadinessContributor, len(definitions))
	for index, definition := range definitions {
		slot := len(registry.entries)
		definition.Component = scope.name
		registry.byName[definition.Name] = slot
		registry.entries = append(registry.entries, &readinessEntry{definition: definition})
		contributors[index] = ReadinessContributor{
			registry: registry,
			index:    slot,
		}
	}
	app.initializerReadiness = registry
	return contributors, nil
}
