package napp

import "context"

// InitializerInstance是条件工厂移交的一次性实例；即使同时返回error，非nil实例仍交由应用Close。
// 返回后不得修改这些回调。Close须容忍尚未进入Before的实例，不得关闭借入的组件资源。
type InitializerInstance struct {
	Before     func(context.Context, *Scope) error
	Initialize func(context.Context, *Scope) error
	After      func(context.Context, *Scope) error
	Close      func() error
}

// selectInitializers 业务作用：在任何三轮回调前构造实际启用集合，并复验禁用项不会留下悬空依赖。
// 参数说明：
// - ctx：原启动预算，工厂和屏障共用该context，不取得新的期限。
// - scope：已冻结的资源读取作用域，工厂不能登记额外组件资源。
// 返回：全部工厂及启用图合法时nil；失败保留已交付实例，真实启动栈退出后才能逆序清理。
func (p *initializerPlan) selectInitializers(ctx context.Context, scope *Scope) error {
	conditional := false
	for _, entry := range p.entries {
		conditional = conditional || entry.spec.Factory != nil
	}
	if !conditional {
		return nil
	}
	enabled := make([]*initializerEntry, 0, len(p.entries))
	for _, entry := range p.entries {
		// 启动资格失效后不再进入新工厂，已移交实例仍保留在原计划中供回收。
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.spec.Factory == nil {
			enabled = append(enabled, entry)
			continue
		}
		instance, err := entry.constructInitializer(ctx, scope)
		if instance != nil {
			// 在检查错误和输出日志之前接管回收责任，返回实例伴随失败也不能遗失其Close。
			entry.spec.Before = instance.Before
			entry.spec.Initialize = instance.Initialize
			entry.spec.After = instance.After
			entry.spec.Close = instance.Close
			entry.touched = true
			enabled = append(enabled, entry)
		}
		if err != nil {
			observeInitializerStage(p.ownerID, entry, entry.id, 4, err)
			return err
		}
		applicationLogger.Info("initializer factory completed", "operation", "initializer_factory_complete", "owner_id", p.ownerID, "initializer_id", entry.id+1, "enabled", instance != nil)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ordered, err := orderInitializers(enabled)
	if err != nil {
		// 缺失启用证据或形成环时拒绝整个屏障，不能删除依赖边后继续开放业务。
		observeInitializerPlan(err)
		return err
	}
	// 排序只移动指针，固定日志门禁和已取得的实例责任不因拓扑调整而复制。
	p.entries = ordered
	applicationLogger.Info("initializer selection completed", "operation", "initializer_selection_complete", "owner_id", p.ownerID, "enabled", len(ordered))
	return nil
}

// constructInitializer 业务作用：在真实调用栈内执行一次条件工厂，隔离panic正文而不伪造未交付实例的所有权。
// 参数说明：
// - ctx：共享启动取消与期限，工厂必须等待自身派生操作。
// - scope：只读资源作用域，不转移底层组件的关闭权。
// 返回：nil实例表示未启用；非nil实例包括伴随error的实例均移交应用，panic转ErrInitializerPanic。
// 工厂必须自行清理尚未移交的部分资源，不得使用Goexit或留下未受管常驻工作。
func (e *initializerEntry) constructInitializer(ctx context.Context, scope *Scope) (instance *InitializerInstance, err error) {
	defer func() {
		if recover() != nil {
			err = ErrInitializerPanic
		}
	}()
	return e.spec.Factory(ctx, scope)
}

// orderInitializers 业务作用：只依据实际启用项生成三轮共用的稳定拓扑序，保持实例与日志门禁的唯一归属。
// 参数说明：
// - entries：已经冻结身份且互不重名的启用项，不在排序过程中执行或复制业务实例。
// 返回：依赖优先、Order及Name裁决的指针列表；缺失启用依赖或环返回ErrInitializerPlan，原集合保持完整。
func orderInitializers(entries []*initializerEntry) ([]*initializerEntry, error) {
	byName := make(map[string]bool, len(entries))
	for _, entry := range entries {
		byName[entry.spec.Name] = true
	}
	for _, entry := range entries {
		for _, required := range entry.spec.Requires {
			if !byName[required] {
				return nil, ErrInitializerPlan
			}
		}
	}
	ordered := make([]*initializerEntry, 0, len(entries))
	completed := make(map[string]bool, len(entries))
	for len(ordered) != len(entries) {
		var chosen *initializerEntry
		for _, entry := range entries {
			spec := entry.spec
			if completed[spec.Name] {
				continue
			}
			ready := true
			for _, required := range spec.Requires {
				if !completed[required] {
					ready = false
					break
				}
			}
			if ready && (chosen == nil || spec.Order < chosen.spec.Order || spec.Order == chosen.spec.Order && spec.Name < chosen.spec.Name) {
				chosen = entry
			}
		}
		if chosen == nil {
			return nil, ErrInitializerPlan
		}
		completed[chosen.spec.Name] = true
		ordered = append(ordered, chosen)
	}
	return ordered, nil
}
