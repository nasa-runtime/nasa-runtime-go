package napp

import "context"

// prepareInitializers 业务作用：在资源屏障后串行执行全部Before、全部Initialize及全部After，任一失败阻止后续阶段和业务准入。
// 参数说明：
// - ctx：所属应用的同一个启动预算，阶段切换不会延长期限。
// - scope：直接依赖全部组件资源的目录，阶段内另授予有限初始化资源登记权限。
// 返回：三轮全部成功时nil；失败保留已交付工厂实例及已进入直接项的Close责任，不尝试跳过失败继续启动。
func (p *initializerPlan) prepareInitializers(ctx context.Context, scope *Scope) error {
	p.ownerID = scope.directory.applicationID
	// 先封住组件Provide，初始化资源经独立阶段权限登记，不能冒充已冻结的组件资源。
	scope.freeze()
	if err := p.selectInitializers(ctx, scope); err != nil {
		return err
	}
	for stage := 0; stage < 3; stage++ {
		for index := range p.entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry := p.entries[index]
			// 直接声明在首个回调之前取得回收责任，工厂实例在交付时已取得责任，错误或panic不能跳过该项的补偿。
			entry.touched = true
			if err := p.runInitializerCallback(ctx, scope, entry, stage); err != nil {
				observeInitializerStage(p.ownerID, entry, entry.id, stage, err)
				return err
			}
			observeInitializerStage(p.ownerID, entry, entry.id, stage, nil)
		}
	}
	return ctx.Err()
}

// runInitializerStage 业务作用：执行一个有限初始化阶段，并隔离panic正文，保持原应用可回收的失败形状。
// 参数说明：
// - ctx：共同启动预算，回调必须协作取消并等待自身派生工作。
// - scope：冻结的资源读取作用域。
// - stage：固定Before、Initialize、After序号。
// 返回：原始业务错误或固定ErrInitializerPanic；nil阶段作为无动作成功，不隐式启动任务。
func (e *initializerEntry) runInitializerStage(ctx context.Context, scope *Scope, stage int) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrInitializerPanic
		}
	}()
	action := e.spec.Before
	if stage == 1 {
		action = e.spec.Initialize
	} else if stage == 2 {
		action = e.spec.After
	}
	if action == nil {
		return nil
	}
	return action(ctx, scope)
}

// closeInitializers 业务作用：真实业务和启动责任退出后先逆登记顺序清理，再逆初始化顺序关闭实例，失败保留当前项及更早依赖。
// 参数说明: 无。
// 返回：全部已取得责任的实例真实关闭后nil；未交付的工厂和未进入的直接项不调用Close，失败可沿原Application再次关闭，不重做已成功关闭项。
func (p *initializerPlan) closeInitializers() error {
	if err := p.closeRegisteredInitializers(); err != nil {
		return err
	}
	for index := len(p.entries) - 1; index >= 0; index-- {
		entry := p.entries[index]
		if !entry.touched || entry.released {
			continue
		}
		err := entry.closeInitializer()
		if err == nil {
			// 成功关闭事实先于日志发布，观测异常后的再次收尾不能重复执行已完成的外部清理。
			entry.released = true
		}
		observeInitializerStage(p.ownerID, entry, entry.id, 3, err)
		if err != nil {
			return err
		}
	}
	return nil
}

// closeInitializer 业务作用：执行当前初始化项的唯一关闭尝试，隔离panic但不伪造副作用已清除。
// 参数说明: 无。
// 返回：成功nil，原始关闭错误或ErrInitializerPanic均保留原项供后续观察和重试。
func (e *initializerEntry) closeInitializer() (err error) {
	defer func() {
		if recover() != nil {
			err = ErrInitializerPanic
		}
	}()
	if e.spec.Close != nil {
		return e.spec.Close()
	}
	return nil
}
