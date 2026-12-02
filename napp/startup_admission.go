package napp

import (
	"context"
	"errors"
	"time"
)

var errDiscoveryStartupPending = errors.New("napp: current discovery startup evidence pending")

// stageStartupGuard 业务作用：在有效的 Hosted 阶段保留本代关键资源的最终接流保护。
// 参数说明：
// - scope：当前受管初始化的作用域。
// - guard：持有确切资源期间执行下一段保护，只允许内存裁决。
// 返回：登记成功或阶段已失去资格；不执行保护或开放门禁。
func stageStartupGuard(scope *Scope, guard func(func() error) error) error {
	access, err := acquireInitializerStage(scope)
	if err != nil {
		return err
	}
	defer access.releaseResourceAccess()
	if !access.hosted || access.supervisor == nil {
		return ErrInitializerMode
	}
	a := access.supervisor.application
	a.mu.Lock()
	defer a.mu.Unlock()
	a.gate.mu.RLock()
	defer a.gate.mu.RUnlock()
	access.mu.Lock()
	defer access.mu.Unlock()
	if a.gate.closed || access.closed {
		// 关停或阶段封口之后，不接受新的接流发布权。
		return ErrInitializerStage
	}
	if err := access.ctx.Err(); err != nil {
		return err
	}
	a.startupGuards = append(a.startupGuards, guard)
	return nil
}

// publishStartupAdmission 业务作用：在全部固定权威尚存时执行唯一的应用接流提交。
// 参数说明：
// - ctx：启动阶段的原取消和期限。
// - registry：同代必需注册的目录，未声明必需目标时为空。
// 返回：接流或原失败；全部保护释放后再输出开放日志。
func (a *Application) publishStartupAdmission(ctx context.Context, registry *ReadinessRegistry) error {
	a.mu.Lock()
	guards := a.startupGuards
	a.mu.Unlock()
	var revision uint64
	err := holdStartupGuards(guards, func() error {
		a.gate.mu.Lock()
		defer a.gate.mu.Unlock()
		if a.gate.closed {
			return ErrClosed
		}
		if registry != nil {
			registry.mu.RLock()
			defer registry.mu.RUnlock()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// 当前证据和业务开闸使用同一个临界区，期间的撤权不能从探测观察与开闸之间穿过。
		if registry != nil && !registry.discoveryStartupReadyLocked(a.discoveryStartup, time.Now()) {
			return errDiscoveryStartupPending
		}
		// 所有关键连接的权威保留到门禁内存提交完成，断连按同一个保护顺序裁决。
		var err error
		revision, err = a.gate.publishActivationLocked()
		return err
	})
	if err != nil {
		return err
	}
	a.gate.observeActivation(revision)
	return nil
}

// holdStartupGuards 业务作用：按冻结顺序嵌套资源保护，避免已复验的权威在最后一次开放前失效。
// 参数说明：
// - guards：当前应用登记的固定保护集合。
// - publish：全部保护有效后的唯一内存提交动作。
// 返回：首个保护或最终提交的失败；失权时不推进其后的发布。
func holdStartupGuards(guards []func(func() error) error, publish func() error) error {
	if len(guards) == 0 {
		return publish()
	}
	return guards[0](func() error {
		return holdStartupGuards(guards[1:], publish)
	})
}
