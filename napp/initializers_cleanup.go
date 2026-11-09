package napp

import (
	"context"
	"errors"
	"strings"

	"nasa/nalog"
)

const MaxInitializerCleanups = 256

var (
	ErrInitializerCleanupPlan        = errors.New("napp: invalid initializer cleanup declaration")
	ErrInitializerCleanupCapacity    = errors.New("napp: initializer cleanup capacity exceeded")
	ErrInitializerCleanupPanic       = errors.New("napp: initializer cleanup panicked")
	ErrInitializerCleanupExit        = errors.New("napp: initializer cleanup exited abnormally")
	ErrInitializerCleanupObservation = errors.New("napp: initializer cleanup observation failed")
)

type initializerCleanup struct {
	name          string
	initializerID int
	run           func(context.Context) error
	released      bool
	fault         nalog.EventGate
}

// RegisterInitializerCleanup 业务作用：初始化取得部分资源后立即接管独立清理责任，使后续阶段失败仍能逆序回收。
// 参数说明：
// - scope：当次Before、Initialize或After的作用域，OneShot和Hosted均允许，工厂及旧阶段无此权限。
// - name：本初始化器内唯一的1至128字节canonical名称，全计划最多256个动作。
// - action：非nil幂等清理，使用原停机context并等待自身派生工作，不得等待所属应用自身关闭。
// 返回：成功后责任归原计划且包含同步日志；拒绝不接管动作，已提交后日志异常不会撤回清理责任。
func RegisterInitializerCleanup(scope *Scope, name string, action func(context.Context) error) (err error) {
	var admitted *initializerStageAccess
	defer func() {
		if admitted != nil {
			defer func() {
				admitted.mu.Lock()
				admitted.active--
				admitted.mu.Unlock()
				admitted.users.Done()
			}()
		}
		observeInitializerCleanupRegistration(err)
	}()
	access, err := acquireInitializerStage(scope)
	if err != nil {
		return err
	}
	admitted = access
	if access.plan == nil || !validInitializerName(name) || action == nil {
		return ErrInitializerCleanupPlan
	}
	if err := access.ctx.Err(); err != nil {
		return err
	}
	id, err := access.registerCleanup(name, action)
	if err == nil {
		applicationLogger.Info("initializer cleanup registered", "operation", "initializer_cleanup_registered", "owner_id", access.plan.ownerID, "initializer_id", access.initializerID+1, "cleanup_id", id)
	}
	return err
}

// registerCleanup 业务作用：与阶段封口及应用停止共同裁决登记资格，原子保存名称、动作和逆序位置。
// 参数说明：
// - name：已经校验的稳定动作名称。
// - action：已校验非nil的幂等清理，不在锁内执行。
// 返回：全计划内的固定编号；失权、重复或容量不足时不改变任何既有责任，不输出日志。
func (access *initializerStageAccess) registerCleanup(name string, action func(context.Context) error) (int, error) {
	p := access.plan
	p.application.gate.mu.RLock()
	defer p.application.gate.mu.RUnlock()
	access.mu.Lock()
	defer access.mu.Unlock()
	p.cleanupMu.Lock()
	defer p.cleanupMu.Unlock()
	// 当前阶段和全局停止资格必须同时成立，不能借仍持有的Scope在失权后扩展副作用清单。
	if access.closed || p.application.gate.closed {
		return 0, ErrInitializerStage
	}
	if err := access.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p.cleanups) >= MaxInitializerCleanups {
		return 0, ErrInitializerCleanupCapacity
	}
	for _, existing := range p.cleanups {
		if existing.initializerID == access.initializerID && existing.name == name {
			return 0, ErrInitializerCleanupPlan
		}
	}
	p.cleanups = append(p.cleanups, &initializerCleanup{
		name:          strings.Clone(name),
		initializerID: access.initializerID,
		run:           action,
	})
	return len(p.cleanups), nil
}

// closeRegisteredInitializers 业务作用：在原初始化和受管任务全部退出后，按全局登记逆序清理部分初始化责任。
// 参数说明: 无。
// 返回：全部动作真实完成后nil；当前动作失败时保留它和更早责任，成功动作在日志异常后的重试中也不重复执行。
func (p *initializerPlan) closeRegisteredInitializers() error {
	p.cleanupMu.Lock()
	cleanups := append([]*initializerCleanup(nil), p.cleanups...)
	p.cleanupMu.Unlock()
	for index := len(cleanups) - 1; index >= 0; index-- {
		cleanup := cleanups[index]
		if cleanup.released {
			continue
		}
		err := executeInitializerCleanup(p.application.shutdownContext(), p.ownerID, index+1, cleanup)
		if err != nil {
			return err
		}
	}
	return nil
}

// executeInitializerCleanup 业务作用：隔离单项正文与观测异常，外层等真实defer及日志完成后才决定是否释放依赖。
// 参数说明：
// - ctx：首次停止固定的原context，重试不延长期限。
// - ownerID：原应用的进程内身份。
// - id：当前动作的固定登记位置。
// - cleanup：唯一正在执行的动作及其成功状态，错误后可在后续显式关闭中重试。
// 返回：原错误或固定异常分类；观察失败不抹去正文错误，每个计划同时最多有一个动作栈。
func executeInitializerCleanup(ctx context.Context, ownerID uint64, id int, cleanup *initializerCleanup) (err error) {
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				err = ErrInitializerCleanupPanic
			} else if !normal {
				err = ErrInitializerCleanupExit
			}
			if err == nil {
				// 成功的外部清理先保存事实，日志异常不能重新授予执行同一副作用的资格。
				cleanup.released = true
			}
			observed := false
			defer func() {
				_ = recover()
				if !observed {
					err = errors.Join(err, ErrInitializerCleanupObservation)
				}
			}()
			observeInitializerCleanup(ownerID, id, cleanup, err)
			observed = true
		}()
		err = cleanup.run(ctx)
		normal = true
	}()
	// 超时只影响宿主观察，当前动作及日志必须真实退出才允许清理更早登记或底层连接。
	<-done
	return err
}
