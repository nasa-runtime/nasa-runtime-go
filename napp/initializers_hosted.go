package napp

import (
	"context"
	"errors"
	"strings"
	"sync"
)

// InitializerKind固定初始化项可拥有的运行能力，零值只允许有限初始化。
type InitializerKind uint8

const (
	OneShotInitializer InitializerKind = iota
	HostedInitializer
)

var (
	ErrInitializerMode  = errors.New("napp: initializer capability not allowed")
	ErrInitializerStage = errors.New("napp: initializer stage registration closed")
)

// InitializerTask只暂存任务工厂，所有初始化与组件Start成功后才构造正文，Ready后才运行。
// Factory必须等待自身派生操作，不能提前运行常驻工作；取得的资源继续由原initializer的Close拥有。
type InitializerTask struct {
	Name    string
	Role    TaskRole
	Factory func(context.Context) (func(context.Context) error, error)
}

type initializerStageAccess struct {
	mu            sync.Mutex
	closed        bool
	active        int
	users         sync.WaitGroup
	ctx           context.Context
	supervisor    *TaskSupervisor
	hosted        bool
	initializerID int
}

// StageInitializerTask 业务作用：在当前Hosted阶段的有限权限内暂存任务，登记并不授予执行正文的资格。
// 参数说明：
// - scope：本次Before、Initialize或After收到的作用域，保留旧阶段引用不能继续登记。
// - task：明确角色和非nil工厂；名称在全部显式及Hosted任务中唯一，总数最多256。
// 返回：成功接管工厂并输出INFO；模式、阶段、停止、容量或声明非法时拒绝，不执行工厂。
func StageInitializerTask(scope *Scope, task InitializerTask) (err error) {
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
		observeInitializerTaskRegistration(err)
	}()
	if scope == nil || scope.initializer == nil {
		return ErrInitializerStage
	}
	access := scope.initializer
	access.mu.Lock()
	if access.closed || access.active >= MaxManagedTasks {
		access.mu.Unlock()
		return ErrInitializerStage
	}
	// 已受理的登记连同其日志计入阶段责任，回调返回不能提前释放仍在输出中的资源依赖。
	access.active++
	access.users.Add(1)
	access.mu.Unlock()
	admitted = access
	if !access.hosted || access.supervisor == nil {
		return ErrInitializerMode
	}
	if !validResourceName(task.Name) || (task.Role != CriticalTask && task.Role != BackgroundTask) || task.Factory == nil {
		return ErrTaskPlan
	}
	if err := access.ctx.Err(); err != nil {
		return err
	}
	s := access.supervisor
	s.application.gate.mu.RLock()
	access.mu.Lock()
	s.mu.Lock()
	var id int
	switch {
	case access.closed || s.application.gate.closed || s.started || s.stopped:
		err = ErrInitializerStage
	case len(s.tasks) >= MaxManagedTasks:
		err = ErrTaskPlan
	default:
		for _, existing := range s.tasks {
			if existing.Name == task.Name {
				err = ErrTaskPlan
				break
			}
		}
	}
	if err == nil {
		// 名额、唯一名称和工厂在同一锁内发布；停止保护与受理共用Gate，不能形成半份登记。
		name := strings.Clone(task.Name)
		id = len(s.tasks) + 1
		s.tasks = append(s.tasks, ManagedTask{
			Name: name,
			Role: task.Role,
		})
		s.factories = append(s.factories, task.Factory)
		s.results = append(s.results, ManagedTaskResult{
			ID:      uint64(id),
			Name:    name,
			Role:    task.Role,
			Outcome: TaskPending,
		})
	}
	s.mu.Unlock()
	access.mu.Unlock()
	s.application.gate.mu.RUnlock()
	if err == nil {
		applicationLogger.Info("initializer task staged", "operation", "initializer_task_staged", "owner_id", s.application.id, "initializer_id", access.initializerID+1, "task_owner_id", s.id, "task_id", id)
	}
	return err
}

// runInitializerCallback 业务作用：为每个阶段创建独立暂存权限，并在业务返回与阶段观测之间永久收回权限。
// 参数说明：
// - ctx：原启动期限。
// - scope：已冻结的原资源目录，只复制不可变访问引用，不复制锁。
// - entry：当前初始化项及固定模式。
// - stage：三轮屏障中的阶段编号。
// 返回：阶段结果；实际登记及日志尚未结束时仍保留原调用栈，旧阶段不能借后续阶段继续登记。
func (p *initializerPlan) runInitializerCallback(ctx context.Context, scope *Scope, entry *initializerEntry, stage int) error {
	access := &initializerStageAccess{
		ctx:           ctx,
		supervisor:    p.supervisor,
		hosted:        entry.spec.Kind == HostedInitializer,
		initializerID: entry.id,
	}
	current := &Scope{
		frozen:       true,
		name:         scope.name,
		dependencies: scope.dependencies,
		directory:    scope.directory,
		gate:         scope.gate,
		owner:        scope.owner,
		initializer:  access,
	}
	defer func() {
		// 先撤销登记再等已受理调用，禁止阶段日志延长权限，也禁止已受理日志被误当作已经完成。
		access.mu.Lock()
		access.closed = true
		access.mu.Unlock()
		access.users.Wait()
	}()
	return entry.runInitializerStage(ctx, current, stage)
}

// stopInitializerTasks 业务作用：初始化失败时也收回已经暂存但尚未进入任务组件的责任。
// 参数说明: 无。
// 返回：无I/O地停止原任务组，已启动组继续按原真实任务排干，不另建执行域。
func (p *initializerPlan) stopInitializerTasks() {
	if p.supervisor != nil {
		p.supervisor.stopServiceTasks()
	}
}

// drainInitializerTasks 业务作用：任务组件尚未Prepare的启动失败路径也等待其真实终态日志，再允许关闭初始化资源。
// 参数说明：
// - ctx：应用原共享停机期限，不能延长。
// 返回：任务组真实完成后nil；期限耗尽保留初始化及其依赖资源。
func (p *initializerPlan) drainInitializerTasks(ctx context.Context) error {
	if p.supervisor == nil {
		return nil
	}
	return p.supervisor.drainServiceTasks(ctx)
}
