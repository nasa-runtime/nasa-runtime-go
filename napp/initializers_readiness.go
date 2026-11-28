package napp

import (
	"strings"
	"time"
)

// RegisterInitializerReadiness 业务作用：在当前Hosted阶段声明同代就绪贡献项，使其初始Unknown在业务放行前进入共享门禁。
// 参数说明：
// - scope：当次Hosted回调作用域，旧阶段、条件工厂及OneShot不能扩展目录。
// - name：全应用唯一的128字节canonical名称，与宿主AttachReadiness目录共用名称和256项容量。
// - policy：固定阈值、关键性及新鲜度，规则沿NewReadinessRegistry。
// 返回：同代贡献者；登记事实先于日志，非法或晚到请求不发布部分项，日志仍属于当前阶段责任。
func RegisterInitializerReadiness(scope *Scope, name string, policy ReadinessPolicy) (ReadinessContributor, error) {
	return registerInitializerReadiness(scope, name, validInitializerName(name), policy)
}

// registerInitializerReadiness 业务作用：让公开 Hosted 接口与内建资源共享当前阶段的就绪登记权限。
// 参数说明：
// - scope：当前 Hosted 阶段的实际作用域。
// - name：业务或内建组件使用的确切证据名称。
// - nameValid：相应来源的有界身份语法是否已验证。
// - policy：阈值、关键性和新鲜度。
// 返回：本代贡献者或阶段、身份、策略错误；实际登记与同步日志均计入阶段责任。
func registerInitializerReadiness(scope *Scope, name string, nameValid bool, policy ReadinessPolicy) (contributor ReadinessContributor, err error) {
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
		observeInitializerReadinessRegistration(err)
	}()
	access, err := acquireInitializerStage(scope)
	if err != nil {
		return ReadinessContributor{}, err
	}
	admitted = access
	if !access.hosted || access.supervisor == nil {
		return ReadinessContributor{}, ErrInitializerMode
	}
	if !nameValid || !validReadinessPolicy(policy) {
		return ReadinessContributor{}, ErrReadinessPlan
	}
	if err := access.ctx.Err(); err != nil {
		return ReadinessContributor{}, err
	}
	contributor, err = access.registerReadiness(name, policy)
	if err == nil {
		applicationLogger.Info("initializer readiness registered", "operation", "initializer_readiness_registered", "owner_id", access.supervisor.application.id, "initializer_id", access.initializerID+1, "registry_id", contributor.registry.id, "dependency_id", contributor.index+1)
	}
	return contributor, err
}

// acquireInitializerStage 业务作用：在阶段封口之前登记一个有界调用责任，使并发回调返回不能跳过已受理日志。
// 参数说明：
// - scope：当前阶段提供的作用域，不授予业务执行或资源所有权。
// 返回：已计入责任的访问对象，调用者必须在全部日志结束后归还；阶段关闭、缺失或同时受理256项时拒绝。
func acquireInitializerStage(scope *Scope) (*initializerStageAccess, error) {
	if scope == nil || scope.initializer == nil {
		return nil, ErrInitializerStage
	}
	access := scope.initializer
	access.mu.Lock()
	defer access.mu.Unlock()
	if access.closed || access.active >= MaxManagedTasks {
		return nil, ErrInitializerStage
	}
	// 先计入真实责任再交付权限；封口与Add共享锁，后续Wait不会遗漏已受理调用。
	access.active++
	access.users.Add(1)
	return access, nil
}

// registerReadiness 业务作用：按应用、Gate、阶段及目录的固定锁顺序提交就绪声明，使停止和共享容量约束原子成立。
// 参数说明：
// - name：已校验的稳定依赖名称。
// - policy：已校验且之后不可变更的策略。
// 返回：已提交贡献者；任何资格、重名或容量拒绝都不改变两份目录，不执行日志I/O。
func (access *initializerStageAccess) registerReadiness(name string, policy ReadinessPolicy) (ReadinessContributor, error) {
	a := access.supervisor.application
	a.mu.Lock()
	defer a.mu.Unlock()
	a.gate.mu.RLock()
	defer a.gate.mu.RUnlock()
	access.mu.Lock()
	defer access.mu.Unlock()
	// 模式有效仍不代表当前阶段有权扩展目录；失去阶段或应用资格后不能发布新健康来源。
	if access.closed || a.gate.closed || a.initializerReadiness == nil {
		return ReadinessContributor{}, ErrInitializerStage
	}
	count := 0
	if a.readiness != nil {
		a.readiness.mu.RLock()
		defer a.readiness.mu.RUnlock()
		count = len(a.readiness.entries)
		if _, exists := a.readiness.byName[name]; exists {
			return ReadinessContributor{}, ErrReadinessPlan
		}
	}
	r := a.initializerReadiness
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.byName[name]; exists || count+len(r.entries) >= MaxReadinessDependencies {
		return ReadinessContributor{}, ErrReadinessPlan
	}
	index := len(r.entries)
	name = strings.Clone(name)
	// 新项从Unknown开始，先保存稳定实体再交付句柄；已有贡献者不会因追加或排序而指向其它项。
	r.entries = append(r.entries, &readinessEntry{
		definition: ReadinessDependency{
			Component: "initializer." + access.initializerName,
			Name:      name,
			Policy:    policy,
		},
	})
	r.byName[name] = index
	return ReadinessContributor{
		registry: r,
		index:    index,
	}, nil
}

// validReadinessPolicy 业务作用：限制就绪阈值与陈旧时间的合法表示，避免空阈值和溢出期限进入业务准入。
// 参数说明：
// - policy：待冻结的策略。
// 返回：阈值均非零且陈旧时间在零至365天之间时true，不创建计时器。
func validReadinessPolicy(policy ReadinessPolicy) bool {
	return policy.FailureThreshold > 0 && policy.RecoveryThreshold > 0 && policy.StaleAfter >= 0 && policy.StaleAfter <= 365*24*time.Hour
}

// InitializerReadiness 业务作用：观察本应用声明的固定依赖和 Hosted 阶段登记的同代就绪目录，不交付变更权限。
// 参数说明: 无。
// 返回：按名称排列的独立快照；无私有目录的有效应用返回空且 Ready 的集合，业务资格仍由 IsReady 或 Admit 判断。
func (a *Application) InitializerReadiness() ReadinessSnapshot {
	if a == nil || a.gate == nil {
		return ReadinessSnapshot{}
	}
	a.mu.Lock()
	r := a.initializerReadiness
	a.mu.Unlock()
	if r == nil {
		return ReadinessSnapshot{
			ApplicationID: a.id,
			Ready:         true,
		}
	}
	return r.Snapshot()
}

// InitializerReadiness 业务作用：让 Service 宿主观察初始化器与固定受管监听器的就绪证据。
// 参数说明: 无。
// 返回：原应用私有目录的独立快照，零值运行器返回空报告，不执行探测或日志。
func (r *ServiceRunner) InitializerReadiness() ReadinessSnapshot {
	if r == nil || r.application == nil {
		return ReadinessSnapshot{}
	}
	return r.application.InitializerReadiness()
}
