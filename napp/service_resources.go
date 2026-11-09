package napp

import (
	"context"
	"errors"
	"strings"

	"nasa/nalog"
)

const MaxServiceResources = 256

var (
	ErrServiceResourcePanic       = errors.New("napp: service resource cleanup panicked")
	ErrServiceResourceExit        = errors.New("napp: service resource cleanup exited abnormally")
	ErrServiceResourceObservation = errors.New("napp: service resource observation failed")
	serviceResourceFault          nalog.EventGate
)

type serviceResourceCleanup struct {
	run      func(context.Context) error
	owner    *resourceOwner
	released bool
	id       uint64
	fault    nalog.EventGate
}

// RegisterServiceResource 业务作用：在Service业务登记窗口发布普通业务资源，使后续组件借用服从同一应用生命周期。
// 参数说明：
// - hook：当次UserHook，旧窗口及停止后不能发布。
// - name：业务资源内唯一的256字节UTF-8名称，与受管资源共用名称空间。
// - value：非nil精确业务类型，不能把关闭权交付消费者。
// 返回：成功接管目录借用退役责任，普通资源不隐式调用Close；拒绝时原值仍由调用方负责。
func RegisterServiceResource[T any](hook *ServiceHook, name string, value T) error {
	return registerServiceResource(hook, name, resourceValue[T]{value: value}, nilResourceValue(value), nil)
}

// RegisterManagedServiceResource 业务作用：原子发布UserHook业务资源及其唯一关闭责任，窗口后续失败也能回收已交付资源。
// 参数说明：
// - hook：当前有限业务登记窗口。
// - name：与普通资源共用的业务名称。
// - value：非nil业务接口或值，保留登记时的精确类型。
// - close：非nil幂等关闭，收到原停机context及原值，须等待自身派生操作，不依赖后来准备的组件。
// 返回：成功移交值及关闭责任，全部业务资源最多256项；拒绝不发布部分状态，也不调用本次close。
func RegisterManagedServiceResource[T any](hook *ServiceHook, name string, value T, close func(context.Context, T) error) error {
	if close == nil {
		return registerServiceResource(hook, name, resourceValue[T]{value: value}, true, nil)
	}
	return registerServiceResource(hook, name, resourceValue[T]{value: value}, nilResourceValue(value), func(ctx context.Context) error {
		return close(ctx, value)
	})
}

// LookupServiceResource 业务作用：让声明了业务登记窗口依赖的组件或初始化阶段取得同代业务资源句柄。
// 参数说明：
// - scope：原组件或初始化阶段作用域，沿直接依赖校验。
// - name：UserHook已经成功发布的业务资源名。
// 返回：精确T匹配的固定Handle，沿Lookup及Use的原借用合同，不能从同名新应用取得替代权威。
func LookupServiceResource[T any](scope *Scope, name string) (Handle[T], error) {
	return Lookup[T](scope, serviceHookComponent, name)
}

// registerServiceResource 业务作用：保持实际登记及同步观察责任，并在当前窗口内接管目录和逆序关闭动作。
// 参数说明：
// - hook：当前业务登记窗口。
// - name：待校验资源名。
// - value：保留精确类型的包装值。
// - invalid：原值为空或缺失必要关闭回调。
// - close：受管资源的关闭动作，普通资源为空。
// 返回：错误不接管资源；提交之后输出异常仍保留原关闭责任。
func registerServiceResource(hook *ServiceHook, name string, value any, invalid bool, close func(context.Context) error) (err error) {
	admitted := false
	defer func() {
		if admitted {
			defer hook.release()
		}
		observeServiceResource(err)
	}()
	if err := hook.acquire(); err != nil {
		return err
	}
	admitted = true
	if !validResourceName(name) || invalid {
		return ErrResourceInvalid
	}
	id, err := hook.registerResource(name, value, close)
	if err == nil {
		applicationLogger.Info("service business resource registered", "operation", "service_resource_registered", "owner_id", hook.application.id, "resource_id", id)
	}
	return err
}

// registerResource 业务作用：同一临界区内复验窗口与容量并提交业务值和关闭责任，防止失权后形成无人拥有的资源。
// 参数说明：
// - name：已经校验的资源名。
// - value：精确类型包装。
// - close：可选物理关闭，不在任何控制锁内执行。
// 返回：应用内资源编号；名称、阶段或容量拒绝均不改变既有资源与关闭链。
func (h *ServiceHook) registerResource(name string, value any, close func(context.Context) error) (uint64, error) {
	h.application.gate.mu.RLock()
	defer h.application.gate.mu.RUnlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	// 停止与窗口封口一起撤销新资源权威，已有登记对象不能在停止后扩展副作用清单。
	if !h.open || h.application.gate.closed {
		return 0, ErrServiceHookClosed
	}
	if err := h.ctx.Err(); err != nil {
		return 0, err
	}
	if len(h.resources) >= MaxServiceResources {
		return 0, ErrResourceCapacity
	}
	scope := h.resourceScope
	scope.mu.Lock()
	defer scope.mu.Unlock()
	if scope.frozen {
		return 0, ErrServiceHookClosed
	}
	d := scope.directory
	d.mu.Lock()
	defer d.mu.Unlock()
	key := resourceKey{
		owner: scope.name,
		name:  name,
	}
	if d.entries[key].owner != nil {
		return 0, ErrResourceExists
	}
	if len(d.entries)+len(d.initializers) >= MaxApplicationResources {
		return 0, ErrResourceCapacity
	}
	id := uint64(len(d.entries) + len(d.initializers) + 1)
	owner := &resourceOwner{
		resources:     1,
		logger:        scope.owner.logger.With("service_resource_id", id),
		applicationID: scope.owner.applicationID,
		componentID:   scope.owner.componentID,
	}
	d.entries[resourceKey{
		owner: scope.name,
		name:  strings.Clone(name),
	}] = resourceEntry{
		value: value,
		owner: owner,
		id:    id,
	}
	// 值和关闭动作必须一起生效；之后任何日志或后续UserHook错误都不能丢失该责任。
	h.resources = append(h.resources, &serviceResourceCleanup{
		run:   close,
		owner: owner,
		id:    id,
	})
	return id, nil
}

// closeResources 业务作用：组件图已排干后，逆登记顺序退役并关闭UserHook拥有的资源。
// 参数说明: 无。
// 返回：失败保留当前和更早业务资源供显式重试，已成功关闭项不因输出异常重复执行。
func (h *ServiceHook) closeResources() error {
	for index := len(h.resources) - 1; index >= 0; index-- {
		resource := h.resources[index]
		if resource.released {
			continue
		}
		if err := h.closeResource(resource); err != nil {
			return err
		}
	}
	return nil
}

// closeResource 业务作用：隔离单个业务资源关闭与终态观察异常，始终等待真实正文、defer及日志退出。
// 参数说明：
// - resource：本次唯一正在关闭的责任及其固定诊断身份。
// 返回：原错误或固定panic、Goexit、观察分类；不延长首次停机context，不在等待超时后遗弃实际执行。
func (h *ServiceHook) closeResource(resource *serviceResourceCleanup) (err error) {
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				err = ErrServiceResourcePanic
			} else if !normal {
				err = ErrServiceResourceExit
			}
			if err == nil {
				// 外部关闭成功先保留完成事实，终态观察异常不能重新授予重复关闭的资格。
				resource.released = true
			}
			observed := false
			defer func() {
				_ = recover()
				if !observed {
					err = errors.Join(err, ErrServiceResourceObservation)
				}
			}()
			observeServiceResourceCleanup(h.application.id, resource, err)
			observed = true
		}()
		// 先不可逆撤销本资源的新借用，再等真实正文、defer及日志退出，保护实际物理关闭。
		resource.owner.retire()
		if resource.run != nil {
			err = resource.run(h.application.shutdownContext())
		}
		normal = true
	}()
	// 观察者超时不能使仍执行的关闭或日志失去所有者；实际退出后才允许释放更早登记。
	<-done
	return err
}
