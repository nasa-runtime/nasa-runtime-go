package napp

import (
	"context"
	"strings"

	"nasa/nalog"
)

var initializerResourceFault nalog.EventGate

// RegisterInitializerResource 业务作用：在当前初始化阶段发布精确业务类型的资源，并接管其借用退役责任。
// 参数说明：
// - scope：当次OneShot或Hosted阶段作用域，工厂与旧阶段无权登记。
// - name：本初始化器内唯一的资源名，沿256字节UTF-8规则。
// - value：非nil业务接口或值；关闭权不得随接口交付消费者。
// 返回：成功同时发布资源及逆序退役动作；普通资源不自动调用Close，拒绝时仍归调用方拥有。
func RegisterInitializerResource[T any](scope *Scope, name string, value T) error {
	return registerInitializerResource(scope, name, resourceValue[T]{value: value}, nilResourceValue(value), nil)
}

// RegisterManagedInitializerResource 业务作用：原子移交初始化资源及显式关闭责任，避免值已发布但未进入清理链。
// 参数说明：
// - scope：当次阶段作用域，资源与独立清理共用全计划256项额度。
// - name：本初始化器内唯一的资源名，与普通资源共用名称空间。
// - value：只交付必要业务类型的非nil资源。
// - close：非nil幂等关闭，收到首次停止context与原值，必须等待自身派生操作。
// 返回：登记成功后由原计划独占清理；错误不发布资源，关闭失败保留当前及更早依赖供显式重试。
func RegisterManagedInitializerResource[T any](scope *Scope, name string, value T, close func(context.Context, T) error) error {
	if close == nil {
		return registerInitializerResource(scope, name, resourceValue[T]{value: value}, true, nil)
	}
	return registerInitializerResource(scope, name, resourceValue[T]{value: value}, nilResourceValue(value), func(ctx context.Context) error {
		return close(ctx, value)
	})
}

// registerInitializerResource 业务作用：保持登记与输出的实际阶段责任，并在资格和容量复验后交付值及退役动作。
// 参数说明：
// - scope：原阶段作用域。
// - name：待校验的有限资源名。
// - value：已保留精确泛型类型的包装值。
// - invalid：原值为空或缺少必要关闭动作。
// - close：普通资源为空，受管资源的唯一关闭回调。
// 返回：资源与动作一起生效；拒绝或输出异常不执行调用方的关闭回调。
func registerInitializerResource(scope *Scope, name string, value any, invalid bool, close func(context.Context) error) (err error) {
	var admitted *initializerStageAccess
	defer func() {
		if admitted != nil {
			defer admitted.releaseResourceAccess()
		}
		observeInitializerResource(err)
	}()
	access, err := acquireInitializerStage(scope)
	if err != nil {
		return err
	}
	admitted = access
	if !validResourceName(name) || invalid {
		return ErrResourceInvalid
	}
	id, err := access.registerResource(scope, name, value, close)
	if err == nil {
		applicationLogger.Info("initializer resource registered", "operation", "initializer_resource_registered", "owner_id", access.plan.ownerID, "initializer_id", access.initializerID+1, "resource_id", id)
	}
	return err
}

// releaseResourceAccess 业务作用：全部资源登记或查找日志退出后归还当前阶段责任。
// 参数说明: 无。
// 返回：实际受理数量减少，封口后的等待者可以继续收尾，不重新开放权限。
func (access *initializerStageAccess) releaseResourceAccess() {
	access.mu.Lock()
	access.active--
	access.mu.Unlock()
	access.users.Done()
}

// registerResource 业务作用：在停止、阶段、清理容量与资源目录共同保护下原子保存资源和全局清理位置。
// 参数说明：
// - scope：携带原组件目录与固定身份的阶段作用域。
// - name：已经验证的资源名。
// - value：不可变的精确类型包装。
// - close：可选物理关闭，不在任何目录或控制锁内调用。
// 返回：应用内固定资源编号；任一拒绝不改变资源、动作或容量。
func (access *initializerStageAccess) registerResource(scope *Scope, name string, value any, close func(context.Context) error) (uint64, error) {
	p := access.plan
	p.application.gate.mu.RLock()
	defer p.application.gate.mu.RUnlock()
	access.mu.Lock()
	defer access.mu.Unlock()
	// 停止和阶段结束必须先阻止扩展资源责任，已持有Scope不能延后封口。
	if access.closed || p.application.gate.closed {
		return 0, ErrInitializerStage
	}
	if err := access.ctx.Err(); err != nil {
		return 0, err
	}
	p.cleanupMu.Lock()
	defer p.cleanupMu.Unlock()
	if len(p.cleanups) >= MaxInitializerCleanups {
		return 0, ErrInitializerCleanupCapacity
	}
	d := scope.directory
	d.mu.Lock()
	defer d.mu.Unlock()
	key := resourceKey{
		owner: access.initializerName,
		name:  name,
	}
	if d.initializers[key].owner != nil {
		return 0, ErrResourceExists
	}
	if len(d.entries)+len(d.initializers) >= MaxApplicationResources {
		return 0, ErrResourceCapacity
	}
	id := uint64(len(d.entries) + len(d.initializers) + 1)
	owner := &resourceOwner{
		resources:     1,
		logger:        scope.owner.logger.With("initializer_id", access.initializerID+1, "initializer_resource_id", id),
		applicationID: scope.owner.applicationID,
		componentID:   scope.owner.componentID,
	}
	if d.initializers == nil {
		d.initializers = make(map[resourceKey]resourceEntry)
	}
	d.initializers[resourceKey{
		owner: access.initializerName,
		name:  strings.Clone(name),
	}] = resourceEntry{
		value: value,
		owner: owner,
		id:    id,
	}
	// 发布值与撤销新借用的动作必须一起提交，观察失败不能留下无人回收的已发布资源。
	p.cleanups = append(p.cleanups, &initializerCleanup{
		initializerID: access.initializerID,
		run: func(ctx context.Context) error {
			// 先永久撤销该资源的新借用，再等真实借用和日志归还，最后才允许物理关闭。
			owner.retire()
			if close != nil {
				return close(ctx)
			}
			return nil
		},
	})
	return id, nil
}

// LookupInitializerResource 业务作用：按初始化器的显式直接依赖取得同代精确类型句柄，不把关闭权交给消费者。
// 参数说明：
// - scope：当前阶段作用域，成功取得的Handle可在后续受管工作中继续使用。
// - initializer：当前初始化器自身或Requires直接声明的初始化器名称。
// - name：该初始化器已经成功登记的资源名。
// 返回：精确类型匹配且未退役时交付固定Handle；旧阶段、未声明依赖、缺失或类型不同均拒绝，不跨应用回退。
func LookupInitializerResource[T any](scope *Scope, initializer, name string) (handle Handle[T], err error) {
	var admitted *initializerStageAccess
	defer func() {
		if admitted != nil {
			defer admitted.releaseResourceAccess()
		}
		observeInitializerResource(err)
	}()
	access, err := acquireInitializerStage(scope)
	if err != nil {
		return handle, err
	}
	admitted = access
	entry, err := access.lookupResource(scope, initializer, name)
	if err != nil {
		return handle, err
	}
	value, matches := entry.value.(resourceValue[T])
	if !matches {
		return handle, ErrResourceType
	}
	return Handle[T]{
		value: value.value,
		owner: entry.owner,
		id:    entry.id,
	}, nil
}

// lookupReadyInitializerResource 业务作用：供具有固定所有者名称的应用业务端点读取本代已登记能力。
// 参数说明：
// - app：实际拥有此目录及准入的应用。
// - initializer：调用入口固定的资源所有者。
// - name：已经按该入口业务合同验证的原名称。
// 返回：应用已开放且资源精确匹配时交付。失权或缺名时不回退到其它运行态。
func lookupReadyInitializerResource[T any](app *Application, initializer, name string) (T, error) {
	handle, err := lookupReadyInitializerHandle[T](app, initializer, name)
	return handle.value, err
}

// lookupReadyInitializerHandle 业务作用：以原应用准入和确切目录登记为长期业务保留可排干的资源句柄。
// 参数说明：
// - app：拥有本次应用目录及准入的原应用。
// - initializer：确切的初始化器所有者。
// - name：已经按业务合同验证的原资源名称。
// 返回：已开放应用中原资源的借用句柄；关闭、缺失或类型不匹配时不交付。
func lookupReadyInitializerHandle[T any](app *Application, initializer, name string) (Handle[T], error) {
	var result Handle[T]
	if app == nil || app.gate == nil || app.directory == nil {
		return result, ErrResourceInvalid
	}
	err := app.gate.Admit(func() error {
		var err error
		result, err = lookupRegisteredInitializerHandle[T](app.directory, initializer, name)
		return err
	})
	return result, err
}

// lookupRegisteredInitializerHandle 业务作用：固定已获应用准入的调用所需的原启动资源，避免在排干期间重新裁决该调用的准入。
// 参数说明：
// - directory：由已接纳责任保护的原应用资源目录。
// - initializer：固定的资源初始化器身份。
// - name：该初始化器已登记的确切资源名称。
// 返回：固定资源副本或目录错误。调用者须已持有覆盖全部使用的准入责任。
func lookupRegisteredInitializerHandle[T any](directory *directory, initializer, name string) (Handle[T], error) {
	key := resourceKey{
		owner: initializer,
		name:  name,
	}
	directory.mu.Lock()
	entry, found := directory.initializers[key]
	directory.mu.Unlock()
	if !found {
		return Handle[T]{}, ErrResourceMissing
	}
	value, ok := entry.value.(resourceValue[T])
	if !ok {
		return Handle[T]{}, ErrResourceType
	}
	return Handle[T]{
		value: value.value,
		owner: entry.owner,
		id:    entry.id,
	}, nil
}

// lookupResource 业务作用：同时复验原阶段与依赖声明，再读取本应用的独立初始化资源目录。
// 参数说明：
// - scope：原目录访问对象。
// - initializer：待查资源的初始化所有者。
// - name：所有者内资源名。
// 返回：不可自动换代的条目副本；不输出日志、不执行资源回调。
func (access *initializerStageAccess) lookupResource(scope *Scope, initializer, name string) (resourceEntry, error) {
	access.plan.application.gate.mu.RLock()
	defer access.plan.application.gate.mu.RUnlock()
	access.mu.Lock()
	defer access.mu.Unlock()
	if access.closed || access.plan.application.gate.closed {
		return resourceEntry{}, ErrInitializerStage
	}
	if err := access.ctx.Err(); err != nil {
		return resourceEntry{}, err
	}
	allowed := initializer == access.initializerName
	for _, dependency := range access.requires {
		allowed = allowed || initializer == dependency
	}
	// 不查目录就拒绝未声明依赖，避免通过查找探测或扩大初始化权限。
	if !allowed {
		return resourceEntry{}, ErrResourceDependency
	}
	d := scope.directory
	d.mu.Lock()
	entry, exists := d.initializers[resourceKey{
		owner: initializer,
		name:  name,
	}]
	d.mu.Unlock()
	if !exists {
		return resourceEntry{}, ErrResourceMissing
	}
	return entry, nil
}
