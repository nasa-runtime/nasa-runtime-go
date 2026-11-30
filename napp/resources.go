package napp

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"nasa/nalog"
	"nasa/natx"
	"nasa/naweb"
)

const (
	// MaxResourcesPerComponent 限制单个组件登记的资源引用数量。
	MaxResourcesPerComponent = 1024
	// MaxApplicationResources 限制整个应用目录的资源引用数量。
	MaxApplicationResources = 16384
	// MaxResourceNameBytes 限制单个资源名称的 UTF-8 字节数。
	MaxResourceNameBytes = 256
)

var (
	ErrResourceInvalid            = errors.New("napp: invalid resource declaration")
	ErrResourceExists             = errors.New("napp: resource already registered")
	ErrResourceCapacity           = errors.New("napp: resource capacity exceeded")
	ErrResourceRegistrationClosed = errors.New("napp: resource registration closed")
	ErrResourceDependency         = errors.New("napp: undeclared resource dependency")
	ErrResourceMissing            = errors.New("napp: resource missing")
	ErrResourceType               = errors.New("napp: resource type mismatch")
	ErrResourceUseInvalid         = errors.New("napp: invalid resource use")
	resourceScopeFault            nalog.EventGate
	resourceHandleFault           nalog.EventGate
)

type resourceKey struct {
	owner string
	name  string
}

type resourceEntry struct {
	value any
	owner *resourceOwner
	id    uint64
}

// resourceValue 保留登记时的精确接口类型，避免 Lookup 扩大为带关闭权的具体类型。
type resourceValue[T any] struct {
	value T
}

type resourceOwner struct {
	prepareScope  *Scope
	prepareClosed atomic.Bool
	mu            sync.Mutex
	retired       bool
	users         sync.WaitGroup
	active        int
	resources     int
	drained       atomic.Bool
	logger        *slog.Logger
	applicationID uint64
	componentID   uint64
	faults        [15]nalog.EventGate
}

type directory struct {
	mu             sync.Mutex
	application    *Application
	entries        map[resourceKey]resourceEntry
	initializers   map[resourceKey]resourceEntry
	owners         map[string]*resourceOwner
	applicationID  uint64
	schemaMetrics  *schemaRegistryMetricsReader
	objectMetrics  *applicationObjectMetricsReader
	grpcMetrics    *grpcMetricsReader
	cryptoMetrics  []*applicationCryptoMetricsReader
	rateLimits     []*distributedRateLimitState
	metricExports  []*metricsExporterOwner
	webIdempotency *naweb.IdempotencyBinding
}

// Scope 限制组件只能注册自己的资源并借用显式声明的直接依赖。
type Scope struct {
	initializer  *initializerStageAccess
	mu           sync.Mutex
	frozen       bool
	name         string
	dependencies map[string]bool
	directory    *directory
	gate         *Gate
	owner        *resourceOwner
}

// Handle 固定资源身份与原 owner；同名新应用不会替换该句柄的目标。
// T 应为业务所需的小接口，资源关闭权留给组件或初始化清理责任。
type Handle[T any] struct {
	value T
	owner *resourceOwner
	id    uint64
}

// ResourceIdentity 关联同一进程内应用、组件与资源事件，不是持久身份或外部权限凭据。
type ResourceIdentity struct {
	ApplicationID uint64
	ComponentID   uint64
	ResourceID    uint64
}

// Identity 业务作用：让宿主将固定资源句柄与日志中的 owner_id/resource_owner_id/resource_id 关联。
// 参数说明: 无。
// 返回：本代不可变身份；空句柄返回零值，身份不会因退役或同名新应用而换代。
func (h Handle[T]) Identity() ResourceIdentity {
	if h.owner == nil {
		return ResourceIdentity{}
	}
	return ResourceIdentity{
		ApplicationID: h.owner.applicationID,
		ComponentID:   h.owner.componentID,
		ResourceID:    h.id,
	}
}

// scope 业务作用：为准备阶段创建独立资源目录访问权限及固定事件身份。
// 参数说明：
// - component：已通过依赖审计的组件。
// - gate：本应用固定的业务准入与日志身份。
// - index：冻结计划中的位置，用于关联本应用内的资源 owner。
// 返回：只能在准备阶段登记资源的作用域，不连接外部资源。
func (d *directory) scope(component Component, gate *Gate, index int) *Scope {
	dependencies := make(map[string]bool)
	for _, dependency := range component.Dependencies {
		dependencies[dependency] = true
	}
	owner := &resourceOwner{
		logger:        gate.logger.With("runtime", "resources", "resource_owner_id", index+1),
		applicationID: d.applicationID,
		componentID:   uint64(index + 1),
	}
	prepared := &Scope{
		name:         component.Name,
		dependencies: dependencies,
		directory:    d,
		gate:         gate,
		owner:        owner,
	}
	// 原准备对象在发布owner前固定，后续路由绑定能拒绝保留未封口字段的Scope值副本。
	owner.prepareScope = prepared
	d.mu.Lock()
	if d.owners == nil {
		d.owners = make(map[string]*resourceOwner)
	}
	d.owners[component.Name] = owner
	d.mu.Unlock()
	return prepared
}

// Gate 业务作用：使本组件创建的执行器绑定应用共享准入。
// 参数说明: 无。
// 返回：本代固定门禁，不授予单组件提前开放的能力。
func (s *Scope) Gate() *Gate {
	return s.gate
}

// freeze 业务作用：准备结束后禁止再增加或覆盖命名资源。
// 参数说明: 无。
// 返回：无返回值；已有句柄继续指向原资源。
func (s *Scope) freeze() {
	s.mu.Lock()
	// 准备回调已结束，先关闭登记窗口，随后阶段日志阻塞也不能延长创建资源责任的资格。
	s.frozen = true
	s.mu.Unlock()
}

// Provide 业务作用：在组件准备阶段登记一个由该组件独占关闭的有限命名资源。
// 参数说明：
// - scope：资源 owner 的准备作用域，不得为空。
// - name：owner 内唯一、无首尾空白的 UTF-8 名称，最多 MaxResourceNameBytes 字节。
// - value：供消费者借用的非 nil 值；建议显式选择不含 Close 的接口类型。
// 返回：登记后 INFO；非法值、阶段关闭、重名或容量超限拒绝，不接管未登记资源，日志不持控制锁。
func Provide[T any](scope *Scope, name string, value T) error {
	if !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	if !validResourceName(name) || nilResourceValue(value) {
		scope.owner.observeFailure(0, 0)
		return ErrResourceInvalid
	}
	scope.mu.Lock()
	if scope.frozen {
		// 准备窗口关闭后不能形成新的资源责任，拒绝状态先于日志输出。
		scope.mu.Unlock()
		scope.owner.observeFailure(3, 0)
		return ErrResourceRegistrationClosed
	}
	d := scope.directory
	d.mu.Lock()
	owner := scope.owner
	owner.mu.Lock()
	key := resourceKey{
		owner: scope.name,
		name:  name,
	}
	index := -1
	var err error
	switch {
	case owner.retired:
		index, err = 3, ErrResourceRegistrationClosed
	case d.entries[key].owner != nil:
		index, err = 1, ErrResourceExists
	case owner.resources >= MaxResourcesPerComponent || len(d.entries)+len(d.initializers) >= MaxApplicationResources:
		index, err = 2, ErrResourceCapacity
	}
	var id uint64
	if err == nil {
		id = uint64(len(d.entries) + len(d.initializers) + 1)
		d.entries[key] = resourceEntry{
			value: resourceValue[T]{value: value},
			owner: owner,
			id:    id,
		}
		owner.resources++
	}
	owner.mu.Unlock()
	d.mu.Unlock()
	scope.mu.Unlock()
	if err != nil {
		owner.observeFailure(index, 0)
		return err
	}
	owner.observeRecovery(id, 0, 1, 2)
	owner.logger.Info("application resource registered", "operation", "resource_provide", "resource_id", id)
	return nil
}

// Lookup 业务作用：按显式 owner 和资源名构造不可自动换代的业务句柄。
// 参数说明：
// - scope：消费者的准备作用域。
// - owner：自身或已声明的直接依赖名称。
// - name：被依赖 owner 登记的资源名。
// 返回：精确类型匹配的句柄；未授权、缺失、类型不符或目标退役时拒绝，不回退到其它同名来源。
func Lookup[T any](scope *Scope, owner, name string) (Handle[T], error) {
	if !validResourceScope(scope) {
		return Handle[T]{}, ErrResourceInvalid
	}
	if owner != scope.name && !scope.dependencies[owner] {
		// 未声明的依赖不授予借用资格，不查询其它 owner 以推断或扩大权限。
		scope.owner.observeFailure(4, 0)
		return Handle[T]{}, ErrResourceDependency
	}
	d := scope.directory
	d.mu.Lock()
	entry, exists := d.entries[resourceKey{
		owner: owner,
		name:  name,
	}]
	d.mu.Unlock()
	if !exists {
		scope.owner.observeFailure(5, 0)
		return Handle[T]{}, ErrResourceMissing
	}
	value, matches := entry.value.(resourceValue[T])
	if !matches {
		scope.owner.observeFailure(6, entry.id)
		return Handle[T]{}, ErrResourceType
	}
	entry.owner.mu.Lock()
	retired := entry.owner.retired
	entry.owner.mu.Unlock()
	if retired {
		// 查找到声明不等于仍有资源权威；退役后不能再把旧目标作为可借用资源发布。
		scope.owner.observeFailure(7, entry.id)
		return Handle[T]{}, ErrClosed
	}
	scope.owner.observeRecovery(entry.id, 4, 5, 6)
	return Handle[T]{
		value: value.value,
		owner: entry.owner,
		id:    entry.id,
	}, nil
}

// Use 业务作用：在真实同步借用和结果观察期间保持资源存活，关闭开始后拒绝新的借用。
// 参数说明：
// - ctx：调用方的取消与期限，在进入前检查并由正文继续传递；不得为 nil。
// - action：同步业务操作，不得为空、保存或异步泄漏原始资源，也不得自行关闭它。
// 返回：原业务结果；取消/退役拒绝不执行正文，panic/Goexit 保持原语义，真实责任包含日志返回。
// 资源借用不是业务准入；应用任务仍须通过 Gate，排干中的已受理责任可以继续借用依赖。
func (h Handle[T]) Use(ctx context.Context, action func(T) error) (err error) {
	if h.owner == nil {
		if decision := resourceHandleFault.Failure(); decision.Emit {
			applicationLogger.Warn("application resource handle absent", "operation", "resource_use", "reason", "handle_missing", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return ErrClosed
	}
	h.owner.mu.Lock()
	retired := h.owner.retired
	h.owner.mu.Unlock()
	if retired {
		// 已退役句柄稳定拒绝，调用方的取消或无效参数不能改变资源权威已经结束的事实。
		h.owner.observeFailure(8, h.id)
		return ErrClosed
	}
	if ctx == nil || action == nil {
		h.owner.observeFailure(9, h.id)
		return ErrResourceUseInvalid
	}
	if err := ctx.Err(); err != nil {
		h.owner.observeFailure(resourceUseFailure(err), h.id)
		return err
	}
	if !h.owner.tryBorrow() {
		// 退役拒绝在锁外观察，不让日志延后其它借用的归还。
		h.owner.observeFailure(8, h.id)
		return ErrClosed
	}
	// 正文和终态日志都退出后才归还原责任，避免物理资源提前关闭。
	defer h.owner.releaseBorrow()
	returned, exited := false, true
	defer func() {
		if exited {
			// 只有回调所在调用栈未实际返回才是Goexit；不能用recover的nil值替代真实退出证据。
			h.owner.observeFailure(14, h.id)
		}
	}()
	var failure any
	func() {
		defer func() {
			failure = recover()
		}()
		err = action(h.value)
		returned = true
	}()
	exited = false
	if !returned {
		// 独立回调栈已返回而正文未完成，说明panic确实发生；旧nil语义也必须重新抛出，不能变成成功返回。
		h.owner.observeFailure(13, h.id)
		panic(failure)
	}
	if err != nil {
		h.owner.observeFailure(resourceUseFailure(err), h.id)
	} else {
		h.owner.observeRecovery(h.id, 9, 10, 11, 12, 13, 14)
	}
	return err
}

// tryBorrow 业务作用：在资源退役前保留本次借用，使物理关闭等待真实归还。
// 参数说明: 无。
// 返回：已计入原资源真实借用时为真。退役后稳定拒绝，允许原关闭方等待已有借用。
func (owner *resourceOwner) tryBorrow() bool {
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.retired {
		return false
	}
	// 与退役共用锁，先计入当前责任再开放资源使用，退役后的 Wait 不会与新 Add 交错。
	owner.users.Add(1)
	owner.active++
	return true
}

// releaseBorrow 业务作用：在最后一次实际使用结束后归还原资源借用。
// 参数说明: 无。
// 返回：原活动借用减少，最后一项归还允许退役继续。
func (owner *resourceOwner) releaseBorrow() {
	owner.mu.Lock()
	owner.active--
	owner.mu.Unlock()
	owner.users.Done()
}

// retire 业务作用：先撤销某资源 owner 的新借用，再等待所有借用和终态日志真实结束。
// 参数说明：
// - name：当前关闭的资源 owner 名称。
// 返回：借用全部退出；外层等待超时不释放本责任，重复退役不重复发布生命周期事件。
func (d *directory) retire(name string) {
	d.mu.Lock()
	owner := d.owners[name]
	d.mu.Unlock()
	if owner == nil {
		return
	}
	owner.retire()
}

// retire 业务作用：撤销同一资源责任的新借用并等待真实正文与日志，供组件及初始化清理共用。
// 参数说明: 无。
// 返回：全部借用已归还；同步输出结束前不能关闭底层资源，重复调用不再次发布退役事件。
func (owner *resourceOwner) retire() {
	owner.mu.Lock()
	changed := !owner.retired
	owner.retired = true
	resources, active := owner.resources, owner.active
	owner.mu.Unlock()
	// 先撤资格再观察，输出阻塞时旧句柄也不能发起新借用；物理关闭必须等整个函数返回。
	if changed && resources > 0 {
		owner.logger.Info("application resource admission closed", "operation", "resource_retire", "resources", resources, "active", active)
	}
	owner.users.Wait()
	if !owner.drained.Swap(true) && resources > 0 {
		owner.logger.Info("application resource borrows completed", "operation", "resource_drained", "resources", resources)
	}
}

// validResourceScope 业务作用：拒绝空或非应用创建的作用域，避免在锁内触发不可恢复的空引用。
// 参数说明：
// - scope：调用方传入的作用域。
// 返回：仅具有完整目录、owner 和门禁时为 true；失败使用一个固定 ERROR 来源，不记录输入。
func validResourceScope(scope *Scope) bool {
	if scope != nil && scope.directory != nil && scope.owner != nil && scope.gate != nil {
		if decision := resourceScopeFault.Recovery(); decision.Emit {
			scope.owner.logger.Info("application resource scope observed valid", "operation", "resource_scope", "result", "scope_available", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return true
	}
	if decision := resourceScopeFault.Failure(); decision.Emit {
		applicationLogger.Error("application resource scope absent", "operation", "resource_config", "reason", "scope_invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	return false
}

// validResourceName 业务作用：限制目录身份字节和语法，避免登记无意义或无界名称。
// 参数说明：
// - name：组件内部资源名称。
// 返回：非空、有效 UTF-8、无首尾空白与 ASCII 控制字符且长度在上限内时为 true。
func validResourceName(name string) bool {
	if name == "" || len(name) > MaxResourceNameBytes || !utf8.ValidString(name) || strings.TrimSpace(name) != name {
		return false
	}
	for _, value := range name {
		if value < 32 || value == 127 {
			return false
		}
	}
	return true
}

// nilResourceValue 业务作用：阻止发布接口或动态值为空的资源，保留合法数值零值。
// 参数说明：
// - value：待登记资源。
// 返回：nil 接口或可空动态值为 nil 时为 true，不调用资源方法。
func nilResourceValue(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}

// resourceUseFailure 业务作用：区分正常取消、期限和业务借用失败，不展开原始错误。
// 参数说明：
// - err：调用入口或正文返回的错误。
// 返回：标准及原事务包装中明确取消INFO、期限WARN，其它错误按业务失败ERROR；不调用任意业务错误方法。
func resourceUseFailure(err error) int {
	// 诊断不能执行业务错误的匹配或解包方法；未知包装只保留失败类别，原错误仍原样交给调用者显式判断。
	cancellation := natx.CancellationCause(err)
	if cancellation == nil {
		cancellation = sqliteResourceCancellation(err)
	}
	if cancellation == context.Canceled {
		return 10
	}
	if cancellation == context.DeadlineExceeded {
		return 11
	}
	return 12
}

// observeFailure 业务作用：按固定资源 owner 和有限故障来源记录失败，不按资源 key 扩展历史表。
// 参数说明：
// - index：登记、查找或借用的固定故障类别。
// - id：已登记资源的进程内编号；没有确定资源时为零。
// 返回：限频后的级别、原因、抑制数与顺序，不记录原始资源名、值、错误或 panic。
func (owner *resourceOwner) observeFailure(index int, id uint64) {
	decision := owner.faults[index].Failure()
	if !decision.Emit {
		return
	}
	reason := [...]string{"declaration_invalid", "resource_duplicate", "resource_capacity", "registration_closed", "dependency_undeclared", "resource_missing", "type_mismatch", "lookup_retired", "borrow_retired", "borrow_invalid", "canceled", "deadline_exceeded", "action_failed", "action_panicked", "action_exited"}[index]
	level := slog.LevelError
	if index == 2 || index == 3 || index == 7 || index == 8 || index == 11 {
		level = slog.LevelWarn
	} else if index == 10 {
		level = slog.LevelInfo
	}
	owner.logger.Log(context.Background(), level, "application resource operation declined", "operation", "resource_failure", "reason", reason, "resource_id", id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
}

// observeRecovery 业务作用：记录 owner 内后续健康操作，不把其它资源成功解释为历史业务已补偿。
// 参数说明：
// - id：本次成功观察的资源编号。
// - indices：此次操作已经满足的固定类别。
// 返回：有既往失败时输出 INFO 和抑制数，不重试或改写原业务结果。
func (owner *resourceOwner) observeRecovery(id uint64, indices ...int) {
	for _, index := range indices {
		if decision := owner.faults[index].Recovery(); decision.Emit {
			owner.logger.Info("application resource operation observed success", "operation", "resource_healthy", "category", index, "resource_id", id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
