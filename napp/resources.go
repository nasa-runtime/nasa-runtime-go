package napp

import (
	"context"
	"fmt"
	"sync"
)

type resourceKey struct {
	owner string
	name  string
}

type resourceEntry struct {
	value any
	owner *resourceOwner
}

// resourceValue 保留登记时的精确接口类型，避免 Lookup 扩大为带关闭权的具体类型。
type resourceValue[T any] struct {
	value T
}

type resourceOwner struct {
	mu      sync.Mutex
	retired bool
	users   sync.WaitGroup
}

type directory struct {
	mu      sync.Mutex
	entries map[resourceKey]resourceEntry
	owners  map[string]*resourceOwner
}

// Scope 限制组件只能注册自己的资源并借用显式声明的直接依赖。
type Scope struct {
	mu           sync.Mutex
	frozen       bool
	name         string
	dependencies map[string]bool
	directory    *directory
	gate         *Gate
}

// Handle 固定资源身份与原 owner；同名新应用不会替换该句柄的目标。
// T 应为业务所需的小接口，资源关闭权留给 Component.Close。
type Handle[T any] struct {
	value T
	owner *resourceOwner
}

// scope 业务作用：为准备阶段创建独立资源目录访问权限。
// 参数说明：
// - component：已通过依赖审计的组件。
// - gate：本应用固定的业务准入。
// 返回：只能在准备阶段登记资源的作用域。
func (d *directory) scope(component Component, gate *Gate) *Scope {
	dependencies := make(map[string]bool)
	for _, dependency := range component.Dependencies {
		dependencies[dependency] = true
	}
	d.mu.Lock()
	if d.owners == nil {
		d.owners = make(map[string]*resourceOwner)
	}
	d.owners[component.Name] = &resourceOwner{}
	d.mu.Unlock()
	return &Scope{
		name:         component.Name,
		dependencies: dependencies,
		directory:    d,
		gate:         gate,
	}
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
	s.frozen = true
	s.mu.Unlock()
}

// Provide 业务作用：在组件准备阶段登记一个由该组件独占关闭的命名资源。
// 参数说明：
// - scope：资源 owner 的准备作用域。
// - name：owner 内唯一且非空的资源名称。
// - value：供消费者借用的值；建议显式选择不含 Close 的接口类型。
// 返回：登记成功；准备已结束、重名或名称为空时拒绝，不接管未登记资源。
func Provide[T any](scope *Scope, name string, value T) error {
	scope.mu.Lock()
	defer scope.mu.Unlock()
	if scope.frozen || name == "" {
		return fmt.Errorf("napp: resource registration closed or empty name")
	}
	d := scope.directory
	d.mu.Lock()
	defer d.mu.Unlock()
	key := resourceKey{
		owner: scope.name,
		name:  name,
	}
	if _, exists := d.entries[key]; exists {
		return fmt.Errorf("napp: duplicate resource %s/%s", scope.name, name)
	}
	d.entries[key] = resourceEntry{
		value: resourceValue[T]{value: value},
		owner: d.owners[scope.name],
	}
	return nil
}

// Lookup 业务作用：按显式 owner 和资源名构造不可自动换代的业务句柄。
// 参数说明：
// - scope：消费者的准备作用域。
// - owner：自身或已声明的直接依赖名称。
// - name：被依赖 owner 登记的资源名。
// 返回：类型匹配的句柄；未授权、缺失或类型不符时拒绝，不回退到其它同名来源。
func Lookup[T any](scope *Scope, owner, name string) (Handle[T], error) {
	if owner != scope.name && !scope.dependencies[owner] {
		return Handle[T]{}, fmt.Errorf("napp: undeclared resource dependency %q", owner)
	}
	d := scope.directory
	d.mu.Lock()
	defer d.mu.Unlock()
	entry, exists := d.entries[resourceKey{
		owner: owner,
		name:  name,
	}]
	if !exists {
		return Handle[T]{}, fmt.Errorf("napp: missing resource %s/%s", owner, name)
	}
	value, matches := entry.value.(resourceValue[T])
	if !matches {
		return Handle[T]{}, fmt.Errorf("napp: resource type mismatch %s/%s", owner, name)
	}
	return Handle[T]{
		value: value.value,
		owner: entry.owner,
	}, nil
}

// Use 业务作用：在真实同步借用期间保持资源存活，关闭开始后拒绝新的借用。
// 参数说明：
// - ctx：调用方的取消与期限，只在进入前复验并由正文继续传递。
// - action：同步业务操作，不得保存或异步泄漏参数中的原始资源，也不得自行关闭它。
// 返回：原业务结果；owner 已退役、空句柄或入口取消时不执行正文。
// 资源借用不是业务准入；应用任务仍须通过 Gate，排干中的已受理责任可以继续借用依赖。
func (h Handle[T]) Use(ctx context.Context, action func(T) error) error {
	if h.owner == nil {
		return ErrClosed
	}
	h.owner.mu.Lock()
	if h.owner.retired {
		h.owner.mu.Unlock()
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		h.owner.mu.Unlock()
		return err
	}
	// 新借用与退役使用同一门禁；Wait 之后不会再出现新的 Add。
	h.owner.users.Add(1)
	h.owner.mu.Unlock()
	defer h.owner.users.Done()
	return action(h.value)
}

// retire 业务作用：撤销某资源 owner 的新借用并等待全部既有借用真实返回。
// 参数说明：
// - name：当前关闭的资源 owner 名称。
// 返回：借用全部退出；等待者超时由应用外层处理，不影响本责任。
func (d *directory) retire(name string) {
	d.mu.Lock()
	owner := d.owners[name]
	d.mu.Unlock()
	if owner == nil {
		return
	}
	owner.mu.Lock()
	owner.retired = true
	owner.mu.Unlock()
	owner.users.Wait()
}
