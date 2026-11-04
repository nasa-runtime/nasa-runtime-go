// ============================================================================
// ws/endpoint.go —— 端点 + 事件 handler + 代际号热替换。对照 Rust ws/src/endpoint.rs。
//
// 【EventHandler 两种执行语义】对齐原实现 sync=true / sync=false:
//   - Inline:读循环内同步执行,只允许短 CPU 操作,不可阻塞;
//   - Async:起 goroutine 后台执行(Rust 提交 tokio task)。
// 不用注解/反射,handler 是函数类型(Rust 用闭包 Arc<dyn Fn>)。
// ============================================================================

package naws

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// MaxEndpointLen endpoint path / socket.io namespace 的最大字节数(审查 R22 P2):
// CONNECT ok 必须装进 MIN_MAX_FRAME。注册期与 CONNECT 期都按此校验。对照 Rust MAX_ENDPOINT_LEN。
const MaxEndpointLen = 256

// EventHandlerKind handler 执行语义。
type EventHandlerKind uint8

const (
	// HandlerInline 读循环内同步执行(sync=true):短 CPU,不可阻塞。
	HandlerInline EventHandlerKind = iota
	// HandlerAsync 起 goroutine 后台执行(sync=false):可阻塞 I/O。
	HandlerAsync
)

// EventFunc 事件处理函数。入参 = 受控句柄 + 业务 payload(opaque bytes)。
// 对照 Rust EventHandler 的两个 Arc<dyn Fn(SessionHandle, Bytes)>;Go 统一成同一签名 +
// Kind 区分同步/异步(Async 由分派方在 goroutine 调用,函数体内可阻塞)。
type EventFunc func(h *SessionHandle, payload []byte)

// EventHandler 事件处理器:函数 + 执行语义。对照 Rust enum EventHandler{Inline,Async}。
type EventHandler struct {
	Kind EventHandlerKind
	Fn   EventFunc
}

// LifecycleFunc 生命周期 hook(同步,通常很短;JoinGroup 等都是同步的)。对照 Rust LifecycleHandler。
type LifecycleFunc func(h *SessionHandle)

// Endpoint 端点:path + 事件表 + onConnect/onDisconnect。不可变快照(build 后不再改)。
// 对照 Rust struct Endpoint。
type Endpoint struct {
	path         string
	events       map[string]EventHandler
	onConnect    LifecycleFunc
	onDisconnect LifecycleFunc
}

func (e *Endpoint) Path() string { return e.path }

// Event 取事件 handler。返回 (handler, ok)。
func (e *Endpoint) Event(name string) (EventHandler, bool) {
	h, ok := e.events[name]
	return h, ok
}

func (e *Endpoint) OnConnect() LifecycleFunc    { return e.onConnect }
func (e *Endpoint) OnDisconnect() LifecycleFunc { return e.onDisconnect }

// EndpointBuilder 端点构造器。对照 Rust EndpointBuilder(链式)。
type EndpointBuilder struct {
	path         string
	events       map[string]EventHandler
	onConnect    LifecycleFunc
	onDisconnect LifecycleFunc
}

// NewEndpointBuilder 起一个 builder。对照 Rust Endpoint::builder。
func NewEndpointBuilder(path string) *EndpointBuilder {
	return &EndpointBuilder{path: path, events: make(map[string]EventHandler)}
}

func (b *EndpointBuilder) OnConnect(f LifecycleFunc) *EndpointBuilder {
	b.onConnect = f
	return b
}

func (b *EndpointBuilder) OnDisconnect(f LifecycleFunc) *EndpointBuilder {
	b.onDisconnect = f
	return b
}

// OnEventInline 同步事件(对齐原实现 sync=true)。事件名重复/空 → panic(配置期编程错误,快速失败)。
func (b *EndpointBuilder) OnEventInline(event string, f EventFunc) *EndpointBuilder {
	b.putEvent(event, EventHandler{Kind: HandlerInline, Fn: f})
	return b
}

// OnEventAsync 异步事件(对齐原实现 sync=false)。事件名重复/空 → panic。
func (b *EndpointBuilder) OnEventAsync(event string, f EventFunc) *EndpointBuilder {
	b.putEvent(event, EventHandler{Kind: HandlerAsync, Fn: f})
	return b
}

// putEvent 插入事件 handler:空名或重名 → panic(不静默覆盖,§11.6)。对照 Rust put_event。
func (b *EndpointBuilder) putEvent(event string, h EventHandler) {
	if event == "" {
		panic(fmt.Sprintf("event name must not be empty (endpoint %s)", b.path))
	}
	if _, dup := b.events[event]; dup {
		panic(fmt.Sprintf("duplicate event handler %q on endpoint %s", event, b.path))
	}
	b.events[event] = h
}

// Build 产出不可变 Endpoint。
func (b *EndpointBuilder) Build() *Endpoint {
	return &Endpoint{
		path:         b.path,
		events:       b.events,
		onConnect:    b.onConnect,
		onDisconnect: b.onDisconnect,
	}
}

// validateEndpointPath endpoint path 不变量(register 与 replace 共用;审查 R23 P2):
// 非空 + ≤ MaxEndpointLen(path 即 socket.io namespace,过长会让 CONNECT ok 超 max_frame)。
func validateEndpointPath(path string) error {
	if path == "" {
		return fmt.Errorf("endpoint path must not be empty")
	}
	if len(path) > MaxEndpointLen {
		return fmt.Errorf("endpoint path too long (%d > %d bytes): %s", len(path), MaxEndpointLen, path)
	}
	return nil
}

// endpointSlot registry 槽位:endpoint + **代际号**(审查 R25 P1)。
// generation 由 registry 级单调计数器分配,unregister→register 同 path **绝不复用**——否则旧会话
// 可能与新 endpoint 代际碰撞。
type endpointSlot struct {
	generation uint64
	endpoint   *Endpoint
}

// EndpointMutationHook endpoint 变更(replace/unregister)后的回调(Server 装配注入,包级私有):
// 入参 = 变更的 path。hook 自己执行时读取当前代际(而非携带快照)——并发多次变更的 hook 乱序
// 到达时,迟到的也只按"最新代际"清旧,不误关新会话。对照 Rust EndpointMutationHook。
type EndpointMutationHook func(path string)

// EndpointRegistry 端点注册表。重复注册默认拒绝(§11.6),热替换走 Replace。
// 【代际语义】每次 register/replace 取新 generation;会话在鉴权时绑定 (generation, *Endpoint) 快照;
// replace/unregister 经 mutation hook 主动关闭旧代际会话。对照 Rust EndpointRegistry。
//
// check-and-insert 用一把锁(同 registry 思路):Go 不用 sync.Map,因为 register 需要"判重+插入+
// 分配代际"的复合原子性。
type EndpointRegistry struct {
	mu        sync.Mutex
	endpoints map[string]endpointSlot
	genSeq    atomic.Uint64 // registry 级单调代际计数器(从 1 起;0 保留为"无")

	mutationHook EndpointMutationHook // 未注入时变更只影响新连接
}

// NewEndpointRegistry 构造。对照 Rust EndpointRegistry::new。
func NewEndpointRegistry() *EndpointRegistry {
	return &EndpointRegistry{endpoints: make(map[string]endpointSlot)}
}

// nextGen 分配全新代际号(单调递增,绝不复用)。原子自增保证并发唯一。
func (r *EndpointRegistry) nextGen() uint64 { return r.genSeq.Add(1) }

// setMutationHook 框架内部:注入变更回调(Server 装配,关闭旧代际会话)。
func (r *EndpointRegistry) setMutationHook(hook EndpointMutationHook) {
	r.mu.Lock()
	r.mutationHook = hook
	r.mu.Unlock()
}

// fireMutation 取出 hook 后放锁调用(慢 I/O 不占锁)。
func (r *EndpointRegistry) fireMutation(path string) {
	r.mu.Lock()
	hook := r.mutationHook
	r.mu.Unlock()
	if hook != nil {
		hook(path)
	}
}

// Register 注册;path 空或已存在则返回 error(不静默覆盖)。锁内原子判重+插入,分配全新代际。
// 对照 Rust register。
func (r *EndpointRegistry) Register(ep *Endpoint) error {
	if err := validateEndpointPath(ep.Path()); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.endpoints[ep.Path()]; exists {
		return fmt.Errorf("endpoint already registered: %s", ep.Path())
	}
	r.endpoints[ep.Path()] = endpointSlot{generation: r.nextGen(), endpoint: ep}
	return nil
}

// Replace 显式热替换。与 Register 同一套 path 校验;校验失败返回 error 且不动旧 endpoint。
// 成功后分配新 generation 并触发 mutation hook——Server 装配的 hook 向该 path 的旧代际会话发
// CLOSE 并注销。返回被替换的旧 endpoint(若有)。对照 Rust replace。
func (r *EndpointRegistry) Replace(ep *Endpoint) (*Endpoint, error) {
	if err := validateEndpointPath(ep.Path()); err != nil {
		return nil, err
	}
	r.mu.Lock()
	old := r.endpoints[ep.Path()].endpoint // 不存在时为 nil(零值 slot)
	r.endpoints[ep.Path()] = endpointSlot{generation: r.nextGen(), endpoint: ep}
	r.mu.Unlock()
	r.fireMutation(ep.Path())
	return old, nil
}

// Unregister 注销。成功后触发 mutation hook——Server 装配的 hook 主动关闭该 path 的所有会话
// (不再是"只挡新连接"的假下线;审查 R25 P1)。返回被注销的 endpoint(若有)。对照 Rust unregister。
func (r *EndpointRegistry) Unregister(path string) *Endpoint {
	r.mu.Lock()
	slot, ok := r.endpoints[path]
	if ok {
		delete(r.endpoints, path)
	}
	r.mu.Unlock()
	if ok {
		r.fireMutation(path)
		return slot.endpoint
	}
	return nil
}

// Get 取当前 endpoint。返回 (ep, ok)。对照 Rust get。
func (r *EndpointRegistry) Get(path string) (*Endpoint, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	slot, ok := r.endpoints[path]
	if !ok {
		return nil, false
	}
	return slot.endpoint, true
}

// slot 当前槽位快照 (generation, endpoint):鉴权时绑定到 Session 用(审查 R25 P1)。包级私有。
func (r *EndpointRegistry) slot(path string) (uint64, *Endpoint, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.endpoints[path]
	if !ok {
		return 0, nil, false
	}
	return s.generation, s.endpoint, true
}

// currentGeneration 当前代际(注册后复核 / EVENT 分派兜底用);未注册返回 (0,false)。包级私有。
func (r *EndpointRegistry) currentGeneration(path string) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.endpoints[path]
	if !ok {
		return 0, false
	}
	return s.generation, true
}

func (r *EndpointRegistry) Contains(path string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.endpoints[path]
	return ok
}
