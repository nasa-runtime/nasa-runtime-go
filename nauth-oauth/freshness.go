package oauth

import (
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrFreshKeyRegistryInvalid = errors.New("oauth: invalid fresh key registry")
	ErrFreshKeyPolicyInvalid   = errors.New("oauth: invalid key freshness policy")
	ErrFreshKeysStale          = errors.New("oauth: key freshness evidence expired")
	ErrFreshKeysStopped        = errors.New("oauth: key trust admission stopped")
	ErrKeySourceMismatch       = errors.New("oauth: key receipt belongs to another source")
	ErrKeyReceiptNotNewer      = errors.New("oauth: key receipt is not newer")
)

// FreshKeyRegistry 将同一固定来源的公钥、代次与原取得证据一起发布，不以观测状态替代实际验签门禁。
type FreshKeyRegistry struct {
	state *freshKeyRegistryState
}

type freshKeyRegistryState struct {
	mu      sync.Mutex
	source  *remoteKeySourceState
	maxAge  time.Duration
	current atomic.Pointer[freshKeyFrame]
}

type freshKeyFrame struct {
	keys       *keySetState
	generation uint64
	observedAt time.Time
	expiresAt  time.Time
	stopped    bool
}

// KeyFreshnessSnapshot 仅交付同帧来源编号、时间与门禁观察，不交付可绕过新鲜度的静态公钥视图。
type KeyFreshnessSnapshot struct {
	SourceOwnerID uint64
	Generation    uint64
	ObservedAt    time.Time
	ExpiresAt     time.Time
	Fresh         bool
	Stopped       bool
}

// NewFreshKeyRegistry 业务作用：绑定首份原生完整响应的原来源与单调取得证据，建立独立有期信任域。
// 参数说明：
// - initial：同一进程RemoteKeySource.Fetch交付的完整原结果，不能用外部时间或普通KeySet代替。
// - maxAge：从原正文取得时刻计算的正新鲜度上限，最多MaxRemoteTimeout，不从构造或交付时刻续期。
// 返回：初始代次1；证据缺失、未来或已过期拒绝。没有网络、日志、刷新循环或来源关闭权。
func NewFreshKeyRegistry(initial *FetchedKeys, maxAge time.Duration) (*FreshKeyRegistry, error) {
	if maxAge <= 0 || maxAge > MaxRemoteTimeout {
		return nil, ErrFreshKeyPolicyInvalid
	}
	if initial == nil || initial.state == nil || initial.state.keys == nil || initial.state.source == nil {
		return nil, ErrFetchedKeysInvalid
	}
	receipt := initial.state
	frame := &freshKeyFrame{
		keys:       receipt.keys,
		generation: 1,
		observedAt: receipt.observedAt,
		expiresAt:  receipt.observedAt.Add(maxAge),
	}
	if err := frame.check(time.Now()); err != nil {
		return nil, err
	}
	state := &freshKeyRegistryState{
		source: receipt.source,
		maxAge: maxAge,
	}
	state.current.Store(frame)
	return &FreshKeyRegistry{state: state}, nil
}

// Rotate 业务作用：只发布原固定来源更新且仍新鲜的完整响应，失败保留last-good及原期限。
// 参数说明：
// - candidate：同一原RemoteKeySource实际取得的后续完整响应；重复或逆序取得证据不能代表新刷新。
// 返回：成功代次；来源不符、过期、重放、停止或计数耗尽不改变公钥、代次或期限，不自动发起取钥。
func (r *FreshKeyRegistry) Rotate(candidate *FetchedKeys) (uint64, error) {
	if r == nil || r.state == nil {
		return 0, ErrFreshKeyRegistryInvalid
	}
	state := r.state
	if candidate == nil || candidate.state == nil || candidate.state.keys == nil || candidate.state.source == nil {
		return 0, ErrFetchedKeysInvalid
	}
	receipt := candidate.state
	// 来自另一来源的结构合法公钥也不能替代原信任域，禁止按相同URL或名称借用新owner。
	if receipt.source != state.source {
		return 0, ErrKeySourceMismatch
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	current := state.current.Load()
	if current == nil {
		return 0, ErrFreshKeyRegistryInvalid
	}
	if current.stopped {
		return 0, ErrFreshKeysStopped
	}
	if !receipt.observedAt.After(current.observedAt) {
		return 0, ErrKeyReceiptNotNewer
	}
	if current.generation == ^uint64(0) {
		return 0, ErrKeyGenerationExhausted
	}
	frame := &freshKeyFrame{
		keys:       receipt.keys,
		generation: current.generation + 1,
		observedAt: receipt.observedAt,
		expiresAt:  receipt.observedAt.Add(state.maxAge),
	}
	if err := frame.check(time.Now()); err != nil {
		return 0, err
	}
	// 材料与原取得证据构成同一不可变帧后才发布，不能用新时间为旧公钥独立续长资格。
	state.current.Store(frame)
	return frame.generation, nil
}

// Verifier 业务作用：固定原有期信任域和token策略，使每次真实验证复验当前公钥证据与停止门禁。
// 参数说明：
// - policy：原issuer、audience、单项RS256及秒级容差；其业务时钟不延长公钥单调期限。
// 返回：只跟随原域的校验器；当前证据失效时拒绝构造，不交付静态公钥逃生视图。
func (r *FreshKeyRegistry) Verifier(policy TokenPolicy) (*Verifier, error) {
	if r == nil || r.state == nil {
		return nil, ErrFreshKeyRegistryInvalid
	}
	state := r.state
	frame, err := state.acquire()
	if err != nil {
		return nil, err
	}
	verifier, err := NewVerifier(&KeySet{state: frame.keys}, policy)
	if err != nil {
		return nil, err
	}
	verifier.state.fresh = state
	return verifier, nil
}

// StopAdmission 业务作用：无IO地永久停止原信任域的新验证与轮换，供来源owner先关门再排干网络。
// 参数说明: 无。
// 返回：同帧发布停止事实且不推进公钥代次；不撤回此前已交付VerifiedToken，不关闭原来源或全局日志。
func (r *FreshKeyRegistry) StopAdmission() {
	if r == nil || r.state == nil {
		return
	}
	state := r.state
	state.mu.Lock()
	defer state.mu.Unlock()
	current := state.current.Load()
	if current == nil || current.stopped {
		return
	}
	// 先发布不可逆停止事实，随后外层owner才能执行网络排干或关闭观测，旧校验器不能被重新启用。
	stopped := *current
	stopped.stopped = true
	state.current.Store(&stopped)
}

// Snapshot 业务作用：用同一公钥帧观察新鲜度与停止状态，避免不同代次的时间和材料拼接。
// 参数说明: 无。
// 返回：当前只读观察，不能代替后续验证或业务准入；失效登记域拒绝。
func (r *FreshKeyRegistry) Snapshot() (KeyFreshnessSnapshot, error) {
	if r == nil || r.state == nil {
		return KeyFreshnessSnapshot{}, ErrFreshKeyRegistryInvalid
	}
	state := r.state
	frame := state.current.Load()
	if frame == nil {
		return KeyFreshnessSnapshot{}, ErrFreshKeyRegistryInvalid
	}
	return KeyFreshnessSnapshot{
		SourceOwnerID: state.source.id,
		Generation:    frame.generation,
		ObservedAt:    frame.observedAt,
		ExpiresAt:     frame.expiresAt,
		Fresh:         frame.check(time.Now()) == nil,
		Stopped:       frame.stopped,
	}, nil
}

// check 业务作用：按组件真实单调时刻核对原取得证据，期限相等已失效，未来或空证据不能授权。
// 参数说明：
// - now：组件内部取得的真实当前时刻，不使用token验证调用方提供的业务时钟。
// 返回：仍新鲜且未停止才nil；此检查不读取新帧、不延长原期限。
func (f *freshKeyFrame) check(now time.Time) error {
	if f == nil || f.keys == nil || f.generation == 0 {
		return ErrFreshKeyRegistryInvalid
	}
	if f.stopped {
		return ErrFreshKeysStopped
	}
	if f.observedAt.IsZero() || now.Before(f.observedAt) || !now.Before(f.expiresAt) {
		return ErrFreshKeysStale
	}
	return nil
}

// acquire 业务作用：在真实验证入口一次取得原材料、代次与取得期限，失效来源不能回退旧静态材料。
// 参数说明: 无。
// 返回：当前同帧资格；任何失效只交付固定错误，不调用网络。
func (s *freshKeyRegistryState) acquire() (*freshKeyFrame, error) {
	frame := s.current.Load()
	if err := frame.check(time.Now()); err != nil {
		return nil, err
	}
	return frame, nil
}

// recheck 业务作用：在签名和claims验证完成后、主体交付之前复验原帧期限与当前不可逆停止权威。
// 参数说明：
// - frame：本次真实验签使用的原完整帧，不从后续轮换补换材料或延长期限。
// 返回：原证据仍新鲜且原域未停止才nil；后来成功轮换不会改变本次代次，停止不允许静态回退。
func (s *freshKeyRegistryState) recheck(frame *freshKeyFrame) error {
	current := s.current.Load()
	if current == nil {
		return ErrFreshKeyRegistryInvalid
	}
	if current.stopped {
		return ErrFreshKeysStopped
	}
	return frame.check(time.Now())
}

// String 业务作用：默认格式化不展开来源、kid、取得时刻或私有信任状态。
// 参数说明: 无。
// 返回：固定类型摘要，不执行验证或网络。
func (r FreshKeyRegistry) String() string {
	return "oauth.FreshKeyRegistry"
}

// GoString 业务作用：详细格式化同样保持有期信任域私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r FreshKeyRegistry) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不隐式读取或展开原公钥证据。
// 参数说明: 无。
// 返回：固定摘要，当前观察须显式读取Snapshot。
func (r FreshKeyRegistry) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
