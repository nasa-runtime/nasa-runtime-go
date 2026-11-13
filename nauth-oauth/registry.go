package oauth

import (
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
)

var ErrKeyGenerationExhausted = errors.New("oauth: key generation exhausted")

// KeyRegistry 在完整候选受检后原子发布公钥与代次，失败保留原last-good。
type KeyRegistry struct {
	state *keyRegistryState
}

type keyRegistryState struct {
	mu      sync.Mutex
	current atomic.Pointer[keyFrame]
}

type keyFrame struct {
	keys       *keySetState
	generation uint64
}

// KeySnapshot 固定同一受信公钥集合与代次，不随随后轮换改绑。
type KeySnapshot struct {
	state *keyFrame
}

// NewKeyRegistry 业务作用：以完整受检初始集合建立独立last-good域，公钥与代次作为一个不可变帧发布。
// 参数说明：
// - initial：已确认来源并通过NewKeySet校验的原集合，nil或零值拒绝。
// 返回：初始代次为1的独立登记域；不拉取远程材料、不创建刷新循环或全局状态。
func NewKeyRegistry(initial *KeySet) (*KeyRegistry, error) {
	if initial == nil || initial.state == nil {
		return nil, ErrKeySetInvalid
	}
	state := &keyRegistryState{}
	state.current.Store(&keyFrame{
		keys:       initial.state,
		generation: 1,
	})
	return &KeyRegistry{state: state}, nil
}

// Rotate 业务作用：在原登记域中发布完整受检候选，失败不能清空last-good或消耗代次。
// 参数说明：
// - candidate：完整构造成功的原KeySet；解析失败由宿主保留错误并停止本次发布，不接受部分集合。
// 返回：成功后的正代次；失效候选、登记域或代次耗尽均保留原完整帧，不重试或自动取得来源信任。
func (r *KeyRegistry) Rotate(candidate *KeySet) (uint64, error) {
	if r == nil || r.state == nil || candidate == nil || candidate.state == nil {
		return 0, ErrKeySetInvalid
	}
	registry, keys := r.state, candidate.state
	registry.mu.Lock()
	defer registry.mu.Unlock()
	current := registry.current.Load()
	if current == nil {
		return 0, ErrKeySetInvalid
	}
	// 代次是本地公钥帧身份，不能回绕到旧值后继续声称是新信任材料。
	if current.generation == ^uint64(0) {
		return 0, ErrKeyGenerationExhausted
	}
	frame := &keyFrame{
		keys:       keys,
		generation: current.generation + 1,
	}
	// 公钥与其代次先构成不可变整体，再一次交换；读者不能从两个独立读取拼接验签材料。
	registry.current.Store(frame)
	return frame.generation, nil
}

// Snapshot 业务作用：一次固定当前完整公钥帧，供同一验证过程持续使用原集合和代次。
// 参数说明: 无。
// 返回：原完整视图；失效登记域拒绝，不使用空集合或独立代次替代。
func (r *KeyRegistry) Snapshot() (*KeySnapshot, error) {
	if r == nil || r.state == nil {
		return nil, ErrKeySetInvalid
	}
	frame := r.state.current.Load()
	if frame == nil {
		return nil, ErrKeySetInvalid
	}
	return &KeySnapshot{state: frame}, nil
}

// Generation 业务作用：标识该原快照持有的公钥帧，不读取登记表的新状态。
// 参数说明: 无。
// 返回：原正代次，nil或零值快照返回0；本地计数不是外部fencing或访问授权令牌。
func (s *KeySnapshot) Generation() uint64 {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.generation
}

// KeySet 业务作用：交付该快照原公钥集合的独立只读句柄，不暴露可变RSA材料。
// 参数说明: 无。
// 返回：原集合句柄；公开句柄重赋不改写本快照，失效视图拒绝。
func (s *KeySnapshot) KeySet() (*KeySet, error) {
	if s == nil || s.state == nil {
		return nil, ErrKeySetInvalid
	}
	return &KeySet{state: s.state.keys}, nil
}

// Verifier 业务作用：将本次原公钥帧与显式策略固定为静态校验器，后续轮换不改变其验签资格。
// 参数说明：
// - policy：明确issuer、audience、单项RS256及秒级容差。
// 返回：验签结果保留本快照原代次；失效快照或策略拒绝，不从当前登记表补材料。
func (s *KeySnapshot) Verifier(policy TokenPolicy) (*Verifier, error) {
	keys, err := s.KeySet()
	if err != nil {
		return nil, err
	}
	verifier, err := NewVerifier(keys, policy)
	if err != nil {
		return nil, err
	}
	verifier.state.generation = s.state.generation
	return verifier, nil
}

// NewRegistryVerifier 业务作用：固定原登记域和访问策略，每次验证入口只取得一个当前完整公钥帧。
// 参数说明：
// - registry：原KeyRegistry，不按名称重新绑定同名新域。
// - policy：构造期间固定的明确访问策略。
// 返回：跟随原域成功轮换的校验器；单次调用始终使用同一帧，失效来源或策略拒绝。
func NewRegistryVerifier(registry *KeyRegistry, policy TokenPolicy) (*Verifier, error) {
	if registry == nil || registry.state == nil {
		return nil, ErrKeySetInvalid
	}
	state := registry.state
	view, err := (&KeyRegistry{state: state}).Snapshot()
	if err != nil {
		return nil, err
	}
	verifier, err := view.Verifier(policy)
	if err != nil {
		return nil, err
	}
	verifier.state.registry = state
	return verifier, nil
}

// String 业务作用：默认格式化不展开公钥目录或信任材料。
// 参数说明: 无。
// 返回：固定类型摘要，不读取当前登记表。
func (r KeyRegistry) String() string {
	return "oauth.KeyRegistry"
}

// GoString 业务作用：详细格式化同样保持公钥目录私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r KeyRegistry) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不遍历公钥、kid或当前代次材料。
// 参数说明: 无。
// 返回：固定摘要，不执行轮换或IO。
func (r KeyRegistry) LogValue() slog.Value {
	return slog.StringValue(r.String())
}

// String 业务作用：默认格式化不展开原公钥快照。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s KeySnapshot) String() string {
	return "oauth.KeySnapshot"
}

// GoString 业务作用：详细格式化同样保留原信任帧私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s KeySnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构化日志不遍历原kid、公钥或代次材料。
// 参数说明: 无。
// 返回：固定摘要，不读取后来发布的材料。
func (s KeySnapshot) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
