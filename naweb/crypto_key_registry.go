package naweb

import (
	"crypto/sha256"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"nasa/ncrypto"
)

const (
	maxModernCryptoKeyHistory = 4096
	maxModernCryptoRingKeys   = 16
	maxModernCryptoKeyUses    = 1 << 32
)

var (
	ErrModernCryptoKey            = errors.New("naweb: crypto key unavailable")
	ErrModernCryptoAuthentication = errors.New("naweb: encrypted request authentication failed")
)

// ModernCryptoKeyState 声明主密钥在轮换期间的用途。
type ModernCryptoKeyState uint8

const (
	ModernCryptoKeyActive ModernCryptoKeyState = iota + 1
	ModernCryptoKeyDecryptOnly
	ModernCryptoKeyRetired
)

// ModernCryptoKeyMaterial 持有从宿主秘密来源复制的主密钥，日志与 JSON 只见到公开表示。
type ModernCryptoKeyMaterial struct {
	master [ncrypto.WebAEADMasterKeyLen]byte
	valid  bool
}

// ModernCryptoKeyConfig 描述同一密钥环中的一条轮换记录，零时间表示该侧无生效界限。
type ModernCryptoKeyConfig struct {
	KeyID          string
	State          ModernCryptoKeyState
	Material       ModernCryptoKeyMaterial
	NotBefore      time.Time
	NotAfter       time.Time
	MaxInvocations uint64
}

// ModernCryptoRingConfig 声明同一受信租户与静态路由密钥域中的有限密钥集合。
type ModernCryptoRingConfig struct {
	TenantScope string
	KeyScope    string
	Keys        []ModernCryptoKeyConfig
}

// ModernCryptoKeyRegistry 共享不可变的密钥环视图与跨轮换累计的使用权威。
type ModernCryptoKeyRegistry struct {
	state *modernCryptoKeyRegistryState
}

type modernCryptoKeyRegistryState struct {
	mu       sync.Mutex
	snapshot atomic.Pointer[modernCryptoKeySnapshot]
	history  map[modernCryptoKeyIdentity]*modernCryptoKeyHistory
}

type modernCryptoRingID struct {
	tenant string
	scope  string
}

type modernCryptoKeyIdentity struct {
	ring modernCryptoRingID
	kid  string
}

type modernCryptoKeySnapshot struct {
	rings map[modernCryptoRingID]modernCryptoKeyRing
}

type modernCryptoKeyRing struct {
	active *modernCryptoKeyEntry
	keys   map[string]*modernCryptoKeyEntry
}

type modernCryptoKeyHistory struct {
	fingerprint [sha256.Size]byte
	maxUses     uint64
	used        atomic.Uint64
	retired     bool
}

type modernCryptoKeyEntry struct {
	config  ModernCryptoKeyConfig
	history *modernCryptoKeyHistory
}

// NewModernCryptoKeyMaterial 业务作用：冻结来自宿主秘密源的 32 字节高熵密钥。
// 参数说明：
// - master：原始密钥字节，调用方仍负责清理自身的来源缓冲区。
// 返回：独立密钥材料；长度不匹配时返回配置错误。
func NewModernCryptoKeyMaterial(master []byte) (ModernCryptoKeyMaterial, error) {
	if len(master) != ncrypto.WebAEADMasterKeyLen {
		return ModernCryptoKeyMaterial{}, ErrModernCryptoConfig
	}
	return ModernCryptoKeyMaterial{
		master: [ncrypto.WebAEADMasterKeyLen]byte(master),
		valid:  true,
	}, nil
}

// String 业务作用：用固定名称表示主密钥容器，避免错误诊断展开原始字节。
// 参数说明: 无。
// 返回：无配置字段的固定文本。
func (ModernCryptoKeyMaterial) String() string {
	return "naweb.ModernCryptoKeyMaterial"
}

// GoString 业务作用：保护使用 Go 源码格式输出的密钥材料。
// 参数说明: 无。
// 返回：与普通格式一致的固定文本。
func (material ModernCryptoKeyMaterial) GoString() string {
	return material.String()
}

// LogValue 业务作用：禁止结构化日志读取密钥容器内部字段。
// 参数说明: 无。
// 返回：固定类型名的结构化日志值。
func (material ModernCryptoKeyMaterial) LogValue() slog.Value {
	return slog.StringValue(material.String())
}

// NewModernCryptoKeyRegistry 业务作用：建立独立密钥使用权威，完整验证后才提供首代密钥环。
// 参数说明：
// - rings：所有租户和密钥域的完整初始环，每环恰有一个 active。
// 返回：可供同一应用全部相关路由共享的注册表，任一环非法时不交付部分结果。
func NewModernCryptoKeyRegistry(rings []ModernCryptoRingConfig) (*ModernCryptoKeyRegistry, error) {
	registry := &ModernCryptoKeyRegistry{
		state: &modernCryptoKeyRegistryState{
			history: make(map[modernCryptoKeyIdentity]*modernCryptoKeyHistory),
		},
	}
	if err := registry.Replace(rings); err != nil {
		return nil, err
	}
	return registry, nil
}

// Replace 业务作用：整批轮换密钥环，同时继承同一租户、密钥域和 kid 的已用配额及永久退役。
// 参数说明：
// - rings：候选完整配置。省略的环对新请求不可用，已登记的身份仍保留历史。
// 返回：全部环通过后原子发布。失败保留原视图、额度和退役记录。
func (registry *ModernCryptoKeyRegistry) Replace(rings []ModernCryptoRingConfig) error {
	if registry == nil || registry.state == nil || len(rings) == 0 || len(rings) > maxModernCryptoKeyHistory {
		return ErrModernCryptoConfig
	}
	state := registry.state
	state.mu.Lock()
	defer state.mu.Unlock()
	candidate := &modernCryptoKeySnapshot{
		rings: make(map[modernCryptoRingID]modernCryptoKeyRing, len(rings)),
	}
	newRecords := 0
	for _, configured := range rings {
		id := modernCryptoRingID{
			tenant: configured.TenantScope,
			scope:  configured.KeyScope,
		}
		if !validModernCryptoScope(id.tenant) || !validModernCryptoScope(id.scope) || len(configured.Keys) == 0 || len(configured.Keys) > maxModernCryptoRingKeys {
			return ErrModernCryptoConfig
		}
		if _, exists := candidate.rings[id]; exists {
			return ErrModernCryptoConfig
		}
		ring := modernCryptoKeyRing{
			keys: make(map[string]*modernCryptoKeyEntry, len(configured.Keys)),
		}
		for _, spec := range configured.Keys {
			if !spec.valid() || ring.keys[spec.KeyID] != nil {
				return ErrModernCryptoConfig
			}
			identity := modernCryptoKeyIdentity{
				ring: id,
				kid:  spec.KeyID,
			}
			history := state.history[identity]
			if history == nil {
				newRecords++
				if newRecords > maxModernCryptoKeyHistory-len(state.history) {
					return ErrModernCryptoConfig
				}
				history = &modernCryptoKeyHistory{
					fingerprint: sha256.Sum256(spec.Material.master[:]),
				}
			} else if spec.State != ModernCryptoKeyRetired {
				// 一个公开 kid 的材料和已使用额度不能因热更新、移除或重新登记而改写。
				if history.retired || history.fingerprint != sha256.Sum256(spec.Material.master[:]) || spec.MaxInvocations < history.maxUses || history.used.Load() >= spec.MaxInvocations {
					return ErrModernCryptoConfig
				}
			}
			entry := &modernCryptoKeyEntry{
				config:  spec,
				history: history,
			}
			ring.keys[spec.KeyID] = entry
			if spec.State == ModernCryptoKeyActive {
				if ring.active != nil {
					return ErrModernCryptoConfig
				}
				ring.active = entry
			}
		}
		if ring.active == nil {
			return ErrModernCryptoConfig
		}
		candidate.rings[id] = ring
	}
	// 先验证所有候选环，再登记共享次数和永久退役，最后一次性发布可接收新请求的视图。
	for ringID, ring := range candidate.rings {
		for kid, entry := range ring.keys {
			identity := modernCryptoKeyIdentity{
				ring: ringID,
				kid:  kid,
			}
			history := entry.history
			state.history[identity] = history
			if entry.config.State == ModernCryptoKeyRetired {
				history.retired = true
			} else {
				history.maxUses = entry.config.MaxInvocations
			}
		}
	}
	state.snapshot.Store(candidate)
	return nil
}

// valid 业务作用：核对公开 kid、轮换状态、密钥有效期和单进程累计使用上限。
// 参数说明: 无。
// 返回：材料和配额符合状态要求时为 true；退役项只需合法元数据且没有材料。
func (spec ModernCryptoKeyConfig) valid() bool {
	if !validModernCryptoKeyID(spec.KeyID) || (!spec.NotBefore.IsZero() && !spec.NotAfter.IsZero() && !spec.NotBefore.Before(spec.NotAfter)) {
		return false
	}
	switch spec.State {
	case ModernCryptoKeyActive, ModernCryptoKeyDecryptOnly:
		return spec.Material.valid && spec.MaxInvocations > 0 && spec.MaxInvocations <= maxModernCryptoKeyUses
	case ModernCryptoKeyRetired:
		return !spec.Material.valid
	default:
		return false
	}
}

// usableAt 业务作用：检查原快照密钥能否用于请求解密或同一请求的响应。
// 参数说明：
// - at：本次密码操作固定的时间。
// 返回：仅 active 或 decrypt-only 且处于闭区间有效期时为 true。
func (entry *modernCryptoKeyEntry) usableAt(at time.Time) bool {
	if entry == nil || at.IsZero() || entry.config.State == ModernCryptoKeyRetired {
		return false
	}
	configuration := entry.config
	return (configuration.NotBefore.IsZero() || !at.Before(configuration.NotBefore)) &&
		(configuration.NotAfter.IsZero() || !at.After(configuration.NotAfter))
}

// consume 业务作用：以共享计数器为本次实际密码操作消耗一次原密钥额度。
// 参数说明：
// - at：进入该密码操作之前取得的固定执行时刻。
// 返回：权限和额度成功取得时为 true；所有异常及耗尽均拒绝，不退还已消费次数。
func (entry *modernCryptoKeyEntry) consume(at time.Time) bool {
	if !entry.usableAt(at) {
		return false
	}
	// 新旧快照共享同一计数器，轮换与并发都无法恢复已经消耗的密钥权限。
	for {
		previous := entry.history.used.Load()
		if previous >= entry.config.MaxInvocations {
			return false
		}
		if entry.history.used.CompareAndSwap(previous, previous+1) {
			return true
		}
	}
}
