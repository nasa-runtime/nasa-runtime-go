package naweb

import (
	"crypto/sha256"
	"sync/atomic"
	"time"
)

const maxLegacyCryptoTrackedKeys = 4096

type legacyCryptoKeyIdentity [sha256.Size]byte

type legacyCryptoSnapshot struct {
	generation uint64
	protocol   LegacyCryptoProtocol
}

type legacyCryptoKeyRecord struct {
	used    *atomic.Uint64
	maximum uint64
	retired bool
}

// ReplaceProtocol 在原 AES 运行时原子发布新密钥候选。
//
// 业务作用：保持路由、内存预算、历史额度和已开始请求的原密钥，允许新请求使用轮换后的快照。
// 参数说明:
//   - generation：必须严格大于当前发布代次。
//   - protocol：包含当前及可选历史候选的完整 AES 协议，使用原资源限制。
//   - retired：显式永久退役的已登记 AES 密钥，可为空。
//
// 返回：整个候选有效时发布；失败保留原快照、额度和退役记录。
func (runtime *LegacyAESRuntime) ReplaceProtocol(generation uint64, protocol *LegacyAESProtocol, retired ...*LegacyAESKey) error {
	if runtime == nil || runtime.state == nil || len(retired) > maxLegacyCryptoTrackedKeys {
		return ErrLegacyCryptoConfig
	}
	keys := make([]*legacyCryptoKeyState, len(retired))
	for index, key := range retired {
		if key == nil {
			return ErrLegacyCryptoConfig
		}
		keys[index] = key.state
	}
	return runtime.state.replaceProtocol(generation, protocol, keys)
}

// ReplaceProtocol 在原 RSA 或 RSA_AES 运行时原子发布新密钥候选。
//
// 业务作用：在双重启用门禁内轮换同一算法的候选，继承密钥额度与原请求快照。
// 参数说明:
//   - generation：必须严格大于当前发布代次。
//   - protocol：由原算法和已获准私钥构造的完整候选，使用原资源限制。
//   - retired：显式永久退役的已登记同算法密钥，可为空。
//
// 返回：有效时发布整组候选；算法改变、证据不完整或额度冲突时保留原快照。
func (runtime *LegacyRSARuntime) ReplaceProtocol(generation uint64, protocol *LegacyCryptoProtocol, retired ...*LegacyRSAKey) error {
	if runtime == nil || runtime.state == nil || len(retired) > maxLegacyCryptoTrackedKeys {
		return ErrLegacyCryptoConfig
	}
	keys := make([]*legacyCryptoKeyState, len(retired))
	for index, key := range retired {
		if key == nil {
			return ErrLegacyCryptoConfig
		}
		keys[index] = key.state
	}
	return runtime.state.replaceProtocol(generation, protocol, keys)
}

// identity 为没有 kid 的历史密钥建立运行时内部身份。
//
// 业务作用：重新配置同一材料时可继承累计次数，不在历史账中保留原密钥。
// 参数说明: 无。
// 返回：由规范密钥材料计算的固定指纹，仅供本运行时选择原账。
func (key *legacyCryptoKeyState) identity() legacyCryptoKeyIdentity {
	return sha256.Sum256([]byte(key.material))
}

// replaceProtocol 验证并一次性发布原历史密码运行时的两个候选。
//
// 业务作用：使同一材料在轮换前后共用累计次数。显式退役的材料在本运行时不能重新启用。
// 参数说明:
//   - generation：候选快照的严格递增代次。
//   - protocol：准备发布的完整协议和其原资源合同。
//   - retired：由宿主在同一配置中显式封存的原历史密钥。
//
// 返回：有效候选与账本同时发布；任一历史或资源条件不符时保持原状态。
func (state *legacyCryptoRuntimeState) replaceProtocol(generation uint64, protocol *LegacyCryptoProtocol, retired []*legacyCryptoKeyState) error {
	if protocol == nil || protocol.active == nil {
		return ErrLegacyCryptoConfig
	}
	state.keyMu.Lock()
	defer state.keyMu.Unlock()
	current := state.snapshot.Load()
	if generation <= current.generation || protocol.active.algorithm != current.protocol.active.algorithm || protocol.limits != current.protocol.limits {
		// 在同一发布锁内复验代次及原合同，迟到配置不能覆盖已经对新请求开放的快照。
		return ErrLegacyCryptoConfig
	}
	var identities [2]legacyCryptoKeyIdentity
	var records [2]legacyCryptoKeyRecord
	var bound [2]*legacyCryptoKeyState
	additions := 0
	for index, key := range [...]*legacyCryptoKeyState{protocol.active, protocol.previous} {
		if key == nil {
			continue
		}
		identity := key.identity()
		record, known := state.keyHistory[identity]
		if !known {
			additions++
			record.used = key.used
		} else if record.retired || key.maxInvocations < record.maximum || (record.used != key.used && key.used.Load() != 0) {
			// 退役材料、降低上限或已有独立消费的同材料计数不能替代原账。
			return ErrLegacyCryptoConfig
		}
		if record.used.Load() >= key.maxInvocations {
			return ErrLegacyCryptoConfig
		}
		next := *key
		next.used = record.used
		record.maximum = key.maxInvocations
		identities[index], records[index], bound[index] = identity, record, &next
	}
	if additions > maxLegacyCryptoTrackedKeys-len(state.keyHistory) || !bound[0].availableAt(time.Now()) {
		return ErrLegacyCryptoConfig
	}
	retiredIDs := make(map[legacyCryptoKeyIdentity]struct{}, len(retired))
	for _, old := range retired {
		if old == nil || old.algorithm != current.protocol.active.algorithm {
			return ErrLegacyCryptoConfig
		}
		identity := old.identity()
		_, known := state.keyHistory[identity]
		_, duplicate := retiredIDs[identity]
		if !known || duplicate || identity == identities[0] || (bound[1] != nil && identity == identities[1]) {
			// 只退役同一运行时已经登记、且本次不再服务的密钥，整个配置不能发布自相矛盾的权限。
			return ErrLegacyCryptoConfig
		}
		retiredIDs[identity] = struct{}{}
	}
	// 所有候选和退役请求有效后才提交原账并发布快照。旧请求仍持有原密钥和共享额度。
	for identity := range retiredIDs {
		record := state.keyHistory[identity]
		record.retired = true
		state.keyHistory[identity] = record
	}
	for index, key := range bound {
		if key != nil {
			state.keyHistory[identities[index]] = records[index]
		}
	}
	state.snapshot.Store(&legacyCryptoSnapshot{
		generation: generation,
		protocol: LegacyCryptoProtocol{
			active:   bound[0],
			previous: bound[1],
			limits:   current.protocol.limits,
		},
	})
	return nil
}
