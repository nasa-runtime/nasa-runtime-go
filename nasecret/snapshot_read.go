package nasecret

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sort"
)

// Copy 业务作用：从固定同代集合取得一个ID的独立材料副本，不暴露快照内部可写存储。
// 参数说明：
// - ctx：复制前后及交付边界的取消与期限，方法不分离同步复制或日志责任。
// - id：符合材料身份语法的确切ID，不执行来源读取或替代名称匹配。
// 返回：命中时返回归宿主管理和清除的副本及true；正常缺失返回nil、false、nil；销毁或失败不交付部分副本。
func (s *SecretSnapshot) Copy(ctx context.Context, id string) (result []byte, found bool, err error) {
	var owned []byte
	normal, delivered := false, false
	defer func() {
		if !normal || err != nil {
			erase(owned)
			owned = nil
		}
		defer func() {
			if !delivered {
				erase(owned)
			}
		}()
		observeSnapshotRead(err, normal, found)
		delivered = normal && err == nil
	}()
	if ctx == nil {
		normal = true
		return nil, false, secretError("", InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, false, err
	}
	if !validSecretID(id) {
		normal = true
		return nil, false, secretError("", InvalidID)
	}
	owned, found, err = s.copyEntry(id)
	if err != nil {
		normal = true
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, false, err
	}
	normal = true
	return owned, found, nil
}

// copyEntry 业务作用：把本代读取与整体销毁线性化，锁内只复制已受限的正文。
// 参数说明：
// - id：已验证的确切材料身份。
// 返回：命中时独立副本、缺失时false；nil、零值或已销毁状态返回Destroyed。
func (s *SecretSnapshot) copyEntry(id string) ([]byte, bool, error) {
	if s == nil || s.state == nil {
		return nil, false, secretError("", Destroyed)
	}
	state := s.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	if state.entries == nil {
		return nil, false, secretError("", Destroyed)
	}
	entry, found := state.entries[id]
	if !found {
		return nil, false, nil
	}
	return bytes.Clone(entry.data), true, nil
}

// IDs 业务作用：显式取得固定一代的有序身份目录，不输出材料或摘要。
// 参数说明：
// - ctx：索引取得前后和交付边界的取消与期限，不在存储锁内调用外部方法。
// 返回：按ASCII字节排序的独立列表；空集合返回空列表，已销毁或失败不交付部分目录。
func (s *SecretSnapshot) IDs(ctx context.Context) (result []string, err error) {
	normal := false
	defer func() {
		observeSnapshotRead(err, normal, true)
	}()
	if ctx == nil {
		normal = true
		return nil, secretError("", InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	index, err := s.captureIndex()
	if err != nil {
		normal = true
		return nil, err
	}
	defer clear(index)
	ids := make([]string, 0, len(index))
	for id := range index {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	normal = true
	return ids, nil
}

// captureIndex 业务作用：在一次短锁内复制固定代的身份与摘要，以便锁外比较而不长时间持有材料读取锁。
// 参数说明: 无。
// 返回：最多1024项的私有索引；已销毁拒绝，调用方不得公开摘要且须在使用后清除索引。
func (s *SecretSnapshot) captureIndex() (map[string][sha256.Size]byte, error) {
	if s == nil || s.state == nil {
		return nil, secretError("", Destroyed)
	}
	state := s.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	if state.entries == nil {
		return nil, secretError("", Destroyed)
	}
	result := make(map[string][sha256.Size]byte, len(state.entries))
	for id, entry := range state.entries {
		result[id] = entry.fingerprint
	}
	return result, nil
}

// ChangedIDs 业务作用：用私有SHA-256摘要判定新增、移除和正文变化，帮助使用者选择需要重新准备的材料。
// 参数说明：
// - ctx：索引取得前后、逐项比较和交付边界的取消与期限。
// - previous：要比较的另一份有效快照；代号可相等或倒退，比较本身不授予发布资格。
// 返回：按ASCII字节排序的变化ID列表，最多2048项；相同字节不因代号变化被列入，失败不交付部分列表。
func (s *SecretSnapshot) ChangedIDs(ctx context.Context, previous *SecretSnapshot) (result []string, err error) {
	normal := false
	defer func() {
		observeSnapshotPhase(2, err, normal && err == nil)
	}()
	if ctx == nil {
		normal = true
		return nil, secretError("", InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	current, err := s.captureIndex()
	if err != nil {
		normal = true
		return nil, err
	}
	defer clear(current)
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	// 分别捕获索引后立即解除各自读锁，避免两代交叉等待销毁时形成锁依赖环。
	old, err := previous.captureIndex()
	if err != nil {
		normal = true
		return nil, err
	}
	defer clear(old)
	changed := make([]string, 0)
	for id, fingerprint := range current {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		if before, exists := old[id]; !exists || before != fingerprint {
			changed = append(changed, id)
		}
	}
	for id := range old {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		if _, exists := current[id]; !exists {
			changed = append(changed, id)
		}
	}
	sort.Strings(changed)
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	normal = true
	return changed, nil
}
