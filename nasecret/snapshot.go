package nasecret

import (
	"context"
	"crypto/sha256"
	"strings"
	"sync"
)

const (
	// MaxSnapshotEntries 限制一代材料的身份数量，防止目录随任意业务键增长。
	MaxSnapshotEntries = 1024
	// MaxSnapshotBytes 是一代独立材料正文的累计硬上限，单位字节。
	MaxSnapshotBytes = 64 << 20
)

// SnapshotOptions 在构造时限制一代目录和正文成本，不限制宿主随后持有的副本总量。
type SnapshotOptions struct {
	// Entries 为0时采用1024；显式值必须在1至1024之间。
	Entries int
	// Bytes 为0时采用16MiB；显式值必须在1至64MiB之间，按每个ID的材料长度累计。
	Bytes int
}

// SnapshotEntry 把已经解析的材料关联到本代唯一ID，构造期间保持声明稳定。
type SnapshotEntry struct {
	// ID 沿用DecodeOptions的有界ASCII身份规则，不隐含来源访问权。
	ID string
	// Material 只借用于取得独立副本；构造不取得原容器的销毁权。
	Material *SecretBytes
}

// SecretSnapshot 保存同一代的独立材料集合，构造之后正文不可修改，只能整体销毁。
// 复制句柄共享该集合的销毁资格；宿主负责在真实使用者结束之后安排Destroy。
type SecretSnapshot struct {
	state *secretSnapshotState
}

type snapshotMaterial struct {
	data        []byte
	fingerprint [sha256.Size]byte
}

type secretSnapshotState struct {
	mu         sync.RWMutex
	generation uint64
	entries    map[string]snapshotMaterial
	bytes      int
}

// SnapshotState 描述当前代号、私有存储量和读取资格，不包含身份列表、材料或摘要。
type SnapshotState struct {
	// Generation 是宿主显式提供的正代号；销毁后仍保留，nil或零值为0。
	Generation uint64
	// Entries 是当前仍保留的材料条目数，空集合合法，销毁后为0。
	Entries int
	// Bytes 是仍由本快照独立拥有的正文累计长度，销毁后为0。
	Bytes int
	// Destroyed 仅表示快照存储已经清除，不代表已交付副本或其它调用都已结束。
	Destroyed bool
}

// NewSnapshot 业务作用：完整校验一代声明并复制所有材料，任一拒绝都不交付部分快照。
// 参数说明：
// - ctx：每项声明、复制及交付边界的取消与期限，不抢占同步复制、摘要计算或日志。
// - generation：宿主分配的正代号；本构造器不负责跨快照递增、授权或发布。
// - entries：最多1024项有序声明，ID不得重复；整个调用期间保持切片与声明稳定。
// - options：一代目录与累计正文额度，零字段采用明确默认值。
// 返回：成功交付独立材料集合，输入容器仍归宿主；失败或异常清除所有已复制正文，不修改输入或已有快照。
func NewSnapshot(ctx context.Context, generation uint64, entries []SnapshotEntry, options SnapshotOptions) (result *SecretSnapshot, err error) {
	var state *secretSnapshotState
	normal, delivered := false, false
	defer func() {
		if !normal || err != nil {
			state.destroy()
		}
		defer func() {
			if !delivered {
				state.destroy()
			}
		}()
		observeSnapshotBuild(result, err, normal)
		delivered = normal && err == nil && result != nil
	}()
	if ctx == nil {
		normal = true
		return nil, secretError("", InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	if generation == 0 {
		normal = true
		return nil, secretError("", InvalidGeneration)
	}
	options, err = normalizeSnapshotOptions(options)
	if err != nil {
		normal = true
		return nil, err
	}
	if len(entries) > options.Entries {
		normal = true
		return nil, secretError("", SnapshotLimit)
	}
	ids := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		if !validSecretID(entry.ID) {
			normal = true
			return nil, secretError("", InvalidID)
		}
		if _, exists := ids[entry.ID]; exists {
			normal = true
			return nil, secretError(entry.ID, DuplicateID)
		}
		ids[entry.ID] = struct{}{}
	}
	state = &secretSnapshotState{
		generation: generation,
		entries:    make(map[string]snapshotMaterial, len(entries)),
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			normal = true
			return nil, err
		}
		// 原容器的锁内复核销毁资格与剩余额度，取得独立副本后才计入本代。
		body, copyErr := entry.Material.copyMaterial(options.Bytes - state.bytes)
		if copyErr != nil {
			normal = true
			return nil, copyErr
		}
		state.entries[strings.Clone(entry.ID)] = snapshotMaterial{
			data:        body,
			fingerprint: sha256.Sum256(body),
		}
		state.bytes += len(body)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	result = &SecretSnapshot{state: state}
	normal = true
	return result, nil
}

// normalizeSnapshotOptions 业务作用：将每代材料预算固定为有限值，在创建目录和复制正文之前拒绝越界规格。
// 参数说明：
// - options：宿主声明的条目数和累计字节额度。
// 返回：应用默认值后的额度；负值或超过硬上限返回InvalidLimit。
func normalizeSnapshotOptions(options SnapshotOptions) (SnapshotOptions, error) {
	if options.Entries == 0 {
		options.Entries = MaxSnapshotEntries
	}
	if options.Bytes == 0 {
		options.Bytes = MaxBytes
	}
	if options.Entries < 1 || options.Entries > MaxSnapshotEntries || options.Bytes < 1 || options.Bytes > MaxSnapshotBytes {
		return SnapshotOptions{}, secretError("", InvalidLimit)
	}
	return options, nil
}

// destroy 业务作用：关闭本代读取资格并覆盖全部自有材料，允许构造异常路径使用同一清理边界。
// 参数说明: 无。
// 返回：本次清除之前的状态及是否实际撤销有效集合；不执行外部调用或日志。
func (s *secretSnapshotState) destroy() (SnapshotState, bool) {
	if s == nil {
		return SnapshotState{Destroyed: true}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		return SnapshotState{
			Generation: s.generation,
			Destroyed:  true,
		}, false
	}
	before := SnapshotState{
		Generation: s.generation,
		Entries:    len(s.entries),
		Bytes:      s.bytes,
	}
	// 原文和内部摘要一起撤下；已经交付的独立副本仍由其使用者负责。
	for id, entry := range s.entries {
		erase(entry.data)
		s.entries[id] = snapshotMaterial{}
		delete(s.entries, id)
	}
	s.entries = nil
	s.bytes = 0
	return before, true
}

// Destroy 业务作用：整体撤销快照读取资格并清除私有正文，宿主在真实使用者排干后主动调用。
// 参数说明: 无。
// 返回：幂等清除；状态先于锁外日志，不等待或撤销其它调用已取得的副本和索引。
func (s *SecretSnapshot) Destroy() {
	if s == nil {
		return
	}
	if before, changed := s.state.destroy(); changed {
		secretLogger.Info("secret snapshot destroyed", "operation", "secret_snapshot_destroy", "generation", before.Generation, "entries", before.Entries, "material_bytes", before.Bytes)
	}
}

// Snapshot 业务作用：观察同一锁内一致的代号、材料数量和读取资格。
// 参数说明: 无。
// 返回：独立非敏感状态；nil和零值视为已销毁，真实空集合仍可处于有效状态。
func (s *SecretSnapshot) Snapshot() SnapshotState {
	if s == nil || s.state == nil {
		return SnapshotState{Destroyed: true}
	}
	state := s.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	return SnapshotState{
		Generation: state.generation,
		Entries:    len(state.entries),
		Bytes:      state.bytes,
		Destroyed:  state.entries == nil,
	}
}
