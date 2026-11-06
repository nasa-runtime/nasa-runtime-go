package nasecret

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
)

var (
	ErrSnapshotOwnerInvalid  = errors.New("nasecret: invalid snapshot owner operation")
	ErrSnapshotOwnerCapacity = errors.New("nasecret: snapshot owner capacity exceeded")
	ErrSnapshotOwnerClosed   = errors.New("nasecret: snapshot owner or read scope closed")
	ErrSnapshotOwnerClose    = errors.New("nasecret: snapshot owner retirement did not complete normally")
)

// SnapshotOwnerOptions 固定一代私有材料及实际请求、复制调用的有限额度。
type SnapshotOwnerOptions struct {
	// Bytes 为零时采用16MiB，显式范围1至64MiB；构造复制前按整代正文预约，不改变来源快照。
	Bytes int
	// Uses 为零时采用16，显式范围1至256；直到作用域内读取及终态日志结束才归还名额。
	Uses int
	// Copies 为零时采用16，显式范围1至256；全部作用域共享实际Copy调用额度，包含底层复制日志。
	Copies int
}

// SnapshotOwner 拥有一份独立材料副本，以显式读取作用域保护退役时仍在进行的请求。
// 原始快照及从Copy取得的独立字节仍归宿主；Owner不改变其Destroy语义，不跟踪已经移交的字节。
type SnapshotOwner struct {
	state *snapshotOwnerState
}

type snapshotOwnerState struct {
	mu         sync.Mutex
	material   *SecretSnapshot
	useLimit   int
	copyLimit  int
	uses       int
	copies     int
	closing    bool
	announced  bool
	finalizing bool
	closed     bool
	closeErr   error
	done       chan struct{}
}

// SnapshotReader 仅在所属Use尚未结束时提供同代读取，不暴露材料销毁或完整存储句柄。
// 保存或复制Reader不会延长作用域；已进入的Copy仍必须真实结束，作用域退出后的新Copy拒绝。
type SnapshotReader struct {
	scope *snapshotReadScope
}

type snapshotReadScope struct {
	owner  *snapshotOwnerState
	open   bool
	copies int
	done   chan struct{}
}

// SnapshotOwnerState 是准入、实际责任和物理清理的安全状态，不包含材料ID、正文或摘要。
type SnapshotOwnerState struct {
	Generation uint64
	Entries    int
	Bytes      int
	Uses       int
	Copies     int
	UseLimit   int
	CopyLimit  int
	Closing    bool
	// Closed 表示私有材料已清除，Close仍等待唯一退役的最终日志结束。
	Closed bool
}

// NewSnapshotOwner 业务作用：复制一代材料作为独立拥有者，避免宿主销毁原快照影响已受理的受管请求。
// 参数说明：
// - ctx：整代复制、逐项复制和交付前的取消与期限，不抢占同步内存复制或日志。
// - source：有效正代号快照，只借用读取；完整复制后原快照可以独立销毁。
// - options：正文、请求及复制额度，零值采用有限默认；调用不启动后台任务。
// 返回：拥有独立正文的Owner；失败或异常清除所有未交付副本，不取得原快照的关闭或销毁权。
func NewSnapshotOwner(ctx context.Context, source *SecretSnapshot, options SnapshotOwnerOptions) (result *SnapshotOwner, err error) {
	var owned *SecretSnapshot
	normal, delivered := false, false
	defer func() {
		if !normal || err != nil {
			if owned != nil {
				owned.state.destroy()
			}
		}
		defer func() {
			if !delivered && owned != nil {
				owned.state.destroy()
			}
		}()
		observeSnapshotOwner(0, normal && err == nil, err)
		delivered = normal && err == nil
	}()
	if options.Bytes == 0 {
		options.Bytes = MaxBytes
	}
	if options.Uses == 0 {
		options.Uses = 16
	}
	if options.Copies == 0 {
		options.Copies = 16
	}
	if ctx == nil || source == nil || options.Bytes < 1 || options.Bytes > MaxSnapshotBytes || options.Uses < 1 || options.Uses > 256 || options.Copies < 1 || options.Copies > 256 {
		normal = true
		return nil, ErrSnapshotOwnerInvalid
	}
	owned, err = cloneOwnedSnapshot(ctx, source, options.Bytes)
	if err != nil {
		normal = true
		return nil, err
	}
	result = &SnapshotOwner{state: &snapshotOwnerState{
		material:  owned,
		useLimit:  options.Uses,
		copyLimit: options.Copies,
		done:      make(chan struct{}),
	}}
	normal = true
	return result, nil
}

// cloneOwnedSnapshot 业务作用：在既有一代的不可变索引内复制独立正文，为请求拥有者建立单独的销毁责任。
// 参数说明：
// - ctx：捕获索引、逐项复制和交付前的取消与期限，不在材料锁内调用外部方法。
// - source：宿主有效快照，复制期间销毁会拒绝尚未取得的条目，不产生部分结果。
// - maximum：整代正文的预约额度，最多64MiB。
// 返回：独立同代材料，来源完整复制之后的销毁不撤回新副本；失败或异常清除本次已复制材料。
func cloneOwnedSnapshot(ctx context.Context, source *SecretSnapshot, maximum int) (result *SecretSnapshot, err error) {
	var owned *secretSnapshotState
	delivered := false
	defer func() {
		if !delivered {
			owned.destroy()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frozen := *source
	state := frozen.Snapshot()
	if state.Destroyed || state.Generation == 0 {
		return nil, ErrSnapshotOwnerInvalid
	}
	// 在复制任何正文之前限制整代成本，不能先分配超额材料再丢弃来满足预算。
	if state.Bytes > maximum {
		return nil, ErrSnapshotOwnerCapacity
	}
	index, err := frozen.captureIndex()
	if err != nil {
		return nil, err
	}
	defer clear(index)
	ids := make([]string, 0, len(index))
	for id := range index {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	owned = &secretSnapshotState{
		generation: state.Generation,
		entries:    make(map[string]snapshotMaterial, len(index)),
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, found, err := frozen.copyEntry(id)
		if err != nil || !found {
			erase(body)
			if err != nil {
				return nil, err
			}
			return nil, ErrSnapshotOwnerInvalid
		}
		owned.entries[strings.Clone(id)] = snapshotMaterial{
			data:        body,
			fingerprint: index[id],
		}
		owned.bytes += len(body)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	delivered = true
	return &SecretSnapshot{state: owned}, nil
}

// Snapshot 业务作用：不等待请求或日志地观察该代私有存储与真实读取责任。
// 参数说明: 无。
// 返回：同一状态锁下的有限计数，nil和零值视为已关闭；状态不授予新的材料读取资格。
func (o *SnapshotOwner) Snapshot() SnapshotOwnerState {
	if o == nil || o.state == nil {
		return SnapshotOwnerState{Closed: true}
	}
	s := o.state
	s.mu.Lock()
	defer s.mu.Unlock()
	material := s.material.Snapshot()
	return SnapshotOwnerState{
		Generation: material.Generation,
		Entries:    material.Entries,
		Bytes:      material.Bytes,
		Uses:       s.uses,
		Copies:     s.copies,
		UseLimit:   s.useLimit,
		CopyLimit:  s.copyLimit,
		Closing:    s.closing,
		Closed:     s.closed,
	}
}

// String 业务作用：隐藏私有材料和来源身份，不在默认格式化中展开存储。
// 参数说明: 无。
// 返回：固定类型名称。
func (o SnapshotOwner) String() string {
	return "nasecret.SnapshotOwner"
}

// GoString 业务作用：保持详细格式化中的私有材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (o SnapshotOwner) GoString() string {
	return o.String()
}

// LogValue 业务作用：阻止结构化日志遍历材料拥有者。
// 参数说明: 无。
// 返回：固定类型文本。
func (o SnapshotOwner) LogValue() slog.Value {
	return slog.StringValue(o.String())
}

// String 业务作用：隐藏读取作用域中的私有材料与拥有者对象。
// 参数说明: 无。
// 返回：固定类型名称。
func (r SnapshotReader) String() string {
	return "nasecret.SnapshotReader"
}

// GoString 业务作用：保持详细格式化中的作用域材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (r SnapshotReader) GoString() string {
	return r.String()
}

// LogValue 业务作用：阻止日志递归展开读取作用域与存储。
// 参数说明: 无。
// 返回：固定类型文本。
func (r SnapshotReader) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
