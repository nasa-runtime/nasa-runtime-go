// Package nabudget 提供不可延长的请求期限与随真实工作持有的进程内容量预算。
// 预算不足立即拒绝；关闭准入不撤销已经发出的许可。
package nabudget

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrInvalid = errors.New("nabudget: invalid budget configuration or amount")
	ErrFull    = errors.New("nabudget: capacity exhausted")
	ErrClosed  = errors.New("nabudget: admission closed")
)

// Snapshot 是同一锁内取得的容量事实，单位由该预算的创建者固定。
type Snapshot struct {
	Capacity int64 // 启动时固定的总容量，必须为正。
	InUse    int64 // 尚未释放的许可总量，包含等待者取消后的真实工作。
	Closed   bool  // 是否已经永久停止发放新许可。
}

// Budget 是一个独立 owner 的硬容量上限；零值不接受工作。
type Budget struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	closed   bool
	changed  chan struct{}
}

// Permit 的所有值副本共享释放状态，重复释放不会归还其它工作的容量。
type Permit struct {
	state *permitState
}

type permitState struct {
	once   sync.Once
	budget *Budget
	amount int64
}

// New 业务作用：建立固定容量且尚未开放任何执行责任的预算。
// 参数说明：
// - capacity：正的任务数、字节数或其它统一计费单位。
// 返回：有效预算；容量非正时返回 ErrInvalid。
func New(capacity int64) (*Budget, error) {
	if capacity <= 0 {
		return nil, ErrInvalid
	}
	return &Budget{
		capacity: capacity,
		changed:  make(chan struct{}),
	}, nil
}

// TryAcquire 业务作用：在创建工作或分配正文之前原子取得容量，不建立等待队列。
// 参数说明：
// - amount：本次真实工作需要持续持有的正容量。
// 返回：唯一计费许可；关闭、非法数量或容量不足时拒绝且不改变计数。
func (b *Budget) TryAcquire(amount int64) (*Permit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if amount <= 0 || amount > b.capacity {
		return nil, ErrInvalid
	}
	// 关闭后不能借已归还的容量重新取得旧 owner 的执行资格。
	if b.closed {
		return nil, ErrClosed
	}
	if amount > b.capacity-b.used {
		return nil, ErrFull
	}
	b.used += amount
	return &Permit{
		state: &permitState{
			budget: b,
			amount: amount,
		},
	}, nil
}

// Release 业务作用：在真实工作及其保留资源退出后归还一次容量。
// 参数说明: 无。
// 返回：无返回值；空许可或重复调用无副作用。
func (p *Permit) Release() {
	if p == nil || p.state == nil {
		return
	}
	p.state.once.Do(func() {
		b := p.state.budget
		b.mu.Lock()
		defer b.mu.Unlock()
		b.used -= p.state.amount
		close(b.changed)
		b.changed = make(chan struct{})
	})
}

// Close 业务作用：永久停止发放新许可，保留未退出工作原有的容量责任。
// 参数说明: 无。
// 返回：无返回值；重复调用安全，不代替 Wait。
func (b *Budget) Close() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
}

// Wait 业务作用：观察已发许可全部归还，等待取消不会释放许可或新建后台等待任务。
// 参数说明：
// - ctx：本次观察的取消与期限；稳定排干前应先 Close。
// 返回：容量归零时成功；等待结束时返回 context 错误，之后仍可再次等待。
func (b *Budget) Wait(ctx context.Context) error {
	for {
		b.mu.Lock()
		if b.used == 0 {
			b.mu.Unlock()
			return nil
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Snapshot 业务作用：提供仍由真实工作占用的容量事实。
// 参数说明: 无。
// 返回：独立快照，不授予关闭或释放其它许可的权限。
func (b *Budget) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Snapshot{
		Capacity: b.capacity,
		InUse:    b.used,
		Closed:   b.closed,
	}
}
