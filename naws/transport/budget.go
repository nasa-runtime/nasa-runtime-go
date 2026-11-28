// Package transport 提供有界长连接传输与可共享的入站字节责任。
package transport

import (
	"errors"
	"sync"
	"sync/atomic"
)

var (
	ErrConfig        = errors.New("invalid transport configuration")
	ErrReceiveBudget = errors.New("transport receive budget exhausted")
	ErrBufferClosed  = errors.New("transport buffer handle is closed")
)

// Budget 为多个传输限制仍由缓冲句柄持有的字节。
type Budget struct {
	capacity int
	used     atomic.Int64
}

// NewBudget 业务作用：为一组传输建立共用的接收字节硬上限。
// 参数说明：
// - capacity：可持有的总字节数，范围为 1 至 1 GiB。
// 返回：可并发复用的预算，参数无效时返回 ErrConfig。
func NewBudget(capacity int) (*Budget, error) {
	if capacity < 1 || capacity > 1<<30 {
		return nil, ErrConfig
	}
	return &Budget{capacity: capacity}, nil
}

// Capacity 业务作用：读取配置时冻结的接收字节上限。
// 参数说明: 无。
// 返回：预算容量。空预算返回零。
func (b *Budget) Capacity() int {
	if b == nil {
		return 0
	}
	return b.capacity
}

// UsedBytes 业务作用：观察当前缓冲仍占用的接收预算。
// 参数说明: 无。
// 返回：当前实际记账字节数。空预算返回零。
func (b *Budget) UsedBytes() int {
	if b == nil {
		return 0
	}
	return int(b.used.Load())
}

// reserve 业务作用：在缓冲分配前从共享额度取得实际字节责任。
// 参数说明：
// - size：当前分配需要持有的字节数。
// 返回：预算足够或显式没有预算时成功。超额立即拒绝。
func (b *Budget) reserve(size int) error {
	if b == nil {
		return nil
	}
	for {
		used := b.used.Load()
		if int64(size) > int64(b.capacity)-used {
			return ErrReceiveBudget
		}
		if b.used.CompareAndSwap(used, used+int64(size)) {
			return nil
		}
	}
}

// release 业务作用：归还已经结束且不再被共享视图持有的字节责任。
// 参数说明：
// - size：原来预留的实际字节数。
// 返回：无返回值。空预算不需要归还。
func (b *Budget) release(size int) {
	if b != nil {
		b.used.Add(-int64(size))
	}
}

// Copy 业务作用：先取得预算，再把借用字节复制给独立的传输所有者。
// 参数说明：
// - data：调用期间有效的只读输入。
// 返回：与原输入脱离的缓冲句柄。预算不足时不复制。
func (b *Budget) Copy(data []byte) (*Buffer, error) {
	if b == nil {
		return nil, ErrConfig
	}
	if err := b.reserve(len(data)); err != nil {
		return nil, err
	}
	owned := make([]byte, len(data))
	copy(owned, data)
	return newBuffer(owned, b, len(owned)), nil
}

// Retain 业务作用：在同一预算内接管已有分配，避免再复制正文。
// 参数说明：
// - data：调用方移交的字节视图，成功后只能通过返回的句柄借用。
// - retainedCapacity：底层分配实际保留的全部容量，切片时仍须报告整块容量。
// 返回：接管后的缓冲句柄。实际容量小于可见容量或预算不足时不转移权利。
func (b *Budget) Retain(data []byte, retainedCapacity int) (*Buffer, error) {
	if b == nil || retainedCapacity < cap(data) {
		return nil, ErrConfig
	}
	if err := b.reserve(retainedCapacity); err != nil {
		return nil, err
	}
	return newBuffer(data, b, retainedCapacity), nil
}

// Buffer 持有一段传输字节。复制句柄值仍引用同一责任，独立视图用 Slice 获取。
type Buffer struct {
	view *bufferView
}

type bufferAllocation struct {
	mu     sync.Mutex
	budget *Budget
	size   int
	refs   int
}

type bufferView struct {
	owner  *bufferAllocation
	data   []byte
	closed bool
}

// newBuffer 业务作用：将已经取得的字节预算移交给独立的拥有型句柄。
// 参数说明：
// - data：由本次接管获得的缓冲。
// - budget：原额度来源，无预算的传输传 nil。
// - size：已经为该分配预留的实际字节数。
// 返回：第一个拥有型视图，归还由最后一个未关闭视图负责。
func newBuffer(data []byte, budget *Budget, size int) *Buffer {
	owner := &bufferAllocation{
		budget: budget,
		size:   size,
		refs:   1,
	}
	return &Buffer{view: &bufferView{
		owner: owner,
		data:  data,
	}}
}

// Bytes 业务作用：为有效的拥有型句柄提供同一段原始字节的借用视图。
// 参数说明: 无。
// 返回：只读借用，使用期间应保持该句柄未关闭。已经关闭时返回 nil。
func (b *Buffer) Bytes() []byte {
	if b == nil || b.view == nil {
		return nil
	}
	view := b.view
	view.owner.mu.Lock()
	defer view.owner.mu.Unlock()
	return view.data[:len(view.data):len(view.data)]
}

// Slice 业务作用：取得独立的共享持有权，让原句柄结束后子切片仍有容量保证。
// 参数说明：
// - begin：相对于当前句柄的起始位置。
// - end：不包含在新视图中的结束位置。
// 返回：同一分配上的独立视图。无效边界或原句柄已关闭时拒绝。
func (b *Buffer) Slice(begin, end int) (*Buffer, error) {
	if b == nil || b.view == nil {
		return nil, ErrBufferClosed
	}
	view := b.view
	view.owner.mu.Lock()
	defer view.owner.mu.Unlock()
	if view.closed {
		return nil, ErrBufferClosed
	}
	if begin < 0 || end < begin || end > len(view.data) {
		return nil, ErrConfig
	}
	view.owner.refs++
	return &Buffer{view: &bufferView{
		owner: view.owner,
		data:  view.data[begin:end],
	}}, nil
}

// Close 业务作用：归还该缓冲句柄持有的接收责任。
// 参数说明: 无。
// 返回：重复关闭安全，最后一个共享视图关闭后才归还实际字节数。
func (b *Buffer) Close() error {
	if b == nil || b.view == nil {
		return nil
	}
	view := b.view
	owner := view.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if view.closed {
		return nil
	}
	view.closed = true
	view.data = nil
	owner.refs--
	// 子视图仍可持有整块底层分配，不能在关闭原视图时提前归还容量。
	if owner.refs == 0 {
		owner.budget.release(owner.size)
	}
	return nil
}
