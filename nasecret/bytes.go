package nasecret

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
)

// SecretBytes 的复制句柄共享一份私有材料；读取只交付独立副本，绝不返回内部可写存储。
// Destroy只清除本容器，不接管调用方副本；Go内存清除不承诺运行环境或编译器层面的强擦除。
type SecretBytes struct {
	state *secretState
}

type secretState struct {
	mu   sync.RWMutex
	data []byte
}

// BytesState 描述容器当前的非敏感长度与可复制资格，不包含材料或身份。
type BytesState struct {
	// Bytes 是仍由本容器保存的字节数，销毁或零值时为0。
	Bytes int
	// Destroyed 表示本容器不再持有材料，不说明调用方副本或其它调用的日志已经结束。
	Destroyed bool
}

// Copy 业务作用：为一次受控使用提供独立材料副本，避免调用方修改容器内部数据。
// 参数说明：
// - ctx：复制前后取消与期限，不在存储锁内调用context方法，也不抢占一次有界内存复制。
// 返回：成功副本归调用方管理并负责清除；销毁后新调用拒绝，取消或异常会清除本次尚未交付的副本。
func (s *SecretBytes) Copy(ctx context.Context) (result []byte, err error) {
	var owned []byte
	normal := false
	delivered := false
	defer func() {
		defer func() {
			if !delivered {
				erase(owned)
			}
		}()
		if !normal || err != nil {
			erase(owned)
			owned = nil
		}
		observeSecretCopy(err, normal)
		delivered = normal && err == nil
	}()
	if ctx == nil {
		normal = true
		return nil, secretError("", InvalidContext)
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	owned, err = s.copyMaterial(MaxBytes)
	if err != nil {
		normal = true
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	normal = true
	return owned, nil
}

// copyMaterial 业务作用：与销毁线性化私有存储的读取，只在锁内复制有限字节而不调用外部代码。
// 参数说明：
// - limit：本次复制允许的剩余字节额度，快照聚合时在分配前使用该额度。
// 返回：独立副本；nil、零值或已销毁时拒绝，超过剩余额度时不复制，不重新开放存储。
func (s *SecretBytes) copyMaterial(limit int) ([]byte, error) {
	if s == nil || s.state == nil {
		return nil, secretError("", Destroyed)
	}
	state := s.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	if state.data == nil {
		return nil, secretError("", Destroyed)
	}
	// 快照总量必须在复制之前预约，不能先生成超额副本再通过丢弃来满足额度。
	if len(state.data) > limit {
		return nil, secretError("", SnapshotLimit)
	}
	return bytes.Clone(state.data), nil
}

// Destroy 业务作用：主动清除本容器存储并关闭之后的复制资格，避免依赖不确定的垃圾回收时机。
// 参数说明: 无。
// 返回：幂等清除；状态先于同步日志，不清除或等待调用方已经取得的副本，不表示全部其它调用已经结束。
func (s *SecretBytes) Destroy() {
	if size := s.destroyMaterial(); size != 0 {
		secretLogger.Info("secret storage destroyed", "operation", "secret_destroy", "material_bytes", size)
	}
}

// destroyMaterial 业务作用：在同一写锁下关闭复制资格并清除唯一私有存储，允许未交付材料直接回收。
// 参数说明: 无。
// 返回：本次实际清除长度；nil、零值或已清除时为0，不执行日志。
func (s *SecretBytes) destroyMaterial() int {
	if s == nil || s.state == nil {
		return 0
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	size := len(state.data)
	erase(state.data)
	state.data = nil
	return size
}

// erase 业务作用：尽力覆盖本组件仍拥有的缓冲，缩短失败、取消和主动销毁后的明文存活时间。
// 参数说明：
// - buffer：本组件独占的完整分配，容量尾部同样归本组件，不能传入调用方原始分片或共享切片。
// 返回：整个容量范围清零并保持到清除语句之后；不保证消除编译器、运行时或外部保存的其它副本。
func erase(buffer []byte) {
	clear(buffer[:cap(buffer)])
	runtime.KeepAlive(buffer)
}

// Snapshot 业务作用：观察材料存储长度和复制资格，不交付正文或可写引用。
// 参数说明: 无。
// 返回：独立状态；nil或零值视为已销毁，不代表调用方副本已经清除。
func (s *SecretBytes) Snapshot() BytesState {
	if s == nil || s.state == nil {
		return BytesState{Destroyed: true}
	}
	state := s.state
	state.mu.RLock()
	defer state.mu.RUnlock()
	return BytesState{
		Bytes:     len(state.data),
		Destroyed: state.data == nil,
	}
}

// String 业务作用：让普通格式化只呈现非敏感存储状态。
// 参数说明: 无。
// 返回：类型、长度和销毁标记，不包含材料正文或摘要。
func (s SecretBytes) String() string {
	state := s.Snapshot()
	return fmt.Sprintf("nasecret.SecretBytes{bytes:%d,destroyed:%t}", state.Bytes, state.Destroyed)
}

// GoString 业务作用：保持详细格式化的材料保护边界。
// 参数说明: 无。
// 返回：与String相同的非敏感状态。
func (s SecretBytes) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化日志读取容器内部正文。
// 参数说明: 无。
// 返回：固定结构的非敏感存储状态文本。
func (s SecretBytes) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
