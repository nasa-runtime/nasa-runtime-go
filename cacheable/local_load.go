package cacheable

import (
	"bytes"
	"context"
	"encoding/json"
	"time"
)

type localFlight struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	entry  *localEntry
	err    error
	stale  *localEntry
	write  *localWrite
}

// lookup 业务作用：取得仍在硬过期窗口内的不可变本地条目。
// 参数说明：
// - identity：包含场景与代际的完整内部身份。
// 返回：命中且尚未硬过期时返回条目，只允许在 owner 操作责任内借用；否则返回 nil。
func (s *localOwnerState) lookup(identity string) *localEntry {
	entry, ok := s.cache.Get(identity)
	if !ok || !time.Now().Before(entry.expiresAt) {
		return nil
	}
	return entry
}

// decodeLocalEntry 业务作用：为每个读取者解码独立输入副本，并在结果交付时复验取消。
// 参数说明：
// - ctx：当前读取者的调用预算，不影响其它读取者。
// - entry：由 owner 持有的不可变编码结果。
// 返回：业务值或明确缺失；取消或解码失败不交付部分对象。
func decodeLocalEntry[T any](ctx context.Context, entry *localEntry) (T, bool, error) {
	var value T
	if err := ctx.Err(); err != nil {
		return value, false, err
	}
	if entry.found {
		// 自定义解码器可能保留输入切片，副本隔离缓存正文及其它调用者。
		if err := json.Unmarshal(bytes.Clone(entry.data), &value); err != nil {
			var zero T
			return zero, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, false, err
	}
	return value, entry.found, nil
}

// GetOrLoad 业务作用：读取纯本地条目，缺失或硬过期时加入 owner 持有的有界共享回源。
// 参数说明：
// - ctx：本调用的独立等待和交付预算，取消不会撤销其它等待者的共享工作。
// - key：有界业务 key；同一场景代际与 key 的 loader 必须具有相同数据和授权语义。
// - loader：使用 owner context 的同步回源，返回值在共享编码结束前不得被并发修改；不得捕获短命事务或派生无人接管任务。
// 返回：成功时交付独立 JSON 解码值及 found；共享失败或本调用取消返回错误，等待退出不释放实际回源额度。
func (c *LocalScene[T]) GetOrLoad(ctx context.Context, key string, loader func(context.Context) (T, bool, error)) (T, bool, error) {
	var zero T
	if c == nil || c.owner == nil || c.scene == nil || loader == nil {
		return zero, false, ErrLocalConfig
	}
	s := c.owner
	generation, err := s.begin(ctx, c.scene, key)
	if err != nil {
		return zero, false, err
	}
	defer s.release()
	return c.loadAccepted(ctx, key, generation, loader)
}

// loadAccepted 业务作用：为已取得调用容量的读取者复用命中或有界共享回源。
// 参数说明：
// - ctx：当前读取者的独立等待预算。
// - key：业务 key 原文。
// - generation：本调用已冻结的场景代际。
// - loader：缺失时用于 owner 回源的同步函数。
// 返回：独立解码值及存在标记；实际执行容量和等待容量分别保留到各自结束。
func (c *LocalScene[T]) loadAccepted(ctx context.Context, key string, generation uint64, loader func(context.Context) (T, bool, error)) (T, bool, error) {
	var zero T
	s := c.owner
	identity := c.scene.identity(generation, key)
	if entry := s.lookup(identity); entry != nil {
		return decodeLocalEntry[T](ctx, entry)
	}

	s.mu.Lock()
	// 缺失检查之后再次复验 owner 和场景权威，不在已清空的代际登记新业务加载。
	if s.closed {
		s.mu.Unlock()
		return zero, false, ErrLocalClosed
	}
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return zero, false, err
	}
	if generation != c.scene.generation {
		s.mu.Unlock()
		return zero, false, ErrLocalSuperseded
	}
	// 与发布共用锁完成第二次命中检查，避免刚完成的回填又被当作新的缺失。
	if entry := s.lookup(identity); entry != nil {
		s.mu.Unlock()
		return decodeLocalEntry[T](ctx, entry)
	}
	flight := s.flights[identity]
	if flight != nil && flight.write.revoked {
		// 删除后不能借用旧结果，也不能绕过尚未退出的共享执行再开一个同 key loader。
		s.mu.Unlock()
		return zero, false, ErrLocalSuperseded
	}
	if flight == nil {
		if s.loading == s.config.MaxLoads {
			s.mu.Unlock()
			return zero, false, ErrLocalLoadFull
		}
		execution, cancel := context.WithTimeout(s.ctx, s.config.LoadTimeout)
		flight = &localFlight{
			ctx:    execution,
			cancel: cancel,
			done:   make(chan struct{}),
			write:  s.reserveWrite(identity),
		}
		s.flights[identity] = flight
		s.loading++
		go executeLocalLoad(s, c.scene, generation, identity, flight, loader)
	}
	s.mu.Unlock()
	entry, err := waitLocalFlight(ctx, flight)
	if err != nil {
		return zero, false, err
	}
	return decodeLocalEntry[T](ctx, entry)
}

// waitLocalFlight 业务作用：独立观察同一共享执行的终态，不改变其实际执行责任。
// 参数说明：
// - ctx：当前等待者的取消与期限。
// - flight：已登记、由唯一执行者发布终态的票据。
// 返回：已确认的编码结果或失败；共享执行期限到达可先返回，票据仍保留到实际退出。
func waitLocalFlight(ctx context.Context, flight *localFlight) (*localEntry, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-flight.done:
	case <-flight.ctx.Done():
		select {
		case <-flight.done:
		default:
			return nil, flight.ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if flight.err != nil {
		return nil, flight.err
	}
	return flight.entry, nil
}

// executeLocalLoad 业务作用：持有共享回源责任到 loader、编码及回填实际结束，再公布唯一终态。
// 参数说明：
// - owner：承担独立回源容量和关闭责任的 owner。
// - scene：固定值类型及硬过期合同。
// - generation：受理回源时的场景代际。
// - identity：登记本次单飞的完整身份。
// - flight：只由本执行者写入终态的共享票据。
// - loader：使用 owner 期限的同步业务回源。
// 返回：通过 flight 交付编码结果或稳定失败；panic/Goexit 不泄漏正文、不重放回源，也不遗失关闭责任。
func executeLocalLoad[T any](owner *localOwnerState, scene *localSceneState, generation uint64, identity string, flight *localFlight, loader func(context.Context) (T, bool, error)) {
	var entry *localEntry
	var err error
	returned := false
	defer func() {
		if recover() != nil {
			err = ErrLocalLoadPanic
		} else if !returned {
			err = ErrLocalLoadExited
		}
		if err == nil {
			err = flight.ctx.Err()
		}
		owner.mu.Lock()
		// 发布与终态交付之间可能发生精确删除；仍在旧 flight 等待的读者不能取得被撤销结果。
		if err == nil && (flight.write.revoked || scene.generation != generation) {
			err = ErrLocalSuperseded
		}
		if err == nil {
			flight.entry = entry
		}
		flight.err = err
		if flight.stale != nil {
			if err == nil {
				owner.refreshSucceeded++
			} else {
				owner.refreshFailed++
				// 只给仍是当前值的旧项设置退避；失败不能延长硬过期或污染后来手动写入的项。
				if !owner.closed && scene.generation == generation && owner.lookup(identity) == flight.stale {
					flight.stale.nextRefreshAttempt = time.Now().Add(scene.config.RetryAfter)
				}
			}
		}
		// 最后一个等待者离开不移除单飞项；只在真实正文与 defer 结束后归还回源额度。
		delete(owner.flights, identity)
		owner.finishWrite(flight.write)
		owner.loading--
		close(flight.done)
		flight.cancel()
		owner.startCloseIfDrained()
		owner.mu.Unlock()
	}()
	entry, err = loadLocalEntry(owner, scene, generation, flight.ctx, flight.write, loader)
	returned = true
}

// loadLocalEntry 业务作用：按同一执行期限取得并编码业务值，再通过 owner 发布门禁回填。
// 参数说明：
// - owner：提供单值与存储容量的 owner。
// - scene：值类型及 TTL 合同。
// - generation：必须仍有效的场景代际。
// - ctx：共享执行的固定预算。
// - write：失效可以撤销的本次回填票据。
// - loader：同步返回值及业务存在标记的函数。
// 返回：成功时返回与存储策略是否保留无关的编码结果；失败不更新已有条目的成功时间。
func loadLocalEntry[T any](owner *localOwnerState, scene *localSceneState, generation uint64, ctx context.Context, write *localWrite, loader func(context.Context) (T, bool, error)) (*localEntry, error) {
	// 关闭或期限耗尽后不再进入新的业务回调；已进入者仍保留执行责任直到真实退出。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, found, err := loader(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entry := &localEntry{found: found}
	if found {
		entry.data, err = json.Marshal(value)
		if err != nil {
			return nil, err
		}
	}
	if len(entry.data) > owner.config.MaxValueBytes {
		return nil, ErrLocalValue
	}
	if _, err := owner.publish(ctx, scene, generation, entry, write); err != nil {
		return nil, err
	}
	return entry, nil
}
