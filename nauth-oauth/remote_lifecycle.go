package oauth

import "context"

// Snapshot 业务作用：观察原固定来源已受理调用的真实责任与关闭事实，不把排干等待超时解释为退出。
// 参数说明: 无。
// 返回：同锁读取的受理、完成、失败与Pending；计数饱和，完成包含取消桥接及同步日志退出。
func (s *RemoteKeySource) Snapshot() (RemoteKeySourceSnapshot, error) {
	if s == nil || s.state == nil {
		return RemoteKeySourceSnapshot{}, ErrRemoteSourceInvalid
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	nativeFailed := state.nativeCloseFailed.Load()
	return RemoteKeySourceSnapshot{
		OwnerID:           state.id,
		Pending:           state.pending,
		Started:           state.started,
		Completed:         state.completed,
		Failed:            state.failed,
		Closing:           state.closing,
		Closed:            state.closed,
		CloseFailed:       state.closeErr != nil || nativeFailed,
		NativeCloseFailed: nativeFailed,
	}, nil
}

// StopAdmission 业务作用：无IO地永久停止原来源的新拉取，供应用先进入保护态再排干。
// 参数说明: 无。
// 返回：短内存状态变更完成；不取消已受理调用，不关闭正文或借用的全局日志，仍须Wait。
func (s *RemoteKeySource) StopAdmission() {
	if s == nil || s.state == nil {
		return
	}
	state := s.state
	state.mu.Lock()
	state.closing = true
	state.mu.Unlock()
}

// Close 业务作用：停止原来源准入并等待实际拉取、正文关闭、取消桥接及终态观测完成。
// 参数说明：
// - ctx：本次等待预算，取消不替代实际退出，也不延长原Fetch预算。
// 返回：与Wait相同的唯一关闭事实；观察失败可再次等待，不关闭宿主CA池或日志owner。
func (s *RemoteKeySource) Close(ctx context.Context) error {
	return s.Wait(ctx)
}

// Wait 业务作用：承担原来源停止日志与真实排干观察，结束后关闭私有传输的空闲连接。
// 参数说明：
// - ctx：调用者本次观察预算；已有Fetch与其同步日志继续承担原退出责任。
// 返回：全部受理调用及关闭观测完成才nil；观察超时不发布Closed，也不释放仍运行的实际名额。
func (s *RemoteKeySource) Wait(ctx context.Context) error {
	if s == nil || s.state == nil || ctx == nil {
		return ErrRemoteSourceInvalid
	}
	state := s.state
	state.mu.Lock()
	announce := !state.announcing
	// 先永久撤销准入，再执行任何日志或调用者context方法，观察取消不能重新开放请求。
	state.closing, state.announcing = true, true
	state.mu.Unlock()
	if announce {
		go state.announceClose()
	}
	select {
	case <-state.done:
		return state.closeError()
	default:
	}
	select {
	case <-state.done:
		return state.closeError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// finishFetch 业务作用：在读取、Close、取消桥接与同步日志全部实际退出后归还原名额。
// 参数说明：
// - err：原调用固定结局；异常栈退出也按失败计费，不记录错误正文。
// 返回：更新受理账目；原来源已停止时，最后调用领取唯一关闭观测责任。
func (s *remoteKeySourceState) finishFetch(err error) {
	s.mu.Lock()
	s.pending--
	if err == nil {
		s.completed = remoteCount(s.completed)
	} else {
		s.failed = remoteCount(s.failed)
	}
	finish := s.claimClose()
	s.mu.Unlock()
	if finish {
		go s.finishClose()
	}
}

// remoteCount 业务作用：使来源长期计数保持单调，不把耗尽后的观察回绕成较小值。
// 参数说明：
// - value：当前固定计数。
// 返回：递增或在uint64最大值饱和，不改变业务准入。
func remoteCount(value uint64) uint64 {
	if value == ^uint64(0) {
		return value
	}
	return value + 1
}

// announceClose 业务作用：在锁外记录保护已生效，并阻止最后调用越过尚未退出的初始关闭日志。
// 参数说明: 无。
// 返回：日志实际退出后发布announced；异常日志保留固定关闭错误，停止状态不会回退。
func (s *remoteKeySourceState) announceClose() {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed {
			s.closeErr = ErrRemoteSourceClose
		}
		s.announced = true
		finish := s.claimClose()
		s.mu.Unlock()
		if finish {
			s.finishClose()
		}
	}()
	remoteLogger.Info("remote authorization source closing", "operation", s.operation("source_closing"), "owner_id", s.id)
	observed = true
}

// claimClose 业务作用：在原短控制锁内授予唯一关闭责任，未排干或未宣布结束时不能提前完成。
// 参数说明: 无。
// 返回：只有停止、初始日志结束且全部实际调用退出时首次true；不执行IO。
func (s *remoteKeySourceState) claimClose() bool {
	if !s.closing || !s.announced || s.pending != 0 || s.finalizing {
		return false
	}
	s.finalizing = true
	return true
}

// finishClose 业务作用：在所有Fetch结束后回收私有空闲连接并完成最后观测，再通知重复等待者。
// 参数说明: 无。
// 返回：done晚于本方法实际清理及日志退出；异常保存固定关闭错误，不宣称标准库全部内部goroutine已退出。
func (s *remoteKeySourceState) finishClose() {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed {
			s.closeErr = ErrRemoteSourceClose
		}
		s.closed = true
		s.mu.Unlock()
		close(s.done)
	}()
	s.transport.CloseIdleConnections()
	s.mu.Lock()
	failed := s.closeErr != nil || s.nativeCloseFailed.Load()
	s.mu.Unlock()
	if failed {
		remoteLogger.Error("remote authorization source close failed", "operation", s.operation("source_drained"), "owner_id", s.id)
	} else {
		remoteLogger.Info("remote authorization source drained", "operation", s.operation("source_drained"), "owner_id", s.id)
	}
	observed = true
}

// closeError 业务作用：让后续等待者读取原实际关闭结局，不以新的等待覆盖首次观测失败。
// 参数说明: 无。
// 返回：正常排干为nil，关闭观测异常保持固定ErrRemoteSourceClose。
func (s *remoteKeySourceState) closeError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nativeCloseFailed.Load() {
		return ErrRemoteSourceClose
	}
	return s.closeErr
}
