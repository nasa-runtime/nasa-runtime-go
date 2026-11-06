package nasecret

import "context"

// Close 业务作用：先停止新请求，再等待已经受理的作用域真正结束并清除该Owner的独立材料。
// 参数说明：
// - ctx：本次等待预算，取消不改变既有请求及Copy的原预算，也不丢失最后使用者的退役责任。
// 返回：真实清除和最终日志结束才成功；等待取消可再次等待，异常退役保持固定关闭错误，不重新开放请求准入。
func (o *SnapshotOwner) Close(ctx context.Context) (err error) {
	normal := false
	defer func() {
		observeSnapshotOwner(3, normal && err == nil, err)
	}()
	if ctx == nil || o == nil || o.state == nil {
		normal = true
		return ErrSnapshotOwnerInvalid
	}
	s := o.state
	s.mu.Lock()
	started := !s.closing
	// 永久撤销新借用先于任何日志；原已受理作用域继续拥有这一代读取资格。
	s.closing = true
	s.mu.Unlock()
	if started {
		func() {
			observed := false
			defer func() {
				s.mu.Lock()
				if !observed {
					s.closeErr = ErrSnapshotOwnerClose
				}
				// 初始关闭日志也属于退役责任，不能让最后读者越过尚未退出的关闭观测而发布done。
				s.announced = true
				finish := s.claimOwnerClose()
				s.mu.Unlock()
				if finish {
					s.finishOwnerClose()
				}
			}()
			secretLogger.Info("secret snapshot owner closing", "operation", "secret_owner_closing", "state_sequence", 1)
			observed = true
		}()
	}
	select {
	case <-s.done:
		normal = true
		return s.ownerCloseError()
	default:
	}
	select {
	case <-s.done:
		normal = true
		return s.ownerCloseError()
	case <-ctx.Done():
		select {
		case <-s.done:
			normal = true
			return s.ownerCloseError()
		default:
		}
		normal = true
		return ctx.Err()
	}
}

// claimOwnerClose 业务作用：在所有实际请求和复制结束且初始关闭观测退出后取得唯一清除责任。
// 参数说明: 无。
// 返回：持有状态锁的调用方取得责任时为true，其余调用只等待同一done。
func (s *snapshotOwnerState) claimOwnerClose() bool {
	if !s.closing || !s.announced || s.uses != 0 || s.copies != 0 || s.finalizing {
		return false
	}
	s.finalizing = true
	return true
}

// finishOwnerClose 业务作用：清除独立私有材料，再发布物理关闭状态并完成唯一退役日志。
// 参数说明: 无。
// 返回：done晚于真实清除和终态日志；日志异常保持已清除事实，并供后来等待者观察固定错误。
func (s *snapshotOwnerState) finishOwnerClose() {
	observed := false
	defer func() {
		if !observed {
			s.mu.Lock()
			s.closeErr = ErrSnapshotOwnerClose
			s.mu.Unlock()
		}
		close(s.done)
	}()
	s.material.state.destroy()
	s.mu.Lock()
	s.closed = true
	failed := s.closeErr != nil
	s.mu.Unlock()
	if failed {
		secretLogger.Error("secret snapshot owner retirement failed", "operation", "secret_owner_closed", "state_sequence", 2)
	} else {
		secretLogger.Info("secret snapshot owner closed", "operation", "secret_owner_closed", "state_sequence", 2)
	}
	observed = true
}

// ownerCloseError 业务作用：读取已经完成的唯一退役裁决，供重复等待取得同一事实。
// 参数说明: 无。
// 返回：正常退役为nil，物理清理或关闭观测异常为固定错误。
func (s *snapshotOwnerState) ownerCloseError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}
