package natx

import "errors"

// completedCloseResult 业务作用：排干后复验永久清理证据，只有完全确认时恢复此前等待观察。
// 参数说明: 无。
// 返回：原清理拒绝或nil；恢复日志不重启来源准入。
func (s *sourceState) completedCloseResult() error {
	err := s.sessionCloseResult()
	s.mu.Lock()
	cleanupErr := s.cleanupErr
	s.mu.Unlock()
	if cleanupErr != nil {
		if err == nil {
			return cleanupErr
		}
		return errors.Join(cleanupErr, err)
	}
	if err == nil && s.sessions.limit > 0 {
		s.observeSessionWait(false)
	}
	if err == nil && pgxDriver(s.identity.Driver) {
		s.observeDriverCleanupWait(false)
	}
	if err == nil && s.connections.limit > 0 {
		s.observeConnectionWait(false)
	}
	return err
}

// observeSessionWait 业务作用：保护状态成立后才观察等待超时，不把观察期限当作SQL或关闭完成。
// 参数说明：
// - expired：是否为当前关闭观察的期限或取消结束。
// 返回：超时有限WARN，最终实际排干INFO恢复；不输出context或错误正文。
func (s *sourceState) observeSessionWait(expired bool) {
	if expired {
		if event := s.sessions.waits.Failure(); event.Emit {
			s.mu.Lock()
			pending := s.active + s.sessions.active
			s.mu.Unlock()
			transactionLogger.Warn("SQL dedicated session drain wait expired", "operation", "session_wait", "source_generation", s.identity.Generation, "pending", pending, "suppressed", event.Suppressed)
		}
	} else if event := s.sessions.waits.Recovery(); event.Emit {
		transactionLogger.Info("SQL dedicated session drain completed", "operation", "session_wait_complete", "source_generation", s.identity.Generation, "suppressed", event.Suppressed)
	}
}

// observeSession 业务作用：在控制锁外观察独占会话实际终态，保留首次关闭未确认的永久保护事实。
// 参数说明：
// - err：本次实际作用域结果，不读取或格式化原错误。
// - category：内部固定失败类别，0正文或SQL、1准入、2发送前取消、3关闭未确认。
// 返回：准入WARN、发送前取消INFO、其它失败ERROR，恢复只涉及可恢复观察；清理失败不因后续成功解除。
func (s *sourceState) observeSession(err error, category int) {
	if err == nil {
		for i := range 3 {
			if event := s.sessions.faults[i].Recovery(); event.Emit {
				transactionLogger.Info("SQL dedicated session operation recovered", "operation", "session_recovered", "source_generation", s.identity.Generation, "category", i, "suppressed", event.Suppressed)
			}
		}
		transactionLogger.Debug("SQL dedicated session completed", "operation", "session_complete", "source_generation", s.identity.Generation)
		return
	}
	if event := s.sessions.faults[category].Failure(); event.Emit {
		switch category {
		case 1:
			transactionLogger.Warn("SQL dedicated session admission declined", "operation", "session_reject", "source_generation", s.identity.Generation, "category", category, "suppressed", event.Suppressed)
		case 2:
			transactionLogger.Info("SQL dedicated session canceled before callback", "operation", "session_reject", "source_generation", s.identity.Generation, "category", category, "suppressed", event.Suppressed)
		default:
			transactionLogger.Error("SQL dedicated session failed", "operation", "session_reject", "source_generation", s.identity.Generation, "category", category, "suppressed", event.Suppressed)
		}
	}
}
