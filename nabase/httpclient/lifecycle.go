package httpclient

import "context"

type Snapshot struct {
	ClientID         uint64
	Active           int
	AdmissionStopped bool
	Closed           bool
	OwnedTransport   bool
}

// admit 业务作用：把停止门禁与额度取得放在同一临界区，保证停止发布后没有新调用进入资源责任域。
// 参数说明: 无。
// 返回：成功时增加真实在途责任；停止或满额时拒绝，不执行日志或外部回调。
func (s *clientState) admit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ErrClosed
	}
	if s.active >= s.config.MaxInFlight {
		return ErrBusy
	}
	s.active++
	return nil
}

// release 业务作用：在调用全部defer及最终日志结束后解除一份责任，允许已停止客户端继续真正关闭资源。
// 参数说明: 无。
// 返回：递减真实在途数；停止且最后调用退出时仅发布一次排干信号，无外部I/O。
func (s *clientState) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.stopped && s.active == 0 {
		close(s.drained)
	}
}

// StopAdmission 业务作用：永久撤销新HTTP调用资格，再由唯一后台关闭过程等待全部实际责任退出。
// 参数说明: 无。
// 返回：具有所有权且首次停止时为真，不等待日志、在途请求或资源关闭。借用句柄不取得停止权。
func (c *Client) StopAdmission() bool {
	if c == nil || c.state == nil || c.admission != nil {
		return false
	}
	s := c.state
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return false
	}
	// 先在共享门禁内撤权，后续日志或关闭即使阻塞也不能重新开放请求。
	s.stopped = true
	if s.active == 0 {
		close(s.drained)
	}
	s.mu.Unlock()
	go s.finishClose()
	return true
}

// finishClose 业务作用：串行承担停止日志、真实排干与自有传输清理，避免等待者取消造成资源关闭责任丢失。
// 参数说明: 无。
// 返回：全部关闭及日志真实返回后发布Closed；异常保留ErrClose，借用Transport及Discovery始终由宿主关闭。
func (s *clientState) finishClose() {
	stopLogged, completed := false, false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !stopLogged || !completed {
			s.closeErr = ErrClose
		}
		s.closed = true
		close(s.done)
		s.mu.Unlock()
	}()
	defer func() {
		// 即使停止日志异常退出，也必须等待真实责任再清理资源；异常不能冒充已经排干。
		<-s.drained
		if s.owned != nil {
			// 在途调用及其正文和日志全部退出后才能处置连接池，防止停机把已受理调用误作完成。
			s.owned.CloseIdleConnections()
		}
		if !stopLogged {
			httpLogger.Error("HTTP client close observation failed", "client_id", s.id, "reason", "abnormal")
		}
		httpLogger.Info("HTTP client closed", "client_id", s.id, "owned_transport", s.owned != nil)
		if decision := s.waiting.Recovery(); decision.Emit {
			httpLogger.Info("HTTP client close wait recovered", "client_id", s.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		completed = true
	}()
	httpLogger.Info("HTTP client admission stopped", "client_id", s.id)
	stopLogged = true
}

// Close 业务作用：先永久停止准入，再按调用方预算观察唯一关闭过程，不用等待超时冒充资源已经排干。
// 参数说明：
// - ctx：仅限制本次等待；为空拒绝，不取消进行中的关闭或业务请求。
// 返回：真实关闭完成时返回关闭结果；借用句柄返回 ErrClientOwnership，等待取消或期限不撤销原关闭过程。
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.state == nil {
		return ErrClient
	}
	if c.admission != nil {
		// 业务借用只授予一次次发送资格，共享连接池的退役由唯一原 owner 决定。
		return ErrClientOwnership
	}
	if ctx == nil {
		return ErrContext
	}
	c.StopAdmission()
	s := c.state
	select {
	case <-s.done:
		return s.closeErr
	default:
	}
	select {
	case <-s.done:
		return s.closeErr
	case <-ctx.Done():
		select {
		case <-s.done:
			return s.closeErr
		default:
		}
		if decision := s.waiting.Failure(); decision.Emit {
			httpLogger.Warn("HTTP client close wait ended", "client_id", s.id, "reason", "wait_context", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return newCallError(ErrContext, ctx.Err())
	}
}

// Snapshot 业务作用：观察同一客户端的准入和实际责任状态，不把context取消或等待超时解释为完成。
// 参数说明: 无。
// 返回：锁内一致的有限状态；无效句柄返回零值，不带目标、服务目录或业务数据。
func (c *Client) Snapshot() Snapshot {
	if c == nil || c.state == nil {
		return Snapshot{}
	}
	s := c.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return Snapshot{
		ClientID:         s.id,
		Active:           s.active,
		AdmissionStopped: s.stopped,
		Closed:           s.closed,
		OwnedTransport:   s.owned != nil,
	}
}
