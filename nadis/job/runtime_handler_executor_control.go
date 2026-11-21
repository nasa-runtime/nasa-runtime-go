package job

import "context"

// beginRuntimeControl 业务作用：将有效子调用及停止的全部诊断计入共同排干，不用业务permit代表控制已经返回。
// 参数说明: 无。
// 返回：共同域存在时保留一次控制；独立角色的空共同域不改变原行为。
func (s *runtimeHandlerExecutorState) beginRuntimeControl() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.active+s.control == 0 {
		s.idle = make(chan struct{})
	}
	s.control++
	s.mu.Unlock()
}

// endRuntimeControl 业务作用：仅在对应子调用的全部defer与日志真实结束后减少共同控制责任。
// 参数说明: 无。
// 返回：最后业务及控制结束才发布idle；不清除共同保护或两角色原账。
func (s *runtimeHandlerExecutorState) endRuntimeControl() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.control--
	if s.active+s.control == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
}

// reserveRuntimeWork 业务作用：在原局部执行锁内为真实任务取得共同总permit，避免两角色分别扩大同一预算。
// 参数说明：
// - role：私有固定普通或Fanout索引，由对应原执行器提供。
// 返回：取得permit时为true、false；关闭时false、true；容量不足时false、false。空域保持原独立执行合同，不排队或访问网络。
func (s *runtimeHandlerExecutorState) reserveRuntimeWork(role int) (accepted, closed bool) {
	if s == nil {
		return true, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.admission.closed() {
		return false, true
	}
	if s.active >= int(s.catalog.profile.description.Config.ExecutorCapacity) {
		return false, false
	}
	if s.active+s.control == 0 {
		s.idle = make(chan struct{})
	}
	s.active++
	s.roles[role]++
	return true, false
}

// releaseRuntimeWork 业务作用：在局部业务、监督及诊断真实末尾归还共同permit，不把持久ACK当作真实退出。
// 参数说明：
// - role：本次已经取得permit的原固定角色。
// 返回：减少对应真实责任，只有所有业务及控制已结束才发布idle；不清物理未决或扩大其它域容量。
func (s *runtimeHandlerExecutorState) releaseRuntimeWork(role int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.active--
	s.roles[role]--
	if s.active+s.control == 0 {
		close(s.idle)
	}
	s.mu.Unlock()
}

// protectRuntimeHandler 业务作用：在日志或等待之前关闭两角色共同新准入，保留真正未收口事实而不取消合法旧业务。
// 参数说明：
// - unsettled：已经有实际Unknown或已领取未完成证据，纯门禁关闭为false。
// 返回：共同域存在时不可逆保护；只操作原子门禁，不持budget锁取得局部执行锁，不释放permit或清账。
func (s *runtimeHandlerExecutorState) protectRuntimeHandler(unsettled bool) {
	if s == nil {
		return
	}
	if unsettled {
		s.admission.unsettled.Store(true)
	}
	s.admission.close()
}

// StopAdmission 业务作用：先关闭两角色共同门禁，再完成各原子执行器停止诊断，已有业务仍保留真实排干责任。
// 参数说明: 无。
// 返回：全部停止诊断真实结束时成功；空域拒绝。不取消旧业务、注销节点、停止心跳或归还仍在使用的permit。
func (e *RuntimeHandlerExecutor) StopAdmission() error {
	if e == nil || e.state == nil {
		return ErrRuntimeHandlerExecutor
	}
	s := e.state
	s.beginRuntimeControl()
	defer s.endRuntimeControl()
	// 共同门禁先于子角色可能阻塞的停止日志，另一个角色不能在中途继续取得发送或业务资格。
	s.protectRuntimeHandler(false)
	if s.ordinary != nil {
		if err := (&HandlerExecutor{state: s.ordinary}).StopAdmission(); err != nil {
			return err
		}
	}
	if s.fanout != nil {
		return (&FanoutHandlerExecutor{state: s.fanout}).StopAdmission()
	}
	return nil
}

// Status 业务作用：分别交付共同业务permit、角色责任、有效控制及原未决，不将取消或回执误作已退出。
// 参数说明: 无。
// 返回：共同计数来自同锁，角色未决分别观察；共同Unsettled在内部Raw慢日志前也可见。空域拒绝，不访问Redis或提供持续授权。
func (e *RuntimeHandlerExecutor) Status() (RuntimeHandlerExecutorStatus, error) {
	if e == nil || e.state == nil {
		return RuntimeHandlerExecutorStatus{}, ErrRuntimeHandlerExecutor
	}
	s := e.state
	ordinary, fanout := 0, 0
	if s.ordinary != nil {
		status, err := (&HandlerExecutor{state: s.ordinary}).Status()
		if err != nil {
			return RuntimeHandlerExecutorStatus{}, err
		}
		ordinary = status.Unsettled
	}
	if s.fanout != nil {
		status, err := (&FanoutHandlerExecutor{state: s.fanout}).Status()
		if err != nil {
			return RuntimeHandlerExecutorStatus{}, err
		}
		fanout = status.Unsettled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	config := s.catalog.profile.description.Config
	return RuntimeHandlerExecutorStatus{
		Accepting:         !s.admission.closed(),
		AutomaticRenewal:  s.renewing,
		HasOrdinary:       s.ordinary != nil,
		HasFanout:         s.fanout != nil,
		Capacity:          int(config.ExecutorCapacity),
		WorkerCapacity:    int(config.HandlerCapacity),
		Active:            s.active,
		OrdinaryActive:    s.roles[runtimeHandlerOrdinary],
		FanoutActive:      s.roles[runtimeHandlerFanout],
		ControlActive:     s.control,
		Unsettled:         s.admission.unsettled.Load() || ordinary != 0 || fanout != 0,
		OrdinaryUnsettled: ordinary,
		FanoutUnsettled:   fanout,
	}, nil
}

// Wait 业务作用：等待共同域当前全部业务、有效控制及日志真实结束，超时不交还仍有责任的permit。
// 参数说明：
// - ctx：本次等待预算，可无deadline；尚无调用的idle不构成未来启动屏障，完整停机须先StopAdmission。
// 返回：当前idle且无未决时成功，取消返回ctx错误；共同或角色未决返回ErrRuntimeHandlerUnsettled，不恢复准入或清除原账。
func (e *RuntimeHandlerExecutor) Wait(ctx context.Context) error {
	if e == nil || e.state == nil {
		return ErrRuntimeHandlerExecutor
	}
	if ctx == nil {
		return ErrLayoutContext
	}
	s := e.state
	s.mu.Lock()
	idle := s.idle
	s.mu.Unlock()
	select {
	case <-idle:
		status, err := e.Status()
		if err != nil {
			return err
		}
		if status.Unsettled {
			return ErrRuntimeHandlerUnsettled
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
