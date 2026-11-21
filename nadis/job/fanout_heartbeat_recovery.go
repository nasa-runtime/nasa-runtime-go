package job

import (
	"errors"
	"time"
)

// reserveFanoutRecovery 业务作用：在原Registry和loop同锁内保留唯一实际恢复责任，完整DRAINING事实不能由意图或候选ACK替代。
// 参数说明：
// - call：已在锁外建立原调用及旧预算上下文的私有恢复材料。
// 返回：实际Calling责任已保留或固定拒绝；不发送命令、不撤权其它健康owner，也不建立等待队列。
func (s *heartbeatLoopState) reserveFanoutRecovery(call *fanoutHeartbeatRecovery) error {
	r := s.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.recoverable || !s.active || s.stopped || s.explicitDrain || r.heartbeatLoop != s {
		return ErrHeartbeatLoopStopped
	}
	if s.calling || s.recovery != nil || r.active {
		return ErrHeartbeatLoopBusy
	}
	if err := r.checkLivenessLocked(time.Now()); err != nil {
		return err
	}
	// 临时断线必须已完整发布DRAINING，未决或仅本地意图不能作为恢复ACTIVE的权威起点。
	if !s.lost || s.intent != ExecutorDraining || r.confirmedState != "DRAINING" ||
		r.registrationUncertain || r.pendingHeartbeat != nil || r.unregistered || r.heartbeatBinding == nil {
		return ErrHeartbeatLoopUnconfirmed
	}
	confirmed, fanout := 0, 0
	for _, declaration := range r.declarations {
		if _, retired := r.retiredCapabilities[declaration]; retired {
			continue
		}
		if _, ok := r.confirmedWorkers[declaration]; !ok {
			return ErrHeartbeatLoopUnconfirmed
		}
		confirmed++
		if _, ok := r.confirmedFanout[declaration]; ok {
			fanout++
		}
	}
	if confirmed == 0 || fanout == 0 || call.ctx.Err() != nil {
		return ErrHeartbeatLoopUnconfirmed
	}
	sub := call.subscription
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if sub == s.subscription || sub.status.Generation <= s.generation || !sub.currentGenerationLocked(sub.status.Generation) {
		return ErrFanoutSubscriptionUnavailable
	}
	call.generation, call.inflight = sub.status.Generation, s.inflight
	call.expectedRevision, call.binding = r.confirmedRevision, r.heartbeatBinding
	// 先取得唯一Calling责任，再唤醒主控；普通周期不能与恢复请求并行推进同一revision。
	s.recovery, s.calling = call, true
	if s.recoveryAttempts < ^uint64(0) {
		s.recoveryAttempts++
	}
	if s.attempts < ^uint64(0) {
		s.attempts++
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return nil
}

// authorizeFanoutRecoveryLocked 业务作用：为唯一原恢复责任复验临时排干、当前修订及候选真实代次，公开ACTIVE请求不能获得该证明。
// 参数说明：
// - call：监督器原样保留的私有恢复责任，不能由公开描述重建。
// 返回：原owner和同一候选仍有效时true；调用方持Registry.mu，内部仅按loop及session顺序取短锁，不访问网络或日志。
func (r *executorRegistryState) authorizeFanoutRecoveryLocked(call *fanoutHeartbeatRecovery) bool {
	if call == nil || call.loop == nil || r.heartbeatLoop != call.loop {
		return false
	}
	s := call.loop
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.recoverable || s.recovery != call || !s.calling || s.stopped || s.explicitDrain || !s.lost ||
		s.intent != ExecutorDraining || r.registrationUncertain || r.pendingHeartbeat != nil || r.unregistered ||
		r.confirmedState != "DRAINING" || r.confirmedRevision != call.expectedRevision || r.heartbeatBinding != call.binding || call.ctx.Err() != nil {
		return false
	}
	sub := call.subscription
	sub.mu.Lock()
	defer sub.mu.Unlock()
	return sub != s.subscription && call.generation > s.generation && sub.currentGenerationLocked(call.generation)
}

// adoptFanoutRecovery 业务作用：在完整ACTIVE回执和全部诊断真实返回后，原子交接新订阅代次与新业务资格。
// 参数说明：
// - call：仍持唯一实际恢复责任的原候选。
// - result：原Raw心跳交付的完整持久事实。
// 返回：最终采用成功为true；过期、取消、永久排干、候选失效或不完整确认保持原排干，不丢弃已知ACTIVE事实。
func (s *heartbeatLoopState) adoptFanoutRecovery(call *fanoutHeartbeatRecovery, result ExecutorHeartbeatResult) (bool, error) {
	r := s.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := r.checkLivenessLocked(time.Now()); err != nil {
		return false, err
	}
	if r.heartbeatLoop != s || s.recovery != call || s.stopped || s.explicitDrain {
		return false, ErrHeartbeatLoopStopped
	}
	if call.ctx.Err() != nil {
		return false, call.ctx.Err()
	}
	if result.Code != ExecutorHeartbeatOK || result.HeartbeatRevision != call.expectedRevision+1 ||
		r.confirmedRevision != result.HeartbeatRevision || r.confirmedState != call.effectiveState || r.pendingHeartbeat != nil || r.active || r.registrationUncertain || r.unregistered {
		return false, ErrHeartbeatLoopUnconfirmed
	}
	if call.effectiveState == "FANOUT_UNREADY" {
		return false, ErrFanoutHeartbeatRecoveryHeld
	}
	if call.effectiveState != "ACTIVE" {
		return false, ErrHeartbeatLoopUnconfirmed
	}
	sub := call.subscription
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if call.generation <= s.generation || !sub.currentGenerationLocked(call.generation) {
		return false, ErrFanoutSubscriptionUnavailable
	}
	// ACTIVE确认与本地引用在同一控制临界区发布；永久停止必须取得同锁，旧代次不能被再次开放。
	s.subscription, s.generation = sub, call.generation
	s.lost, s.lossReported, s.intent = false, false, ExecutorActive
	if s.recovered < ^uint64(0) {
		s.recovered++
	}
	return true, nil
}

// finishFanoutRecovery 业务作用：只在同步恢复及全部defer真实退出时发布完成，异常日志不抹掉已完整确认的修订或虚构持久Unknown。
// 参数说明：
// - call：唯一实际恢复责任，主控通过done取得结果。
// - result：调用方已知回执及采用事实。
// - err：本次固定错误和原上下文取消。
// - completed：正常逻辑及诊断已经结束的标记。
// 返回：保存结果、已确认计数及未决事实，最后关闭done；Registry owner由主控继续持有到真实接收完成通知。
func (s *heartbeatLoopState) finishFanoutRecovery(call *fanoutHeartbeatRecovery, result *FanoutHeartbeatRecoveryResult, err *error, completed *bool) {
	if !*completed {
		_ = recover()
		*err, call.abnormal = ErrHeartbeatLoopUnknown, true
	}
	r := s.registry
	r.mu.Lock()
	s.mu.Lock()
	if call.receiptKnown {
		result.Heartbeat = call.receipt
		result.EffectiveState = call.effectiveState
	}
	if r.registrationUncertain || r.pendingHeartbeat != nil && !call.receiptKnown {
		s.unsettled = true
	}
	// Raw先于诊断发布连续确认；即使诊断Goexit未能把回执交到调用栈，也只能保留该已知事实。
	known := call.receiptKnown && call.receipt.Code == ExecutorHeartbeatOK
	if known {
		if s.acknowledged < ^uint64(0) {
			s.acknowledged++
		}
		if s.recoveryAcknowledged < ^uint64(0) {
			s.recoveryAcknowledged++
		}
		s.lastRevision = call.receipt.HeartbeatRevision
	}
	call.result, call.err = *result, *err
	s.calling = false
	close(call.done)
	s.mu.Unlock()
	r.mu.Unlock()
}

// currentFanoutRecovery 业务作用：取得当前唯一恢复责任的稳定引用，主控只在done关闭后读取其完成槽。
// 参数说明: 无。
// 返回：当前责任或nil，不清理调用、不访问网络或输出诊断。
func (s *heartbeatLoopState) currentFanoutRecovery() *fanoutHeartbeatRecovery {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recovery
}

// acceptFanoutRecovery 业务作用：由唯一主控收取真实恢复完成通知，已知候选拒绝继续排干，未知或失权停止整个owner。
// 参数说明：
// - call：done已经关闭的原恢复责任。
// 返回：可继续串行心跳时nil；真正未知、异常、失权或其它不可继续结局为固定失败，不重发原请求。
func (s *heartbeatLoopState) acceptFanoutRecovery(call *fanoutHeartbeatRecovery) error {
	r := s.registry
	r.mu.Lock()
	s.mu.Lock()
	if s.recovery != call {
		s.mu.Unlock()
		r.mu.Unlock()
		return ErrHeartbeatLoopUnknown
	}
	s.recovery = nil
	unsettled, stopped := s.unsettled, s.stopped
	expired, withdrawn := r.authorityExpired, r.withdrawn
	failure, abnormal, cancelled := call.err, call.abnormal, call.cancelled
	// 真实结果收取后只保留不可再授权的封闭证明，未决原请求不能长期保留宿主上下文或旧订阅资源。
	call.loop, call.subscription, call.binding, call.request = nil, nil, nil, nil
	call.ctx, call.cancel, call.err = nil, nil, nil
	call.result = FanoutHeartbeatRecoveryResult{}
	s.mu.Unlock()
	r.mu.Unlock()
	if unsettled {
		return errors.Join(failure, ErrHeartbeatLoopUnsettled)
	}
	if abnormal {
		return ErrHeartbeatLoopUnknown
	}
	if expired {
		return ErrExecutorAuthorityExpired
	}
	if stopped {
		return nil
	}
	if withdrawn {
		return errors.Join(failure, ErrExecutorWithdrawn)
	}
	if failure == nil || failure == ErrFanoutSubscriptionUnavailable || failure == ErrFanoutHeartbeatRecoveryHeld || failure == ErrHeartbeatLoopStopped || failure == ErrSourceBusy || cancelled {
		return nil
	}
	return failure
}

// observeFanoutRecoveryReceipt 业务作用：在最终资格交接前记录原心跳回执或有限失败，慢诊断仍处于实际恢复责任内。
// 参数说明：
// - result：原Raw心跳事实，OK只证明持久确认，不宣称本地已恢复。
// - effectiveState：私有回复的实际发布状态，成功仅接受固定ACTIVE或FANOUT_UNREADY。
// - err：固定恢复阶段结局，不输出底层错误或请求材料。
// 返回：最多一条锁外诊断；未知沿有限ERROR，已知拒绝沿有限WARN，正常回执为INFO。
func (s *heartbeatLoopState) observeFanoutRecoveryReceipt(result ExecutorHeartbeatResult, effectiveState string, err error) {
	if err == nil && result.Code == ExecutorHeartbeatOK {
		for _, index := range []int{0, 1} {
			if decision := s.recoveryEvents[index].Recovery(); decision.Emit {
				jobLogger.Info("RedisJob fanout recovery receipt diagnostics recovered", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "fanout_heartbeat_recovery", "reason_index", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		jobLogger.Info("RedisJob fanout recovery heartbeat receipt confirmed", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "fanout_heartbeat_recovery", "state", effectiveState)
		return
	}
	index, reason := 0, "not_adopted"
	if errors.Is(err, ErrExecutorHeartbeatUnknown) || errors.Is(err, ErrHeartbeatLoopUnknown) {
		index, reason = 1, "unknown"
	}
	if decision := s.recoveryEvents[index].Failure(); decision.Emit {
		if index == 1 {
			jobLogger.Error("RedisJob fanout recovery heartbeat refused", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "fanout_heartbeat_recovery", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		} else {
			jobLogger.Warn("RedisJob fanout recovery heartbeat refused", "source_id", s.registry.profile.layout.source.id, "layout_id", s.registry.profile.layout.id, "loop_id", s.id, "operation", "fanout_heartbeat_recovery", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
