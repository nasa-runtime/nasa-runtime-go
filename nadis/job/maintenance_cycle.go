package job

import (
	"context"
	"time"
)

type maintenanceCycle struct {
	ctx                    context.Context
	index                  int
	first                  bool
	done                   chan struct{}
	cancel                 context.CancelFunc
	schedule               *ScheduleScanResult
	visible                *VisiblePromotionResult
	recovery               *RunRecoveryScanResult
	err                    error
	abnormal               bool
	allPhases              bool
	visibleReadUnavailable bool
	retryDelay             time.Duration
}

// maintenanceProtection 业务作用：在短锁内合并本loop与私有子owner已经发布的保护，使低层日志堵塞不能掩盖停止或未知。
// 参数说明: 无。
// 返回：准入关闭与未解决事实，不输出日志、不清账或推断业务已经结束。
func (s *maintenanceLoopState) maintenanceProtection() (bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.schedule.mu.Lock()
	defer s.schedule.mu.Unlock()
	s.recovery.mu.Lock()
	defer s.recovery.mu.Unlock()
	return s.admission.closed() || s.stopped || s.schedule.stopped || s.recovery.stopped, s.unsettled || s.schedule.unsettled || s.recovery.unsettled
}

// maintenanceAdmission 业务作用：在进入下一持久阶段前复验原loop准入，阻止停止后从已完成阶段继续推进后续写入。
// 参数说明：
// - ctx：当前分片轮次共享的总预算。
// 返回：当前允许继续时nil，停止或预算失效固定拒绝，不取消或抹去已经完成的前序事实。
func (s *maintenanceLoopState) maintenanceAdmission(ctx context.Context) error {
	if closed, _ := s.maintenanceProtection(); closed {
		return ErrMaintenanceLoopStopped
	}
	return layoutCallContext(ctx)
}

// startMaintenanceCycle 业务作用：保留唯一实际分片轮次，把可能阻塞的启动日志与所有持久阶段交给可真实join的固定调用。
// 参数说明：
// - parent：只继承生命期值，父取消由主控先关门再通知。
// - index：原冻结shards中的位置，不接受外部分片或路由替换。
// 返回：已受理且最多30秒总预算的唯一调用；停止后不建立新实际周期。
func (s *maintenanceLoopState) startMaintenanceCycle(parent context.Context, index int) (*maintenanceCycle, error) {
	s.mu.Lock()
	if s.stopped || s.admission.closed() {
		s.mu.Unlock()
		return nil, ErrMaintenanceLoopStopped
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), MaxLayoutCallTimeout)
	call := &maintenanceCycle{
		ctx:    ctx,
		index:  index,
		first:  s.attempts == 0,
		done:   make(chan struct{}),
		cancel: cancel,
	}
	s.calling, s.cancel = true, cancel
	s.attempts = maintenanceCount(s.attempts, 1)
	s.mu.Unlock()
	go s.executeMaintenanceCycle(ctx, call)
	return call, nil
}

// executeMaintenanceCycle 业务作用：同步承担调度、可见提升、普通恢复及其日志，真实Goexit也发布唯一完成通知。
// 参数说明：
// - ctx：整轮共享的实际预算，不为各阶段重新计时。
// - call：本调用独占的固定结果槽，done前不交给主控读取。
// 返回：只在全部低层及本轮日志退出后关闭done；异常先保护，不伪造完整轮次或丢弃前序已知回执。
func (s *maintenanceLoopState) executeMaintenanceCycle(ctx context.Context, call *maintenanceCycle) {
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			call.err, call.abnormal = ErrMaintenanceLoopUnknown, true
			s.recordMaintenanceFailure(call.err)
			s.stopMaintenanceLoop(true)
		}
		closed, pending := s.maintenanceProtection()
		observation := call.err
		readFailure := len(s.readRetry) != 0 && call.retryableMaintenanceRead()
		if call.err != nil && call.err != ErrSourceBusy {
			if closed && !pending && (readFailure || call.err == ErrMaintenanceLoopStopped || call.err == ErrScheduleScannerStopped || call.err == ErrRunRecoveryScannerStopped) {
				observation = nil
			}
			if readFailure && !closed && !pending {
				call.retryDelay = s.recordMaintenanceReadFailure(call.index)
			}
			if observation != nil && call.retryDelay == 0 {
				s.recordMaintenanceFailure(call.err)
				s.stopMaintenanceLoop(false)
			}
		}
		if call.err == nil {
			s.recoverMaintenanceRead(call.index)
			s.recoverMaintenanceLoop(3)
		}
		s.observeMaintenanceLoop(observation, false)
		close(call.done)
	}()
	if call.first {
		s.recoverMaintenanceLoop(1)
		jobLogger.Info("RedisJob maintenance loop started", "source_id", s.profile.layout.source.id, "layout_id", s.profile.layout.id, "loop_id", s.id, "operation", "maintenance_loop", "shards", len(s.shards))
	}
	call.err = s.maintenanceAdmission(ctx)
	if call.err == nil {
		call.schedule, call.err = (&ScheduleScanner{state: s.schedule}).ScanOnce(ctx, s.shards[call.index])
	}
	if call.err == nil {
		call.err = s.maintenanceAdmission(ctx)
		if call.err == nil {
			limit := min(s.profile.description.Config.ScanBatchSize, MaxVisiblePromotionCandidates)
			call.visible, call.err = (&RuntimeProfile{state: s.profile}).promoteObservedVisible(ctx, s.shards[call.index], limit,
				func(result *VisiblePromotionResult, err error, readUnavailable bool) {
					call.visibleReadUnavailable = readUnavailable
					s.acceptMaintenanceVisible(result, err)
				})
		}
	}
	if call.err == nil {
		call.err = s.maintenanceAdmission(ctx)
		if call.err == nil {
			limit := min(uint32(s.profile.description.Config.ScanBatchSize), uint32(MaxRunDueScanItems))
			call.recovery, call.err = (&RunRecoveryScanner{state: s.recovery}).ScanOnce(ctx, s.shards[call.index], limit)
		}
	}
	call.allPhases = call.err == nil
	completed = true
}

// acceptMaintenanceVisible 业务作用：在原可见提交的最终日志之前保护本loop，未知或保护拒绝不能被后续租约阶段覆盖。
// 参数说明：
// - result：原严格解释的完整可见回执，未知时为空，不交付任何部分条目。
// - err：原可见提交的固定类别，不记录其原文。
// 返回：未知保留Unsettled并先关子准入，完整保护拒绝只关闭；读取失败与来源压力不伪装成已发布。
func (s *maintenanceLoopState) acceptMaintenanceVisible(result *VisiblePromotionResult, err error) {
	if err == ErrVisiblePromotionUnknown {
		s.mu.Lock()
		// Dispatch可能已经创建，必须先关闭后续阶段并保留待核对事实，不能等待日志或用新计划覆盖。
		s.unsettled = true
		s.mu.Unlock()
		s.recordMaintenanceFailure(err)
		s.stopMaintenanceLoop(false)
	} else if err == ErrVisiblePromotionRejected {
		s.recordMaintenanceFailure(err)
		s.stopMaintenanceLoop(false)
	}
}

// acceptMaintenanceCycle 业务作用：实际周期与其日志结束后才清Calling，并累计各阶段完整事实及有界来源压力。
// 参数说明：
// - call：done已经关闭的唯一调用，不再被实际worker改写。
// 返回：更新饱和计数与下一原分片等待；Unknown不计为完整阶段，不清未知、不重发原命令。
func (s *maintenanceLoopState) acceptMaintenanceCycle(call *maintenanceCycle) {
	closed, pending := s.maintenanceProtection()
	delay := s.maintenanceDelay(call)
	if call.retryDelay != 0 {
		delay = call.retryDelay
	}
	s.mu.Lock()
	s.calling, s.cancel = false, nil
	s.unsettled = s.unsettled || pending
	if call.schedule != nil {
		v := call.schedule.description
		s.created = maintenanceCount(s.created, uint64(v.Created))
		s.adopted = maintenanceCount(s.adopted, uint64(v.Adopted))
	}
	if call.visible != nil && call.visible.description != nil {
		s.promoted = maintenanceCount(s.promoted, uint64(call.visible.description.Promoted))
	}
	if call.recovery != nil {
		s.recovered = maintenanceCount(s.recovered, uint64(call.recovery.description.Recovered))
	}
	if call.allPhases {
		s.cycles = maintenanceCount(s.cycles, 1)
		s.busyRounds = 0
		s.busyUntil = time.Time{}
	}
	budgetExhausted := false
	if call.err == ErrSourceBusy && !closed && !pending {
		s.busyRounds++
		budgetExhausted = s.busyRounds >= MaxMaintenanceSourceBusyRounds
		config := s.profile.description.Config
		millis := config.MinScanIntervalMillis
		for round := 1; round < s.busyRounds; round++ {
			if millis > config.MaxScanIntervalMillis/2 {
				millis = config.MaxScanIntervalMillis
				break
			}
			millis *= 2
		}
		delay = time.Duration(min(config.MaxScanIntervalMillis, millis)) * time.Millisecond
		s.busyUntil = time.Now().Add(delay)
	}
	s.nextPoll[call.index] = time.Now().Add(delay)
	s.mu.Unlock()
	if budgetExhausted {
		// 只有完整已知来源压力可新读下一轮，连续预算用尽仍须关闭，不能无限制造后台恢复责任。
		s.recordMaintenanceFailure(ErrMaintenanceSourceBudget)
		s.stopMaintenanceLoop(false)
	}
}

// maintenanceDelay 业务作用：只用完整已知阶段的Redis提示选择本地有界等待，不把提示转为租约或发布权限。
// 参数说明：
// - call：已经真实退出的原分片周期，可能只包含前序完整阶段。
// 返回：MinScan至MaxScan之间的等待，已有工作或仍到期时保持最短间隔，空闲时不热轮询。
func (s *maintenanceLoopState) maintenanceDelay(call *maintenanceCycle) time.Duration {
	config := s.profile.description.Config
	millis := config.MaxScanIntervalMillis
	hint := func(now, next int64, hasNext bool) {
		if hasNext {
			millis = min(millis, max(config.MinScanIntervalMillis, next-now))
		}
	}
	if call.schedule != nil {
		v, h := call.schedule.description, call.schedule.hint
		if !v.NamespacePaused {
			hint(h.now, h.next, h.hasNext)
		}
		if v.Created != 0 || v.Adopted != 0 || v.RecomputePending {
			millis = config.MinScanIntervalMillis
		}
	}
	if call.visible != nil && call.visible.description != nil {
		v := call.visible.description
		hint(v.RedisNow, v.NextVisibleAt, v.HasNext)
		if v.Promoted != 0 {
			millis = config.MinScanIntervalMillis
		}
	}
	if call.recovery != nil {
		v := call.recovery.description
		hint(v.RedisNow, v.NextDueAt, v.HasNext)
		if v.Recovered != 0 {
			millis = config.MinScanIntervalMillis
		}
	}
	return time.Duration(min(config.MaxScanIntervalMillis, max(config.MinScanIntervalMillis, millis))) * time.Millisecond
}

// maintenanceCount 业务作用：累计长期循环的完整确认数量时饱和，避免计数回绕伪装为更少的持久事实。
// 参数说明：
// - current：已有固定计数。
// - addition：本周期完整确认的非负数量。
// 返回：饱和加法，不改变真实责任、未知账本或发布顺序。
func maintenanceCount(current, addition uint64) uint64 {
	if addition > ^uint64(0)-current {
		return ^uint64(0)
	}
	return current + addition
}

// recordMaintenanceFailure 业务作用：保留首个固定终止原因，不按任务、分片或原始错误建立历史列表。
// 参数说明：
// - err：既有组件的固定错误或有界组合，不输出正文。
// 返回：首次故障被保留，重复不覆盖；正常来源压力由独立连续预算承担。
func (s *maintenanceLoopState) recordMaintenanceFailure(err error) {
	if err == nil || err == ErrSourceBusy {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}
