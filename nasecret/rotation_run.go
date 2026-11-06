package nasecret

import "context"

// Rotate 业务作用：在唯一轮换资格内准备全部受影响消费者，全部成功后顺序提交并推进完整材料代际。
// 参数说明：
// - ctx：比较、准备与首次Commit之前的共同取消预算；已进入同步提交后不再中断批次。
// - candidate：严格大于当前代号的完整有效材料；只借用并捕获句柄，不取得Destroy权。
// 返回：实际计数与发布事实；准备失败逆序Abort所有已交付候选，异常停止未来轮换并保留最后完整发布代，不伪称已提交消费者回滚。
func (r *SecretRotator) Rotate(ctx context.Context, candidate *SecretSnapshot) (report SecretRotationReport, err error) {
	if ctx == nil || r == nil || r.state == nil || candidate == nil {
		observeSecretRotation(1, false, ErrRotationInvalid, report)
		return report, ErrRotationInvalid
	}
	s := r.state
	if err := s.beginRotation(); err != nil {
		observeSecretRotation(1, false, err, report)
		return report, err
	}
	normal, callback := false, false
	pending := make([]PreparedSecretRotation, 0, len(s.participants))
	defer func() {
		if !normal {
			// 异常控制流先撤轮换资格，不能等待放弃资源或输出日志后仍允许新批次进入。
			s.failRotation()
			if callback {
				report.Uncertain++
			}
		}
		defer func() {
			s.mu.Lock()
			s.last = report
			s.mu.Unlock()
			observed := false
			defer func() {
				if !observed {
					s.failRotation()
				}
				s.endRotation()
			}()
			observedError := err
			if !normal || report.Uncertain != 0 {
				observedError = ErrRotationAbnormal
			}
			observeSecretRotation(1, normal && observedError == nil, observedError, report)
			observed = true
		}()
		// 所有尚未进入Commit的项仍有放弃责任；独立defer让某项Abort异常也不会跳过其余候选。
		s.abortRotation(pending, &report)
	}()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	s.mu.Lock()
	s.cancel = cancel
	stopped := s.stopped
	previous := s.current
	s.mu.Unlock()
	if stopped {
		cancel()
	}
	if err := call.Err(); err != nil {
		normal = true
		return report, err
	}
	frozen := *candidate
	before, next := previous.Snapshot(), frozen.Snapshot()
	report.PreviousGeneration = before.Generation
	report.CandidateGeneration = next.Generation
	if before.Destroyed || next.Destroyed || before.Generation == 0 || next.Generation == 0 {
		normal = true
		return report, ErrRotationInvalid
	}
	// 代际只可前进；材料字节相同仍可形成新的安全代际，不能恢复旧代操作资格。
	if next.Generation <= before.Generation {
		normal = true
		return report, ErrRotationGeneration
	}
	ids, err := frozen.ChangedIDs(call, &previous)
	if err != nil {
		normal = true
		return report, err
	}
	report.Changed = len(ids)
	changed := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		changed[id] = struct{}{}
	}
	for _, participant := range s.participants {
		affected := false
		for _, id := range participant.Secrets {
			if err := call.Err(); err != nil {
				normal = true
				return report, err
			}
			if _, found := changed[id]; found {
				affected = true
				break
			}
		}
		if !affected {
			continue
		}
		if err := call.Err(); err != nil {
			normal = true
			return report, err
		}
		// 每个回调获得独立句柄变量和变化列表，不能通过改写它们改变后续参与者的输入或最终发布身份。
		view := frozen
		changes := append([]string(nil), ids...)
		callback = true
		prepared, prepareErr := participant.Prepare(call, &view, changes)
		callback = false
		if validRotationChange(prepared) {
			pending = append(pending, prepared)
			report.Prepared++
		} else if prepareErr == nil {
			prepareErr = ErrRotationPrepare
		}
		// 先登记正常返回的对象再检查取消或错误，同时返回候选与错误也不能遗失Abort责任。
		if err := call.Err(); err != nil {
			normal = true
			return report, err
		}
		if prepareErr != nil {
			normal = true
			return report, ErrRotationPrepare
		}
	}
	secretLogger.Info("secret consumers prepared", "operation", "secret_rotation_prepared", "participants", report.Prepared, "changed", report.Changed)
	if err := call.Err(); err != nil {
		normal = true
		return report, err
	}
	if previous.Snapshot().Destroyed || frozen.Snapshot().Destroyed {
		normal = true
		return report, ErrRotationInvalid
	}
	s.mu.Lock()
	// 停止与首次提交在同一门禁裁决；取得提交资格后不再检查取消，避免留下半套消费者发布。
	if s.stopped {
		s.mu.Unlock()
		normal = true
		return report, ErrRotationStopped
	}
	s.committing = true
	s.mu.Unlock()
	for index, prepared := range pending {
		// 进入Commit即撤下Abort资格；异常无法证明该项没有发布，禁止用Abort冒充补偿。
		pending[index] = nil
		callback = true
		prepared.Commit()
		callback = false
		report.Committed++
	}
	s.mu.Lock()
	// 全部消费者正常提交后才发布完整材料身份；独立消费者指针仍不是一个CPU原子事务。
	s.current = frozen
	s.committing = false
	report.Published = true
	s.mu.Unlock()
	normal = true
	return report, nil
}

// beginRotation 业务作用：立即取得唯一轮换名额，不把并发请求排入无界等待队列。
// 参数说明: 无。
// 返回：成功后名额保留到真实回调、Abort与终态日志全部结束，停止或忙时拒绝。
func (s *secretRotatorState) beginRotation() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ErrRotationStopped
	}
	if s.active {
		return ErrRotationBusy
	}
	s.active = true
	s.done = make(chan struct{})
	return nil
}

// failRotation 业务作用：在回调或观测异常时先进入永久保护态，阻止不确定消费者状态继续接收新轮换。
// 参数说明: 无。
// 返回：无日志I/O；保持已经发布的材料事实，不回滚消费者，不遗失当前实际责任。
func (s *secretRotatorState) failRotation() {
	s.mu.Lock()
	s.stopped = true
	s.failed = true
	s.mu.Unlock()
}

// endRotation 业务作用：在真实动作与终态日志结束后归还唯一名额并解除等待。
// 参数说明: 无。
// 返回：无外部回调或日志，不重新开放已经停止的协调器。
func (s *secretRotatorState) endRotation() {
	s.mu.Lock()
	s.active = false
	s.committing = false
	s.cancel = nil
	close(s.done)
	s.mu.Unlock()
}

// abortRotation 业务作用：逆序放弃所有尚未进入提交的已准备候选，保持异常分支的完整回收机会。
// 参数说明：
// - pending：登记顺序与Prepare顺序一致，nil项表示已经进入Commit，不能放弃。
// - report：本次唯一执行者持有的实际计数。
// 返回：全部有效项都获得一次Abort调用；某项异常不跳过其余项，原控制流继续传播。
func (s *secretRotatorState) abortRotation(pending []PreparedSecretRotation, report *SecretRotationReport) {
	for _, prepared := range pending {
		if prepared != nil {
			defer s.abortRotationChange(prepared, report)
		}
	}
}

// abortRotationChange 业务作用：记录一个候选的真实放弃结论，异常前先保留结果不确定及停止资格。
// 参数说明：
// - prepared：未提交且必须由本批次放弃一次的候选。
// - report：唯一执行者的实际计数，异常不冒充成功放弃。
// 返回：正常完成计Aborted；异常计Uncertain并进入保护态，回调须自行保留未完成资源责任。
func (s *secretRotatorState) abortRotationChange(prepared PreparedSecretRotation, report *SecretRotationReport) {
	normal := false
	defer func() {
		if !normal {
			report.Uncertain++
			s.failRotation()
		}
	}()
	prepared.Abort()
	normal = true
	report.Aborted++
}
