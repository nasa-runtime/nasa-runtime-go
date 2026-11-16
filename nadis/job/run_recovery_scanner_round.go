package job

import "context"

// scanRunRecovery 业务作用：按原到期索引顺序核对普通Run与冻结本地声明，再逐个提交仍须原子复验的恢复意图。
// 参数说明：
// - ctx：整轮共享的存活总预算。
// - shard：本轮明确原分片。
// - limit：原到期索引的候选上限。
// - progress：仅本调用持有的完整计数和恢复发布责任。
// 返回：全部候选处理或固定失败，缺席和不属于本地普通恢复范围只忽略，不清索引、启动新Handler或隐式重试。
func (s *runRecoveryScannerState) scanRunRecovery(ctx context.Context, shard, limit uint32, progress *runRecoveryProgress) error {
	l := &Layout{state: s.profile.layout}
	if err := s.recoveryScanAdmission(); err != nil {
		return err
	}
	snapshot, err := l.ScanLeasesDue(ctx, shard, limit)
	if err != nil {
		return err
	}
	s.recoverRecoveryScan(7)
	view := snapshot.description
	progress.view.Candidates = len(view.Entries)
	progress.view.RedisNow, progress.view.HasNext, progress.view.NextDueAt = view.RedisNow, view.HasNext, view.NextDueAt
	for _, entry := range view.Entries {
		if err := s.recoveryScanAdmission(); err != nil {
			return err
		}
		if err := layoutCallContext(ctx); err != nil {
			return err
		}
		record, err := l.ReadRun(ctx, shard, entry.RunID)
		if err != nil {
			return err
		}
		progress.view.Inspected++
		if record == nil {
			progress.view.Ignored++
			continue
		}
		declaration := s.declarations[record.description.JobName]
		if declaration == nil || record.description.State != StateRunning || record.description.FanoutID != "" {
			// 索引存在不授予恢复权限，非本地普通运行中候选保留给其原协议owner处理。
			progress.view.Ignored++
			continue
		}
		if err := s.recoveryScanAdmission(); err != nil {
			return err
		}
		p := &RuntimeProfile{state: s.profile}
		request, err := p.NewRunRecoverRequest(&ExecutorDeclaration{state: declaration}, entry.RunID)
		if err != nil {
			return err
		}
		// 从进入恢复调用开始保留可能撤旧owner的责任，只有真实完整结局才能解除，取消不能伪造未提交。
		progress.publicationPending = true
		result, commandErr := p.recoverObservedRun(ctx, request, s.acceptRecoveryObservation)
		if commandErr != ErrRunRecoverUnknown {
			progress.publicationPending = false
		}
		if commandErr != nil && commandErr != ErrRunRecoverRejected {
			return commandErr
		}
		if result == nil || result.description == nil {
			// 缺少完整回执不能生成确认计数，即使内部调用错误地给出nil错误也必须保留未知保护。
			s.acceptRecoveryObservation(nil, ErrRunRecoverUnknown)
			return ErrRunRecoverUnknown
		}
		code := result.description.Code
		progress.counts[int(code)-1]++
		progress.view.Confirmed++
		switch code {
		case RunRecoverOK:
			progress.view.Recovered++
		case RunRecoverStale:
			progress.view.Stale++
		case RunRecoverNotDue:
			progress.view.NotDue++
		default:
			progress.view.Rejected++
			return ErrRunRecoveryScannerRejected
		}
	}
	return layoutCallContext(ctx)
}

// acceptRecoveryObservation 业务作用：在原恢复日志之前发布未知或持久保护，防止输出阻塞掩盖已关闭的恢复准入。
// 参数说明：
// - result：原严格解析的完整回执，未知时为空。
// - err：原恢复的固定结局，不记录正文或业务材料。
// 返回：短锁内只关闭准入及保留未决；完整STALE和NOT_DUE不关闭，不延长租约、恢复执行权或取消其它owner。
func (s *runRecoveryScannerState) acceptRecoveryObservation(result *RunRecoverResult, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == ErrRunRecoverUnknown {
		// 撤权命令可能已经生效，必须在任何日志之前禁止后续恢复并保留持久核对责任。
		s.admission.close()
		s.stopped, s.unsettled = true, true
		return
	}
	if result != nil && result.description != nil {
		code := result.description.Code
		if code != RunRecoverOK && code != RunRecoverStale && code != RunRecoverNotDue {
			// 合同、存储、时钟或fencing证据不成立时不能继续处理其它候选，完整拒绝仍不是未知副作用。
			s.admission.close()
			s.stopped = true
		}
	}
}
