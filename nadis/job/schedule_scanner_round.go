package job

import "context"

// scanScheduleRounds 业务作用：按冻结重算上限连接只读候选、完整计划和逐批发布，明确区分完整拒绝与可能部分写入。
// 参数说明：
// - ctx：所有轮次共享的存活总预算。
// - shard：原明确调度分片。
// - progress：本调用独占的已确认计数及发布责任，不交给外部改写。
// 返回：正常结束、重算预算耗尽或固定错误；唯有明确NEED_RECOMPUTE允许新读，未知发布保留pending供外层先关闭准入。
func (s *scheduleScannerState) scanScheduleRounds(ctx context.Context, shard uint32, progress *scheduleScanProgress) error {
	p := &RuntimeProfile{state: s.profile}
	l := &Layout{state: s.profile.layout}
	config := s.profile.description.Config
	scanLimit := min(uint32(config.ScanBatchSize), uint32(MaxScheduleScanItems))
	batchLimit := min(uint32(config.ScanBatchSize), uint32(MaxDueBatchItems))
	for round := int32(0); round < config.NeedRecomputeMaxRetries; round++ {
		if err := s.scheduleAdmission(); err != nil {
			return err
		}
		snapshot, err := l.ScanScheduleDue(ctx, shard, scanLimit)
		if err != nil {
			return err
		}
		view := snapshot.description
		progress.hint = scheduleScanHint{
			now:     view.RedisNow,
			next:    view.NextFireAt,
			hasNext: view.HasNext,
		}
		progress.view.Rounds++
		progress.view.Candidates += len(view.Entries)
		// 暂停只改变本轮准入观察，不推进持久score或生成必然被拒绝的触发请求。
		if view.NamespaceState != DefinitionEnabled {
			progress.view.NamespacePaused = true
			progress.view.RecomputePending = false
			return nil
		}
		plans, err := s.scheduleRoundPlans(ctx, view, progress)
		if err != nil {
			return err
		}
		needRecompute := false
		for len(plans) > 0 {
			if err := s.scheduleAdmission(); err != nil {
				return err
			}
			// 候选读取可以大于单次原子发布预算，分批保留各次已确认结果和原重算门禁。
			batch, remaining := schedulePlanChunk(plans, batchLimit)
			frozen, err := s.profile.duePlansBatchPlan(batch)
			if err != nil {
				return err
			}
			// 进入发布调用后，异常退出可能让已有持久事实无法交付；完整已知回复才能解除该责任。
			progress.publicationPending = true
			reply, commandErr := p.state.submitObservedDueBatch(ctx, frozen, func(reply DueBatchResult, commandErr error) {
				if commandErr == ErrDueBatchUnknown {
					// 低层日志尚未开始，先发布未知保护，日志阻塞期间也不能显示为继续接受新轮次。
					s.mu.Lock()
					s.admission.close()
					s.stopped, s.unsettled = true, true
					s.mu.Unlock()
					return
				}
				for _, item := range reply.Items {
					if item.Code == DueFireSourceMismatch || item.Code == DueFireDefinitionMismatch || item.Code == DueFireStorageMismatch || item.Code == DueFireClockMismatch {
						s.mu.Lock()
						s.admission.close()
						s.stopped = true
						s.mu.Unlock()
						return
					}
				}
			})
			if commandErr != ErrDueBatchUnknown {
				progress.publicationPending = false
			}
			if commandErr != nil && commandErr != ErrDueBatchRejected {
				return commandErr
			}
			protected := false
			for _, item := range reply.Items {
				progress.counts[int(item.Code)-1]++
				progress.view.Submitted++
				switch item.Code {
				case DueFireCreated:
					progress.view.Created++
				case DueFireAdopted:
					progress.view.Adopted++
				case DueFireSkipped:
					progress.view.Skipped++
				case DueFireNeedRecompute:
					needRecompute = true
				case DueFireSourceMismatch, DueFireDefinitionMismatch, DueFireStorageMismatch, DueFireClockMismatch:
					protected = true
				}
			}
			progress.view.RecomputePending = needRecompute
			if protected {
				// 合同或存储证据不成立时停止后续批次，完整同批已确认事实仍保留，不能用重算掩盖保护拒绝。
				s.mu.Lock()
				s.admission.close()
				s.stopped = true
				s.mu.Unlock()
				return ErrScheduleScannerRejected
			}
			if needRecompute {
				// 旧计划不能继续拼接；重新读取权威score与时刻，再计算下一轮有界计划。
				break
			}
			plans = remaining
		}
		if !needRecompute {
			progress.view.RecomputePending = false
			return nil
		}
	}
	return nil
}

// scheduleRoundPlans 业务作用：先完整计算所有本地可解释候选并核对累计项数，再允许本轮第一次持久发布。
// 参数说明：
// - ctx：整次扫描预算，逐项计算都使用同一取消与期限。
// - scan：已核对来源、分片、排序和权威时刻的原候选快照。
// - progress：本次已确认观察计数，不包含尚未提交的计划项。
// 返回：按候选原序排列的私有计划；缺本地声明、非自动定义或修订不同只忽略，任一计算或累计预算失败均不交付部分计划。
func (s *scheduleScannerState) scheduleRoundPlans(ctx context.Context, scan *ScheduleDueDescription, progress *scheduleScanProgress) ([]DuePlanSlice, error) {
	plans := make([]DuePlanSlice, 0, len(scan.Entries))
	total := 0
	for _, entry := range scan.Entries {
		if err := s.scheduleAdmission(); err != nil {
			return nil, err
		}
		definition := s.definitions[entry.JobName]
		if definition == nil || definition.description.DefinitionRevision != entry.DefinitionRevision || definition.description.Trigger == TriggerFanoutOnly || definition.description.ScheduleType == ScheduleManual {
			// 没有相同本地自动合同就没有计算下一时刻的依据，持久候选保留供具备声明的节点处理。
			progress.view.Ignored++
			continue
		}
		progress.view.ScheduleLagMillis = max(progress.view.ScheduleLagMillis, scan.RedisNow-entry.LogicalFireAt)
		plan, err := (&RuntimeProfile{state: s.profile}).PlanDue(ctx, &Definition{state: definition}, entry.LogicalFireAt, scan.RedisNow)
		if err != nil {
			return nil, err
		}
		count := len(plan.state.description.Items)
		if count > MaxScheduleRoundItems-total {
			return nil, ErrScheduleRoundLimit
		}
		total += count
		plans = append(plans, DuePlanSlice{
			Plan:  plan,
			Count: uint32(count),
		})
	}
	return plans, nil
}

// schedulePlanChunk 业务作用：按总项预算拆出一个显式同序片段集合，跨任务边界不丢失原计划offset和未来尾项语义。
// 参数说明：
// - plans：已完整冻结且总项数有界的剩余原序计划片段。
// - limit：1至256的本profile冻结批量。
// 返回：最多limit项的下一批及独立剩余片段；不排序、不重算、不修改原输入切片或公开计划。
func schedulePlanChunk(plans []DuePlanSlice, limit uint32) ([]DuePlanSlice, []DuePlanSlice) {
	batch := make([]DuePlanSlice, 0, min(len(plans), int(limit)))
	remaining := append([]DuePlanSlice(nil), plans...)
	for len(remaining) > 0 && limit > 0 {
		part := remaining[0]
		count := min(part.Count, limit)
		batch = append(batch, DuePlanSlice{
			Plan:   part.Plan,
			Offset: part.Offset,
			Count:  count,
		})
		limit -= count
		if count == part.Count {
			remaining = remaining[1:]
		} else {
			remaining[0].Offset += count
			remaining[0].Count -= count
		}
	}
	return batch, remaining
}
