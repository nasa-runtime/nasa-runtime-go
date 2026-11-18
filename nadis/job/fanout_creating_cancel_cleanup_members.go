package job

import "strconv"

// fanoutCreatingCleanupMembers 业务作用：沿原Add冻结参数定位全部规范目标，并核对真实物理终态与独立缺席的逐范围覆盖。
// 参数说明：
// - old：同私有完成链冻结的原清理坐标、数量和批量。
// - proof：保留真实原Add计划与全部创建取消动作的独立最终证明。
// - v：该证明的完整独立描述，不能由公开输入替代。
// 返回：独立成员和七控制坐标加全量shard/inbox对；路由、来源、终态、账本或覆盖不成立整体拒绝。无Redis、时钟或持久副作用，不将计划目标填成缺席成员的当前元数据。
func (s *runtimeProfileState) fanoutCreatingCleanupMembers(old FanoutCancelCleanupRequestDescription, proof *fanoutCreatingCancelFinalizationProofState, v FanoutCreatingCancelFinalizationProofDescription) ([]FanoutCreatingCancelCleanupMember, []string, error) {
	publication, batch := v.Publication, v.Publication.Batch
	plan := proof.publication.plan
	total := int(old.ShardTotal)
	if total < 1 || total > 1024 || old.BatchSize != s.description.Config.FanoutCleanupBatchSize || old.BatchSize < 1 ||
		old.BatchCount != (old.ShardTotal-1)/old.BatchSize+1 || v.BatchSize != old.BatchSize ||
		v.AbsentRegistered < 1 || v.AbsentRegistered > old.ShardTotal || v.PhysicalCancelled != old.ShardTotal-v.AbsentRegistered ||
		publication.PublishedShardCount != v.PhysicalCancelled || publication.UnconfirmedAbsentShardCount != v.AbsentRegistered ||
		batch.CancelledCount != v.PhysicalCancelled || batch.CreatedShardCount != v.PhysicalCancelled ||
		batch.SuccessCount != 0 || batch.FailedCount != 0 || batch.DeadCount != 0 || batch.SkippedCount != 0 ||
		batch.Start != 0 || int(batch.Count) != total || len(batch.Shards) != total || len(batch.Keys) != 7+2*total || len(v.Keys) != 5+total ||
		batch.Root.FanoutID != old.FanoutID || batch.Root.RootRunID != old.RootRunID || batch.Root.RootAttempt != old.RootAttempt ||
		batch.Root.RootJobName != old.RootJobName || batch.Root.RootScheduleShard != old.RootScheduleShard ||
		batch.Root.ShardTotal != old.ShardTotal || batch.Root.Bucket != old.FanoutBucket ||
		len(publication.PublishedBatches) != len(plan.batches) || len(plan.batches) != int(plan.description.BatchCount) ||
		plan.description.ShardTotal != old.ShardTotal || publication.PlanDigest != plan.description.PlanDigest ||
		!snapshotDigestText(v.LedgerDigest) || len(v.Actions) != int(old.BatchCount) {
		return nil, nil, ErrFanoutCreatingCancelCleanupPlan
	}
	for index, key := range old.Keys {
		if batch.Keys[index] != key {
			return nil, nil, ErrFanoutCreatingCancelCleanupPlan
		}
	}
	k := &Keyspace{state: s.layout.keyspace}
	keys := append([]string{}, old.Keys[:]...)
	members := make([]FanoutCreatingCancelCleanupMember, 0, total)
	physical := int32(0)
	for index, original := range plan.batches {
		if original == nil || original.begun != plan.batches[0].begun || original.config != s.description.Config {
			return nil, nil, ErrFanoutCreatingCancelCleanupPlan
		}
		b := original.description
		if b.PlanDigest != plan.description.PlanDigest || b.Offset != int32(len(members)) || b.Count < 1 || b.Count > plan.description.BatchSize ||
			int64(b.Offset)+int64(b.Count) > int64(total) || len(b.Keys) != 1+int(b.Count) || b.Keys[0] != old.Keys[0] ||
			len(b.Arguments) != 4+15*int(b.Count) {
			return nil, nil, ErrFanoutCreatingCancelCleanupPlan
		}
		for offset := range int(b.Count) {
			seq := int64(len(members))
			args := b.Arguments[4+offset*15:]
			shard, shardErr := k.FanoutShard(old.FanoutID, seq)
			inbox, inboxErr := k.FanoutInbox(old.FanoutID, args[10])
			execution, executionErr := k.ExecutionKey(old.FanoutID, seq)
			heartbeat, heartbeatErr := runRecordInteger(args[12])
			row := batch.Shards[seq]
			// 缺席观察使用共同占位inbox，真正的原目标只能从不可变Add材料派生；不得把占位坐标交给后续消息回收。
			observedTarget := "cancel"
			if row.Exists {
				observedTarget = row.TargetNodeIdentity
			}
			observedInbox, observedErr := k.FanoutInbox(old.FanoutID, observedTarget)
			if shardErr != nil || inboxErr != nil || executionErr != nil || heartbeatErr != nil || heartbeat < 1 || observedErr != nil ||
				args[0] != strconv.FormatInt(seq, 10) || row.Seq != seq || row.ExecutionKey != execution || args[9] != execution ||
				b.Keys[1+offset] != shard || batch.Keys[7+2*seq] != shard || batch.Keys[8+2*seq] != observedInbox || v.Keys[5+seq] != shard ||
				row.Exists != publication.PublishedBatches[index] {
				return nil, nil, ErrFanoutCreatingCancelCleanupPlan
			}
			if row.Exists {
				if row.State != StateCancelled || row.ResultCode != ResultCancelled || row.Owner != "" || row.LeaseUntil != 0 ||
					row.FinishedAt <= 0 || row.FinishedAt > batch.RedisNow || row.TargetNodeIdentity != args[10] ||
					row.TargetStartupID != args[11] || row.TargetHeartbeatRevision != heartbeat || row.OriginExecutorID != args[13] {
					return nil, nil, ErrFanoutCreatingCancelCleanupPlan
				}
				physical++
			} else if row != (FanoutCancelShardMetadata{
				Seq:          seq,
				ExecutionKey: execution,
			}) {
				return nil, nil, ErrFanoutCreatingCancelCleanupPlan
			}
			members = append(members, FanoutCreatingCancelCleanupMember{
				Original:                       row,
				PlannedTargetNodeIdentity:      args[10],
				PlannedTargetStartupID:         args[11],
				PlannedTargetHeartbeatRevision: heartbeat,
				PlannedOriginExecutorID:        args[13],
			})
			keys = append(keys, shard, inbox)
		}
	}
	if len(members) != total || physical != v.PhysicalCancelled {
		return nil, nil, ErrFanoutCreatingCancelCleanupPlan
	}
	intents := make(map[string]struct{}, len(v.Actions))
	lastWatch := int64(0)
	for index, action := range v.Actions {
		start := int32(index) * v.BatchSize
		count := min(v.BatchSize, old.ShardTotal-start)
		if action.BatchIndex != int32(index) || action.Start != start || action.Count != count || !snapshotDigestText(action.IntentDigest) ||
			action.AppliedAt < batch.ProtectedAt || action.AppliedAt > batch.RedisNow ||
			s.description.Config.MinScanIntervalMillis > MaxPersistentInteger-action.AppliedAt ||
			action.NextWatchAt != action.AppliedAt+s.description.Config.MinScanIntervalMillis ||
			action.Cancelled < 0 || action.AlreadyCancelled < 0 || action.AbsentRegistered < 0 ||
			int64(action.Cancelled)+int64(action.AlreadyCancelled)+int64(action.AbsentRegistered) != int64(count) {
			return nil, nil, ErrFanoutCreatingCancelCleanupPlan
		}
		if _, duplicate := intents[action.IntentDigest]; duplicate {
			return nil, nil, ErrFanoutCreatingCancelCleanupPlan
		}
		intents[action.IntentDigest] = struct{}{}
		var present, absent, applied int32
		for _, member := range members[start : start+count] {
			if member.Original.Exists {
				present++
				if member.Original.FinishedAt == action.AppliedAt {
					applied++
				}
			} else {
				absent++
			}
		}
		// 每份原动作都必须覆盖自己的固定范围，分类总和不能替代同一成员的实际物理与缺席责任。
		if present != action.Cancelled+action.AlreadyCancelled || absent != action.AbsentRegistered || applied < action.Cancelled {
			return nil, nil, ErrFanoutCreatingCancelCleanupPlan
		}
		lastWatch = max(lastWatch, action.NextWatchAt)
	}
	if lastWatch != batch.NextWatchAt {
		return nil, nil, ErrFanoutCreatingCancelCleanupPlan
	}
	return members, keys, nil
}
