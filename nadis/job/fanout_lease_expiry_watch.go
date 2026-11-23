package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/adopt_fanout_lease_expiry_watch.lua
var adoptFanoutLeaseExpiryWatchScript string

// AdoptFanoutLeaseExpiryWatch 业务作用：把已退权分片唤起的原桶 watch 时刻同步到同一 Fanout 根。
// 参数说明：
// - ctx：覆盖来源复验、同槽裁决及回复解释的总预算，剩余最多30秒。
// - root：同布局的开放根及冻结分配策略。
// - shard：同根当前等待能力的分片观察，须保留原执行凭证、接收定位和已退出的 owner。
// 返回：同步后的 Redis 毫秒时刻，已同步时交付同一时刻。身份、到期或当前权威变化时拒绝，提交后无法确认时保留未决。
func (p *RuntimeProfile) AdoptFanoutLeaseExpiryWatch(ctx context.Context, root *FanoutRootRecord, shard *FanoutShardRecord) (at int64, err error) {
	return p.adoptFanoutLeaseExpiryWatch(ctx, root, shard, 0)
}

// adoptFanoutLeaseExpiryWatch 业务作用：同步已经复验的原生退权时刻，可绑定到当前监视器实际扫描的分数。
// 参数说明：
// - ctx：来源复验、提交与确认的共同预算。
// - root：原开放根及物理批次合同。
// - shard：同根当前已退权的分片。
// - expectedAt：监视器引用的精确扫描分数，零表示直接采用原槽当前时刻。
// 返回：已经配对的实际时刻或原错误。带分数的旧观察不能改写其它轮次。
func (p *RuntimeProfile) adoptFanoutLeaseExpiryWatch(ctx context.Context, root *FanoutRootRecord, shard *FanoutShardRecord, expectedAt int64) (at int64, err error) {
	if p == nil || p.state == nil {
		return 0, ErrRuntimeProfile
	}
	s := p.state
	keys, args, err := s.fanoutLeaseExpiryWatchPacket(root, shard)
	if err != nil {
		return 0, err
	}
	if expectedAt > 0 {
		args = append(args, strconv.FormatInt(expectedAt, 10))
	}
	if err := layoutCallContext(ctx); err != nil {
		return 0, err
	}
	if fanoutControlContextClosed(ctx) {
		return 0, ErrFanoutRecoveryClosed
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return 0, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			at, err = 0, ErrFanoutRecoveryLeaseRead
			if sent {
				err = ErrFanoutRecoveryUnknown
			}
		}
		if err == ErrFanoutRecoveryUnknown {
			// 根时刻可能已建立配对，关联控制先收紧准入，随后重新读取确切事实。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutRecoveryLeaseRead
		}
		return 0, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return 0, err
	}
	if fanoutControlContextClosed(ctx) {
		completed = true
		return 0, ErrFanoutRecoveryClosed
	}
	// 原 watch 索引和分片退权记录在同槽复验，过时调用不能覆盖后续根调度。
	sent = true
	raw, commandErr := s.layout.source.client.Eval(ctx, adoptFanoutLeaseExpiryWatchScript, keys, args...).Result()
	completed = true
	if commandErr != nil {
		return 0, ErrFanoutRecoveryUnknown
	}
	return parseFanoutLeaseExpiryWatchReply(raw)
}

// fanoutLeaseExpiryWatchPacket 业务作用：将同一私有来源的根、物理片和无当前执行权的观察绑定到原桶。
// 参数说明：
// - root：当前开放根及其冻结 Worker 合同。
// - shard：同根已退权的原分片及原分配坐标。
// 返回：同槽七键和精确控制字段，来源或根与分片不一致时纯拒绝。
func (s *runtimeProfileState) fanoutLeaseExpiryWatchPacket(root *FanoutRootRecord, shard *FanoutShardRecord) ([]string, []any, error) {
	if root == nil || root.description == nil || root.keyspace != s.layout.keyspace ||
		shard == nil || shard.description == nil || shard.keyspace != s.layout.keyspace {
		return nil, nil, ErrFanoutRecoveryInput
	}
	r, v := root.description, shard.description
	if (r.State != FanoutRootCommitted && r.State != FanoutRootWaitingChildren) || r.FailurePolicy != FanoutReassignOnFailure ||
		v.State != StateAwaitingCapability || v.Owner != "" || v.LeaseUntil != 0 || v.Attempt <= 0 || v.AttemptToken == "" ||
		v.InboxMessageID == "" || v.ReceiptDeadlineAt <= 0 || v.StartVisibleAt <= 0 ||
		r.FanoutID != v.FanoutID || r.RootRunID != v.RootRunID || r.Bucket != v.Bucket || r.ShardTotal != v.ShardTotal ||
		r.WorkerName != v.WorkerName || r.SchemaID != v.SchemaID || r.ContractRevision != v.ContractRevision || r.WireCodec != v.WireCodec ||
		v.Seq < 0 || v.Seq >= int64(r.DeliveryCursor) {
		return nil, nil, ErrFanoutRecoveryInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, rootErr := k.FanoutRoot(r.FanoutID)
	shardKey, shardErr := k.FanoutShard(r.FanoutID, v.Seq)
	index, indexErr := k.Fanout(r.Bucket)
	codec, codecErr := r.WireCodec.WireName()
	if rootErr != nil || shardErr != nil || indexErr != nil || codecErr != nil {
		return nil, nil, ErrFanoutRecoveryInput
	}
	cfg := s.description.Config
	keys := []string{rootKey, shardKey, index.Roots, index.Receipts, index.Ready, index.Leases, index.GC}
	args := []any{
		r.FanoutID,
		strconv.FormatInt(v.Seq, 10),
		r.RootRunID,
		strconv.FormatInt(int64(r.RootAttempt), 10),
		r.WorkerName,
		strconv.FormatInt(r.ContractRevision, 10),
		r.SchemaID,
		codec,
		strconv.FormatInt(int64(r.ShardTotal), 10),
		r.SchedulerQualifier,
		v.ExecutionKey,
		strconv.FormatInt(v.AssignmentEpoch, 10),
		strconv.FormatInt(int64(v.AssignmentCount), 10),
		strconv.FormatInt(int64(v.Attempt), 10),
		v.AttemptToken,
		v.TargetNodeIdentity,
		v.TargetStartupID,
		strconv.FormatInt(v.TargetHeartbeatRevision, 10),
		v.InboxMessageID,
		strconv.FormatInt(v.ReceiptDeadlineAt, 10),
		strconv.FormatInt(v.StartVisibleAt, 10),
		strconv.FormatInt(cfg.LeaseMillis, 10),
		strconv.FormatInt(cfg.FanoutMaxWaitMillis, 10),
		v.SnapshotID,
	}
	return keys, args, nil
}

// parseFanoutLeaseExpiryWatchReply 业务作用：仅从已验证的原槽回包确认根的 watch 时刻。
// 参数说明：
// - raw：同槽配对命令的原始回复。
// 返回：正的规范 Redis 时刻或已知拒绝，未知及格式异常保留结局不明。
func parseFanoutLeaseExpiryWatchReply(raw any) (int64, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return 0, ErrFanoutRecoveryUnknown
	}
	tag, _ := fields[0].(string)
	switch {
	case len(fields) == 2 && tag == "OK":
		at, err := fanoutDueNumber(fields[1])
		if err == nil && at > 0 {
			return at, nil
		}
	case len(fields) == 1 && tag == "COORDINATES":
		return 0, ErrFanoutRecoveryRejected
	case len(fields) == 1 && tag == "UNSETTLED":
		return 0, ErrFanoutRecoveryUnsettled
	}
	return 0, ErrFanoutRecoveryUnknown
}
