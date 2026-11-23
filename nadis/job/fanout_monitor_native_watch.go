package job

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed lua/find_fanout_lease_expiry_watch.lua
var findFanoutLeaseExpiryWatchScript string

// adoptUnpairedRootWatch 业务作用：发现并复验能解释当前索引的原生租约退权，使混合节点能够继续同一根看门责任。
// 参数说明：
// - ctx：本轮剩余期限。
// - layout：监视使用的原私有布局。
// - entry：已由看门入口识别为缺少配对字段的当前根与索引分数。
// - result：本轮已确认的采用次数。
// 返回：当前证据可采用时同步根字段；竞争或证据缺席时保留原材料供正常看门再查，未知写入向上传递。
func (s *fanoutMonitorState) adoptUnpairedRootWatch(ctx context.Context, layout *Layout, entry FanoutDueRootEntry, result *FanoutRootSweepResult) error {
	root, err := layout.ReadFanoutRoot(ctx, entry.FanoutID)
	if err != nil || root == nil {
		return err
	}
	v := root.description
	if v.DeliveryCursor == 0 || v.FailurePolicy != FanoutReassignOnFailure ||
		(v.State != FanoutRootCommitted && v.State != FanoutRootWaitingChildren) {
		return nil
	}
	seq, found, err := s.profile.state.findFanoutLeaseExpiryWatch(ctx, v, entry.DueAt)
	if err != nil || !found {
		return err
	}
	shard, err := layout.ReadFanoutShard(ctx, v.FanoutID, seq)
	if err != nil || shard == nil {
		return err
	}
	// 候选只用于索引定位。真正写入仍需原执行凭证、已退出的全部索引及同一分数在原槽成立。
	_, err = s.profile.adoptFanoutLeaseExpiryWatch(ctx, root, shard, entry.DueAt)
	if err == ErrFanoutRecoveryInput || err == ErrFanoutRecoveryRejected {
		return nil
	}
	if err == nil {
		result.NativeWatchesAdopted++
	}
	return err
}

// findFanoutLeaseExpiryWatch 业务作用：在原槽有界发现当前固定投递范围内的已退权分片，避免依赖能力游标刚好覆盖该片。
// 参数说明：
// - ctx：来源复验、只读查找与确认的本轮剩余预算。
// - root：原布局读出的当前根身份和已投递范围。
// - dueAt：从原看门扫描获得且待复查的精确分数。
// 返回：原物理位置、是否存在候选或确定读取失败；不补建任何存储或授予执行权。
func (s *runtimeProfileState) findFanoutLeaseExpiryWatch(ctx context.Context, root *FanoutRootRecordDescription, dueAt int64) (seq int64, found bool, err error) {
	if err := layoutCallContext(ctx); err != nil {
		return 0, false, err
	}
	cfg := s.description.Config
	if root.DeliveryCursor < 1 || root.DeliveryCursor > cfg.FanoutMaxMembers || root.DeliveryCursor > MaxSnapshotMembers ||
		dueAt <= 0 || dueAt > MaxPersistentInteger {
		return 0, false, ErrFanoutRecoveryInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	key, err := k.FanoutRoot(root.FanoutID)
	if err != nil {
		return 0, false, err
	}
	index, err := k.Fanout(root.Bucket)
	if err != nil {
		return 0, false, err
	}
	keys := make([]string, 0, int(root.DeliveryCursor)+2)
	keys = append(keys, key, index.Roots)
	for i := range root.DeliveryCursor {
		shard, err := k.FanoutShard(root.FanoutID, int64(i))
		if err != nil {
			return 0, false, err
		}
		keys = append(keys, shard)
	}
	args := []any{
		root.FanoutID, root.SchedulerQualifier, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10),
		strconv.FormatInt(int64(root.DeliveryCursor), 10), strconv.FormatInt(dueAt, 10), strconv.FormatInt(cfg.LeaseMillis, 10),
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return 0, false, ErrSourceBusy
	}
	completed := false
	defer func() {
		<-s.layout.source.slots
		if !completed {
			_ = recover()
			seq, found, err = 0, false, ErrFanoutRecoveryLeaseRead
		}
	}()
	seq, found, err = s.readFanoutLeaseExpiryCandidate(ctx, keys, args, root.DeliveryCursor)
	completed = true
	return seq, found, err
}

// readFanoutLeaseExpiryCandidate 业务作用：在已持有来源额度的情况下，以只读方式取回原生退权候选的物理位置。
// 参数说明：
// - ctx：本次实际剩余期限。
// - keys：原布局派生的同槽根、索引和已投递分片。
// - args：绑定根身份与当前扫描分数的固定控制项。
// - cursor：允许读取的首投分片上界。
// 返回：实际候选位置或缺席；读取、时限或协议异常时拒绝，不扩大后继复验范围。
func (s *runtimeProfileState) readFanoutLeaseExpiryCandidate(ctx context.Context, keys []string, args []any, cursor int32) (int64, bool, error) {
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return 0, false, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return 0, false, err
	}
	raw, err := s.layout.source.client.Eval(ctx, findFanoutLeaseExpiryWatchScript, keys, args...).Result()
	if ctx.Err() != nil {
		return 0, false, ErrLayoutContext
	}
	if err != nil {
		return 0, false, ErrFanoutRecoveryLeaseRead
	}
	fields, ok := raw.([]any)
	if ok && len(fields) == 1 && fields[0] == "NONE" {
		return 0, false, nil
	}
	if ok && len(fields) == 2 && fields[0] == "FOUND" {
		seq, err := fanoutDueNumber(fields[1])
		if err == nil && seq < int64(cursor) {
			return seq, true, nil
		}
	}
	return 0, false, ErrFanoutRecoveryLeaseRecord
}
