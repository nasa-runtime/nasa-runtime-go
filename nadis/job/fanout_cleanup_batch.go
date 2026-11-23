package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

var (
	ErrFanoutCleanupInput         = errors.New("nadis/job: fanout cleanup observation input rejected")
	ErrFanoutCleanupRead          = errors.New("nadis/job: fanout cleanup observation unavailable")
	ErrFanoutCleanupStale         = errors.New("nadis/job: fanout cleanup observation is stale")
	ErrFanoutCleanupRecord        = errors.New("nadis/job: fanout cleanup observation rejected")
	ErrFanoutCleanupNotDue        = errors.New("nadis/job: fanout cleanup is not due")
	ErrFanoutCleanupNotReconciled = errors.New("nadis/job: fanout cleanup requires reconciliation")
	ErrFanoutCleanupUnsettled     = errors.New("nadis/job: fanout cleanup has an incomplete batch")
)

//go:embed lua/read_fanout_cleanup_batch.lua
var readFanoutCleanupBatchScript string

type FanoutCleanupMember struct {
	Seq                int64
	AssignmentEpoch    int64
	TargetNodeIdentity string
	InboxMessageID     string
	State              State
	FinishedAt         int64
}

type FanoutCleanupBatchDescription struct {
	FanoutID     string
	Bucket       uint32
	Cursor       int32
	ShardTotal   int32
	ExpireAt     int64
	ReconciledAt int64
	RedisNow     int64
	Members      []FanoutCleanupMember
}

type FanoutCleanupBatch struct {
	profile     *runtimeProfileState
	root        FanoutRootRecordDescription
	description FanoutCleanupBatchDescription
}

// ReadFanoutCleanupBatch 业务作用：从已到期且已对账的普通 Fanout 根冻结当前清理批的分片和原 inbox 消息坐标。
// 参数说明：
// - ctx：存活且剩余最多30秒的预算，覆盖布局确认、同槽观察、解释及日志真实退出。
// - root：同一私有布局的原根投影，清理游标及期限须仍与持久状态相符。
// 返回：有界批次或固定拒绝。观察只读，选取坐标后仍须在实际清理时核对权威和消息归属。
func (p *RuntimeProfile) ReadFanoutCleanupBatch(ctx context.Context, root *FanoutRootRecord) (batch *FanoutCleanupBatch, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.description == nil || root.keyspace != s.layout.keyspace ||
		(!fanoutRootTerminalResult(root.description.State) && root.description.State != FanoutRootCleaning) {
		return nil, ErrFanoutCleanupInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	v := *root.description
	k := &Keyspace{state: s.layout.keyspace}
	keys, args, count, err := s.fanoutCleanupBatchPacket(k, v)
	if err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.layout.observeFanoutRootRead(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			batch, err = nil, ErrFanoutCleanupRead
		}
		if err != ErrFanoutCleanupNotDue && err != ErrFanoutCleanupNotReconciled && err != ErrFanoutTerminalCoordination && err != ErrFanoutCleanupStale {
			s.layout.observeFanoutRootRead(err)
		}
	}()
	// 只有已有的同源布局和运行声明可以决定当前批次规模，规划不得补建 marker。
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutCleanupRead
		}
		return nil, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutCleanupBatchScript, keys, args...).Result()
	if ctx.Err() != nil {
		err = ErrLayoutContext
	} else if commandErr != nil {
		err = ErrFanoutCleanupRead
	} else {
		batch, err = s.parseFanoutCleanupBatch(k, raw, v, count)
	}
	completed = true
	return batch, err
}

// fanoutCleanupBatchPacket 业务作用：依原游标派生冻结批次的同槽键及稳定分片身份，避免使用调用方拼接的地址。
// 参数说明：
// - k：与原根和运行声明绑定的 Keyspace。
// - v：已核对来源的原根投影。
// 返回：完整只读键、参数和批次数量。越界范围及外来地址在 I/O 前拒绝。
func (s *runtimeProfileState) fanoutCleanupBatchPacket(k *Keyspace, v FanoutRootRecordDescription) ([]string, []any, int32, error) {
	if v.ShardTotal <= 0 || v.ShardTotal > MaxSnapshotMembers || v.ShardTotal > s.description.Config.FanoutMaxMembers || v.CleanupCursor < 0 || v.CleanupCursor > v.ShardTotal {
		return nil, nil, 0, ErrFanoutCleanupInput
	}
	root, err := k.FanoutRoot(v.FanoutID)
	if err != nil {
		return nil, nil, 0, ErrFanoutCleanupInput
	}
	indexes, err := k.Fanout(v.Bucket)
	if err != nil {
		return nil, nil, 0, ErrFanoutCleanupInput
	}
	state, err := v.State.WireName()
	if err != nil {
		return nil, nil, 0, ErrFanoutCleanupInput
	}
	count := min(v.ShardTotal-v.CleanupCursor, s.description.Config.FanoutCleanupBatchSize)
	keys := []string{root, indexes.GC, indexes.Roots}
	args := []any{v.FanoutID, v.Qualifier, v.RootRunID, strconv.FormatInt(int64(v.RootAttempt), 10), v.RootJobName,
		strconv.FormatUint(uint64(v.RootScheduleShard), 10), state, strconv.FormatInt(int64(v.ShardTotal), 10),
		strconv.FormatInt(int64(v.CleanupCursor), 10), strconv.FormatInt(v.ExpireAt, 10), strconv.FormatInt(v.ReconciledAt, 10), strconv.FormatInt(int64(count), 10)}
	for i := range count {
		seq := int64(v.CleanupCursor + i)
		shard, err := k.FanoutShard(v.FanoutID, seq)
		if err != nil {
			return nil, nil, 0, ErrFanoutCleanupInput
		}
		execution, err := k.ExecutionKey(v.FanoutID, seq)
		if err != nil {
			return nil, nil, 0, ErrFanoutCleanupInput
		}
		keys = append(keys, shard)
		args = append(args, execution)
	}
	return keys, args, count, nil
}

// Description 业务作用：显式查看冻结批次和消息坐标，防止调用方通过共享切片改写原批次。
// 参数说明: 无。
// 返回：带独立成员切片的描述。空句柄拒绝，不发出实际清理。
func (b *FanoutCleanupBatch) Description() (FanoutCleanupBatchDescription, error) {
	if b == nil || b.profile == nil || b.root.FanoutID == "" {
		return FanoutCleanupBatchDescription{}, ErrFanoutCleanupInput
	}
	v := b.description
	v.Members = append([]FanoutCleanupMember(nil), v.Members...)
	return v, nil
}

// String 业务作用：默认格式化隐藏清理批的原持久坐标。
// 参数说明: 无。
// 返回：固定类别字符串。
func (b FanoutCleanupBatch) String() string {
	return "job.FanoutCleanupBatch"
}

// GoString 业务作用：详细格式化仍保留分片和 inbox 坐标的隐私边界。
// 参数说明: 无。
// 返回：固定类别字符串。
func (b FanoutCleanupBatch) GoString() string {
	return b.String()
}

// LogValue 业务作用：结构日志不泄露原批次、目标和消息标识。
// 参数说明: 无。
// 返回：固定字符串属性。
func (b FanoutCleanupBatch) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
