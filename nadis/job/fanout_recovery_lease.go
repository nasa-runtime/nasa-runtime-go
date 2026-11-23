package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"slices"
	"strconv"
)

var (
	ErrFanoutRecoveryLeaseInput  = errors.New("nadis/job: fanout recovery lease input rejected")
	ErrFanoutRecoveryLeaseRead   = errors.New("nadis/job: fanout recovery lease observation unavailable")
	ErrFanoutRecoveryLeaseRecord = errors.New("nadis/job: fanout recovery lease observation rejected")
	ErrFanoutRecoveryLeaseStale  = errors.New("nadis/job: fanout recovery lease observation is stale")
)

//go:embed lua/read_fanout_recovery_lease.lua
var readFanoutRecoveryLeaseScript string

type FanoutRecoveryLeaseDescription struct {
	Qualifier         string
	Namespace         string
	Bucket            uint32
	FanoutID          string
	Seq               int64
	LeaseUntil        int64
	RedisNow          int64
	RootState         FanoutRootState
	RootRunID         string
	RootAttempt       int32
	RootJobName       string
	RootScheduleShard uint32
	SnapshotID        string
	WorkerName        string
	ContractRevision  int64
	SchemaID          string
	WireCodec         WireCodec
	FailurePolicy     FanoutFailurePolicy
	ShardTotal        int32
	AssignmentEpoch   int64
	Attempt           int32
	StartedAt         int64
}

type FanoutRecoveryLease struct {
	profile     *runtimeProfileState
	description FanoutRecoveryLeaseDescription
	owner       string
	token       string
}

// ReadFanoutRecoveryLease 业务作用：复验一个已到期的 Fanout 执行租约，并冻结后续撤权所需的同桶证据。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖布局确认、实际观察、解释及诊断的真实退出。
// - due：同一私有布局的四类索引快照。
// - entry：快照中 Leases 索引的精确成员和分数。
// 返回：有界租约观察或固定拒绝。状态改变、租约已推进或记录缺席返回陈旧；读取不授权执行或撤权。
func (p *RuntimeProfile) ReadFanoutRecoveryLease(ctx context.Context, due *FanoutDueSnapshot, entry FanoutDueEntry) (lease *FanoutRecoveryLease, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if due == nil || due.layout != s.layout || due.description == nil || !slices.Contains(due.description.Leases.Entries, entry) {
		return nil, ErrFanoutRecoveryLeaseInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	keys, args, err := s.fanoutRecoveryLeasePacket(k, due.description.Bucket, entry, due.description.RedisNow)
	if err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.layout.observeFanoutShardRead(ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			lease, err = nil, ErrFanoutRecoveryLeaseRead
		}
		if err != ErrFanoutRecoveryLeaseStale {
			s.layout.observeFanoutShardRead(err)
		}
	}()
	// 已到期候选仍依赖同一布局和运行声明，布局缺失不能借读取补建后重新解释原租约。
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutRecoveryLeaseRead
		}
		return nil, err
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutRecoveryLeaseScript, keys, args...).Result()
	if ctx.Err() != nil {
		err = ErrLayoutContext
	} else if commandErr != nil {
		err = ErrFanoutRecoveryLeaseRead
	} else {
		lease, err = s.parseFanoutRecoveryLease(k, raw, due.description, entry)
	}
	completed = true
	return lease, err
}

// fanoutRecoveryLeasePacket 业务作用：依稳定批次和分片序号派生原桶租约观察键，拒绝不同布局或自行指定索引键。
// 参数说明：
// - k：当前运行声明中的私有 Keyspace。
// - bucket：原候选所在桶。
// - entry：原稳定分片及观察到的到期坐标。
// - observedAt：原索引扫描的 Redis 时刻。
// 返回：原槽只读键与控制参数或固定错误，不发出 I/O。
func (s *runtimeProfileState) fanoutRecoveryLeasePacket(k *Keyspace, bucket uint32, entry FanoutDueEntry, observedAt int64) ([]string, []any, error) {
	actualBucket, err := k.FanoutBucket(entry.FanoutID)
	if err != nil || actualBucket != bucket || entry.Seq < 0 || entry.Seq >= int64(s.description.Config.FanoutMaxMembers) ||
		entry.DueAt <= 0 || entry.DueAt > observedAt || observedAt > MaxPersistentInteger {
		return nil, nil, ErrFanoutRecoveryLeaseInput
	}
	indexes, err := k.Fanout(bucket)
	if err != nil {
		return nil, nil, ErrFanoutRecoveryLeaseInput
	}
	root, err := k.FanoutRoot(entry.FanoutID)
	if err != nil {
		return nil, nil, ErrFanoutRecoveryLeaseInput
	}
	shard, err := k.FanoutShard(entry.FanoutID, entry.Seq)
	if err != nil {
		return nil, nil, ErrFanoutRecoveryLeaseInput
	}
	execution, err := k.ExecutionKey(entry.FanoutID, entry.Seq)
	if err != nil {
		return nil, nil, ErrFanoutRecoveryLeaseInput
	}
	keys := []string{root, shard, indexes.Leases, indexes.Receipts, indexes.Ready}
	args := []any{
		entry.FanoutID, strconv.FormatInt(entry.Seq, 10), strconv.FormatInt(entry.DueAt, 10),
		strconv.FormatInt(observedAt, 10), s.layout.source.qualifier, execution,
		strconv.FormatInt(int64(s.layout.description.ProtocolVersion), 10), strconv.FormatInt(int64(s.description.Config.FanoutMaxMembers), 10),
	}
	return keys, args, nil
}

// Description 业务作用：交付过期租约的业务定位、Worker 合同与原时刻副本，隐去旧 owner 及 token。
// 参数说明: 无。
// 返回：独立原观察或固定输入错误；公开投影不能用于重新构造恢复权限。
func (l *FanoutRecoveryLease) Description() (FanoutRecoveryLeaseDescription, error) {
	if l == nil || l.profile == nil || l.owner == "" || l.token == "" {
		return FanoutRecoveryLeaseDescription{}, ErrFanoutRecoveryLeaseInput
	}
	return l.description, nil
}

// String 业务作用：默认格式化保留租约观察的值和内部执行信息。
// 参数说明: 无。
// 返回：固定观察类别。
func (l FanoutRecoveryLease) String() string {
	return "job.FanoutRecoveryLease"
}

// GoString 业务作用：详细格式化仅公开固定类别，防止旧执行信息随诊断泄露。
// 参数说明: 无。
// 返回：固定观察类别。
func (l FanoutRecoveryLease) GoString() string {
	return l.String()
}

// LogValue 业务作用：结构日志隐藏租约、原 Owner、token 和运行身份。
// 参数说明: 无。
// 返回：固定字符串属性。
func (l FanoutRecoveryLease) LogValue() slog.Value {
	return slog.StringValue(l.String())
}
