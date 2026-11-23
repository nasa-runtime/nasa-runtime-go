package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"time"
)

var (
	ErrFanoutInitialDeliveryInput     = errors.New("nadis/job: initial fanout recovery observation rejected")
	ErrFanoutInitialDeliveryContract  = errors.New("nadis/job: initial fanout recovery contract is unavailable")
	ErrFanoutInitialDeliveryRead      = errors.New("nadis/job: initial fanout recovery observation unavailable")
	ErrFanoutInitialDeliveryStale     = errors.New("nadis/job: initial fanout recovery observation is stale")
	ErrFanoutInitialDeliveryRecord    = errors.New("nadis/job: initial fanout recovery record rejected")
	ErrFanoutInitialDeliveryUnsettled = errors.New("nadis/job: initial fanout recovery has an incomplete phase")
)

//go:embed lua/read_fanout_initial_delivery_window.lua
var readFanoutInitialDeliveryWindowScript string

//go:embed lua/read_fanout_initial_delivery_wait.lua
var readFanoutInitialDeliveryWaitScript string

type FanoutInitialDeliveryWindowDescription struct {
	FanoutID           string
	Bucket             uint32
	RootRunID          string
	Cursor             int32
	NextCursor         int32
	ShardTotal         int32
	CommittedAt        int64
	CreateDeadlineAt   int64
	CommitEventID      string
	SnapshotID         string
	ShardPlanDigest    string
	BucketObservedAt   int64
	OrdinaryObservedAt int64
	WaitDeadlineAt     int64
	Targets            []FanoutDeliveryTarget
}

type FanoutInitialDeliveryWindow struct {
	description FanoutInitialDeliveryWindowDescription
}

// ReadFanoutInitialDeliveryWindow 业务作用：从原桶提交、已发前缀和尚未建立收件的分片恢复下一首投范围，并复验普通根仍等待。
// 参数说明：
// - ctx：同一只读操作的实际预算，剩余最多30秒，涵盖两个槽的核验和解释。
// - root：来自当前私有布局的原开放根，包含观察到的投递游标。
// 返回：有界观察、已完全投递时的空结果，或者陈旧及明确读取拒绝。观察不发消息、不重放半写、不推进游标。
func (p *RuntimeProfile) ReadFanoutInitialDeliveryWindow(ctx context.Context, root *FanoutRootRecord) (window *FanoutInitialDeliveryWindow, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.keyspace != s.layout.keyspace || root.description == nil ||
		(root.description.State != FanoutRootCommitted && root.description.State != FanoutRootWaitingChildren) {
		return nil, ErrFanoutInitialDeliveryInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return nil, ErrSourceBusy
	}
	completed := false
	defer func() {
		<-s.layout.source.slots
		if !completed {
			_ = recover()
			window, err = nil, ErrFanoutInitialDeliveryRead
		}
	}()
	bucket, err := s.readFanoutInitialDeliveryWindow(ctx, *root.description, false)
	completed = true
	if err != nil || bucket == nil {
		return nil, err
	}
	return &FanoutInitialDeliveryWindow{description: bucket.description}, nil
}

// readFanoutInitialDeliveryWindow 业务作用：在同一已占用来源预算内，先读取同桶原范围，再从普通槽复验其等待期限。
// 参数说明：
// - ctx：两个槽共享的剩余期限。
// - root：已核对私有来源的开放根和已观察游标。
// - forDelivery：后续是否用原完整证明重新复验普通槽。
// 返回：两个槽均确认的只读范围，或保留原失败。已投递完毕交付空结果。
func (s *runtimeProfileState) readFanoutInitialDeliveryWindow(ctx context.Context, root FanoutRootRecordDescription, forDelivery bool) (*initialDeliveryBucket, error) {
	k := &Keyspace{state: s.layout.keyspace}
	keys, args, err := s.fanoutInitialDeliveryWindowPacket(k, root)
	if err != nil {
		return nil, err
	}
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	mode := "observe"
	if forDelivery {
		mode = "deliver"
	}
	args = append(args, mode)
	started := time.Now()
	raw, err := s.layout.source.client.Eval(ctx, readFanoutInitialDeliveryWindowScript, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrFanoutInitialDeliveryRead
	}
	bucket, err := s.parseInitialDeliveryBucket(k, root, raw)
	if err != nil || bucket == nil {
		return nil, err
	}
	if err := s.readInitialDeliveryWait(ctx, k, root, bucket, started, forDelivery); err != nil {
		return nil, err
	}
	return bucket, nil
}

// fanoutInitialDeliveryWindowPacket 业务作用：从原游标派生有限范围的同桶读取身份，避免接收任意分片地址。
// 参数说明：
// - k：原运行布局的私有 Keyspace。
// - root：来自原布局且已经验证为开放的根投影。
// 返回：同桶有限命令或输入拒绝，不执行 Redis 调用。
func (s *runtimeProfileState) fanoutInitialDeliveryWindowPacket(k *Keyspace, root FanoutRootRecordDescription) ([]string, []any, error) {
	cfg := s.description.Config
	if root.ShardTotal <= 0 || root.ShardTotal > cfg.FanoutMaxMembers || root.ShardTotal > MaxSnapshotMembers ||
		root.DeliveryCursor < 0 || root.DeliveryCursor > root.ShardTotal {
		return nil, nil, ErrFanoutInitialDeliveryInput
	}
	key, keyErr := k.FanoutRoot(root.FanoutID)
	index, indexErr := k.Fanout(root.Bucket)
	codec, codecErr := root.WireCodec.WireName()
	if keyErr != nil || indexErr != nil || codecErr != nil {
		return nil, nil, ErrFanoutInitialDeliveryInput
	}
	keys := []string{key, index.Roots, index.Completion, index.Receipts, index.Ready, index.Leases}
	count := min(cfg.FanoutDeliveryBatchSize, root.ShardTotal-root.DeliveryCursor)
	for offset := range count {
		shard, err := k.FanoutShard(root.FanoutID, int64(root.DeliveryCursor+offset))
		if err != nil {
			return nil, nil, ErrFanoutInitialDeliveryInput
		}
		keys = append(keys, shard)
	}
	args := []any{
		root.FanoutID, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10), root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10), root.SchedulerQualifier, root.WorkerName,
		strconv.FormatInt(root.ContractRevision, 10), root.SchemaID, codec, strconv.FormatInt(int64(root.ShardTotal), 10),
		strconv.FormatInt(int64(root.DeliveryCursor), 10), strconv.FormatInt(int64(cfg.FanoutDeliveryBatchSize), 10),
	}
	return keys, args, nil
}

// Description 业务作用：显式交付只读首投范围副本，便于调用者观察原目标与固定等待截止。
// 参数说明: 无。
// 返回：与内部记录独立的目标切片及观察，空结果拒绝，描述本身不授权执行。
func (w *FanoutInitialDeliveryWindow) Description() (FanoutInitialDeliveryWindowDescription, error) {
	if w == nil || w.description.FanoutID == "" {
		return FanoutInitialDeliveryWindowDescription{}, ErrFanoutInitialDeliveryInput
	}
	d := w.description
	d.Targets = append([]FanoutDeliveryTarget(nil), d.Targets...)
	return d, nil
}
