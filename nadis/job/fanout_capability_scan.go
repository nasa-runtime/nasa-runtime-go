package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

var (
	ErrFanoutCapabilityInput   = errors.New("nadis/job: fanout capability scan input rejected")
	ErrFanoutCapabilityRead    = errors.New("nadis/job: fanout capability scan unavailable")
	ErrFanoutCapabilityStale   = errors.New("nadis/job: fanout capability cursor is stale")
	ErrFanoutCapabilityRecord  = errors.New("nadis/job: fanout capability scan record rejected")
	ErrFanoutCapabilityClosed  = errors.New("nadis/job: fanout capability cursor admission closed")
	ErrFanoutCapabilityUnknown = errors.New("nadis/job: fanout capability cursor outcome unknown")
)

//go:embed lua/scan_fanout_capability.lua
var scanFanoutCapabilityScript string

type FanoutCapabilityMember struct {
	Seq                     int64
	TargetNodeIdentity      string
	TargetStartupID         string
	TargetHeartbeatRevision int64
	InboxMessageID          string
	AssignmentEpoch         int64
	AssignmentCount         int32
}

type FanoutCapabilityBatchDescription struct {
	FanoutID          string
	Bucket            uint32
	Cursor            int32
	NextCursor        int32
	Scanned           int32
	ShardTotal        int32
	RedisNow          int64
	Members           []FanoutCapabilityMember
	PendingDeliveries []FanoutCapabilityMember
}

type FanoutCapabilityBatch struct {
	profile     *runtimeProfileState
	root        FanoutRootRecordDescription
	description FanoutCapabilityBatchDescription
}

type FanoutCapabilityCursorResult struct {
	Previous   int32
	NextCursor int32
	RedisNow   int64
}

// ScanFanoutCapabilityBatch 业务作用：从原环形游标读取等待兼容执行器或仍需建立收件的同桶成员。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，包含复验、真实读取、解释和诊断退出。
// - root：同一私有布局的已提交或等待根投影，提供旧游标与原分片总数。
// 返回：当前有界的等待和待投递候选、下一游标或确定拒绝。读取不调整游标、加载正文或授权执行。
func (p *RuntimeProfile) ScanFanoutCapabilityBatch(ctx context.Context, root *FanoutRootRecord) (*FanoutCapabilityBatch, error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if root == nil || root.description == nil || root.keyspace != s.layout.keyspace ||
		(root.description.State != FanoutRootCommitted && root.description.State != FanoutRootWaitingChildren) {
		return nil, ErrFanoutCapabilityInput
	}
	v := *root.description
	description, err := s.callFanoutCapability(ctx, v, 0)
	if err != nil {
		return nil, err
	}
	return &FanoutCapabilityBatch{
		profile:     s,
		root:        v,
		description: description,
	}, nil
}

// AdvanceFanoutCapabilityCursor 业务作用：本批协调结束后，以原根和游标为条件持久推进下一环形位置。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，包含布局复验及真实写入回执。
// - batch：同一运行实例实际读取的原批次，候选可能已由各自独立动作推进。
// 返回：已确认的游标变更或拒绝。丢失完整回执时返回 Unknown，后续按当前持久游标重新观察。
func (p *RuntimeProfile) AdvanceFanoutCapabilityCursor(ctx context.Context, batch *FanoutCapabilityBatch) (FanoutCapabilityCursorResult, error) {
	if p == nil || p.state == nil {
		return FanoutCapabilityCursorResult{}, ErrRuntimeProfile
	}
	s := p.state
	if batch == nil || batch.profile != s || batch.description.RedisNow <= 0 {
		return FanoutCapabilityCursorResult{}, ErrFanoutCapabilityInput
	}
	v, err := s.callFanoutCapability(ctx, batch.root, batch.description.RedisNow)
	if err != nil {
		return FanoutCapabilityCursorResult{}, err
	}
	return FanoutCapabilityCursorResult{
		Previous:   v.Cursor,
		NextCursor: v.NextCursor,
		RedisNow:   v.RedisNow,
	}, nil
}

// callFanoutCapability 业务作用：在原布局和来源额度内运行固定的只读选择或游标推进，并完整解释回执。
// 参数说明：
// - ctx：同一存活总预算。
// - root：已经确认私有来源的根定位和原游标。
// - observedAt：原读取时刻。为零只读取；非零才尝试持久推进已观察的批次。
// 返回：完整读或写事实、确定拒绝。真实写命令发出后回执丢失返回 Unknown。
func (s *runtimeProfileState) callFanoutCapability(ctx context.Context, root FanoutRootRecordDescription, observedAt int64) (result FanoutCapabilityBatchDescription, err error) {
	if err := layoutCallContext(ctx); err != nil {
		return result, err
	}
	advance := observedAt > 0
	if advance && fanoutControlContextClosed(ctx) {
		return result, ErrFanoutCapabilityClosed
	}
	keys, args, batch, err := s.fanoutCapabilityPacket(root, observedAt)
	if err != nil {
		return result, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.layout.observeFanoutRootRead(ErrSourceBusy)
		return result, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = FanoutCapabilityBatchDescription{}, ErrFanoutCapabilityRead
			if sent {
				err = ErrFanoutCapabilityUnknown
			}
		}
		if err == ErrFanoutCapabilityUnknown {
			// 推进游标可能已经持久，先关闭受管新操作，再交付未决状态与诊断。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
		if err != ErrFanoutCapabilityStale && err != ErrFanoutCapabilityClosed {
			s.layout.observeFanoutRootRead(err)
		}
	}()
	if err := s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutCapabilityRead
		}
		return result, err
	}
	if err := layoutCallContext(ctx); err != nil {
		completed = true
		return result, err
	}
	if advance && fanoutControlContextClosed(ctx) {
		completed = true
		return result, ErrFanoutCapabilityClosed
	}
	// 当前槽重新核对旧游标，前序候选的变更由独立动作负责，推进游标不接管任何原执行责任。
	sent = advance
	raw, commandErr := s.layout.source.client.Eval(ctx, scanFanoutCapabilityScript, keys, args...).Result()
	if !advance && ctx.Err() != nil {
		err = ErrLayoutContext
	} else if commandErr != nil && advance {
		err = ErrFanoutCapabilityUnknown
	} else if commandErr != nil {
		err = ErrFanoutCapabilityRead
	} else {
		result, err = parseFanoutCapabilityReply(raw, batch, root.DeliveryCursor, observedAt)
	}
	completed = true
	return result, err
}

// fanoutCapabilityPacket 业务作用：按原游标和冻结批量派生环形分片范围，推进时仅使用同槽根原键。
// 参数说明：
// - root：当前批次的稳定根身份、状态和原游标。
// - observedAt：零表示读取，非零表示本批完成后的游标推进。
// 返回：封闭键及参数、预期游标边界。旧坐标超限时不访问 Redis。
func (s *runtimeProfileState) fanoutCapabilityPacket(root FanoutRootRecordDescription, observedAt int64) ([]string, []any, FanoutCapabilityBatchDescription, error) {
	var empty FanoutCapabilityBatchDescription
	total, cursor := root.ShardTotal, root.CapabilityCursor
	if total <= 0 || total > s.description.Config.FanoutMaxMembers || total > MaxSnapshotMembers || cursor < 0 || cursor > total {
		return nil, nil, empty, ErrFanoutCapabilityInput
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(root.FanoutID)
	if err != nil {
		return nil, nil, empty, ErrFanoutCapabilityInput
	}
	state, err := root.State.WireName()
	if err != nil {
		return nil, nil, empty, ErrFanoutCapabilityInput
	}
	codec, err := root.WireCodec.WireName()
	if err != nil {
		return nil, nil, empty, ErrFanoutCapabilityInput
	}
	count := min(total, s.description.Config.FanoutDeliveryBatchSize)
	next := (cursor + count) % total
	keys := []string{rootKey}
	args := []any{
		root.FanoutID, root.Qualifier, root.RootRunID, strconv.FormatInt(int64(root.RootAttempt), 10), root.RootJobName,
		strconv.FormatUint(uint64(root.RootScheduleShard), 10), state, strconv.FormatInt(int64(total), 10),
		strconv.FormatInt(int64(cursor), 10), strconv.FormatInt(int64(count), 10), strconv.FormatInt(observedAt, 10),
		root.WorkerName, strconv.FormatInt(root.ContractRevision, 10), root.SchemaID, codec,
		strconv.FormatInt(int64(root.DeliveryCursor), 10),
	}
	if observedAt == 0 {
		for offset := range count {
			seq := int64((cursor + offset) % total)
			key, keyErr := k.FanoutShard(root.FanoutID, seq)
			execution, idErr := k.ExecutionKey(root.FanoutID, seq)
			if keyErr != nil || idErr != nil {
				return nil, nil, empty, ErrFanoutCapabilityInput
			}
			keys = append(keys, key)
			args = append(args, execution)
		}
	}
	return keys, args, FanoutCapabilityBatchDescription{
		FanoutID:   root.FanoutID,
		Bucket:     root.Bucket,
		Cursor:     cursor,
		NextCursor: next,
		Scanned:    count,
		ShardTotal: total,
	}, nil
}

// Description 业务作用：显式查看已核对的窗口和候选，保持原观察的成员与顺序独立。
// 参数说明: 无。
// 返回：带独立成员切片的描述。空批次拒绝，公开描述不能用于推进原游标。
func (b *FanoutCapabilityBatch) Description() (FanoutCapabilityBatchDescription, error) {
	if b == nil || b.profile == nil {
		return FanoutCapabilityBatchDescription{}, ErrFanoutCapabilityInput
	}
	v := b.description
	v.Members = append([]FanoutCapabilityMember(nil), v.Members...)
	v.PendingDeliveries = append([]FanoutCapabilityMember(nil), v.PendingDeliveries...)
	return v, nil
}

// String 业务作用：避免默认格式化带出业务身份或替换目标。
// 参数说明: 无。
// 返回：固定批次类别。
func (b FanoutCapabilityBatch) String() string {
	return "job.FanoutCapabilityBatch"
}

// GoString 业务作用：详细格式化仍隐藏候选坐标。
// 参数说明: 无。
// 返回：固定批次类别。
func (b FanoutCapabilityBatch) GoString() string {
	return b.String()
}

// LogValue 业务作用：使结构日志不隐式输出旧目标、租约身份或其它监视器数据。
// 参数说明: 无。
// 返回：固定日志属性。
func (b FanoutCapabilityBatch) LogValue() slog.Value {
	return slog.StringValue(b.String())
}
