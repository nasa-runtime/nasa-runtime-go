package job

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

var (
	ErrFanoutCreatingPublicationRequest     = errors.New("nadis/job: original creating publication plan rejected")
	ErrFanoutCreatingPublicationRead        = errors.New("nadis/job: creating publication observation unavailable")
	ErrFanoutCreatingPublicationRecord      = errors.New("nadis/job: creating publication control evidence rejected")
	ErrFanoutCreatingPublicationLedger      = errors.New("nadis/job: creating publication ledger inconsistent")
	ErrFanoutCreatingPublicationUnconfirmed = errors.New("nadis/job: unconfirmed publication has physical members")
	ErrFanoutCreatingPublicationCommitted   = errors.New("nadis/job: creating publication has commit evidence")
)

//go:embed lua/read_fanout_creating_publication.lua
var readFanoutCreatingPublicationTemplate string

var readFanoutCreatingPublicationScript = strings.Replace(readFanoutCreatingPublicationTemplate, "-- CANCEL_METADATA_READER", readFanoutCancelBatchScript, 1)

type fanoutCreatingPublicationControl struct {
	Contract      []string
	PrepareDigest string
	BeginDigest   string
	Deadline      string
	PlanDigest    string
	BatchSize     int32
	BatchCount    int32
	PayloadBytes  int64
	Batches       []string
	Shards        [][6]string
}

// ReadFanoutCreatingPublication 业务作用：在完整取消保护下按原私有创建计划核对逐批发布与物理控制记录，不以计数或缺席替代完整账本。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖真实读取、完整解释、defer和最终日志。
// - request：本profile同私有来源及完整配置的原Add计划，携带真实Begin与Prepare确认及冻结成员顺序。
// 返回：零取消游标、无任何Commit意图的完整创建发布观察；未确认批次有物理成员、已确认批次缺片、账本矛盾或执行索引残留整体拒绝。不读取业务正文、不创建marker或stub、不补计数、执行取消、完成根、清未知或证明旧业务退出。
func (p *RuntimeProfile) ReadFanoutCreatingPublication(ctx context.Context, request *FanoutAddShardsRequest) (publication *FanoutCreatingPublication, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || len(request.state.batches) == 0 {
		return nil, ErrFanoutCreatingPublicationRequest
	}
	r := request.state
	b := r.batches[0].begun
	if b.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config || b.prepared.config != s.description.Config || b.prepared.declaration.config != s.description.Config {
		return nil, ErrFanoutCreatingPublicationRequest
	}
	control, planErr := s.fanoutCreatingPublicationPlan(r)
	if planErr != nil {
		return nil, planErr
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCreatingPublication(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			publication, err = nil, ErrFanoutCreatingPublicationRead
		}
		s.observeFanoutCreatingPublication(publication, err)
	}()
	s.recoverFanoutCreatingPublicationCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 观察只借既有配置，不以原计划存在为由创建另一份持久运行权威。
	marker, markerErr := s.layout.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if markerErr != nil {
		completed = true
		if markerErr == redis.Nil {
			return nil, ErrLayoutUnconfirmed
		}
		return nil, ErrFanoutCreatingPublicationRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	root, readErr := s.layout.readFanoutRoot(ctx, b.description.FanoutID, b.description.Keys[0])
	if readErr != nil {
		completed = true
		return nil, readErr
	}
	if root == nil {
		completed = true
		return nil, ErrFanoutCancelBatchMissing
	}
	v := *root.description
	if v.State != FanoutRootCancelling {
		completed = true
		return nil, ErrFanoutCancelBatchState
	}
	// 全量观察从零游标取得同次证据，进行中的有界取消轮次不能用另一段范围拼接。
	if v.CancelCursor != 0 {
		completed = true
		return nil, ErrFanoutCancelBatchStale
	}
	if v.ShardTotal != r.description.ShardTotal || v.ExpireAt != 0 || v.CleanupCursor != 0 || v.ReconciledAt != 0 {
		completed = true
		return nil, ErrFanoutCreatingPublicationRecord
	}
	metadataKeys, args, planErr := s.fanoutCancelMetadataPlan(v, v.ShardTotal)
	k := &Keyspace{state: s.layout.keyspace}
	indices, indexErr := k.Fanout(v.Bucket)
	if planErr != nil || indexErr != nil {
		completed = true
		return nil, ErrFanoutCreatingPublicationRecord
	}
	keys := []string{metadataKeys[0], metadataKeys[1], indices.Receipts, indices.Ready, indices.Leases}
	keys = append(keys, metadataKeys[2:]...)
	args = append(args, control)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 完整账本、原计划路由与执行索引必须在同次Lua成立，不能用网络间隔中的各自成立替代。
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutCreatingPublicationScript, keys, args...).Result()
	if ctx.Err() != nil {
		publication, err = nil, ErrLayoutContext
	} else if commandErr != nil {
		publication, err = nil, ErrFanoutCreatingPublicationRead
	} else {
		publication, err = s.parseFanoutCreatingPublication(raw, r, v)
		if ctx.Err() != nil {
			publication, err = nil, ErrLayoutContext
		}
	}
	completed = true
	return publication, err
}

// fanoutCreatingPublicationPlan 业务作用：仅从原不可变计划提取有界合同、批次摘要及路由控制，观察命令不携带业务正文。
// 参数说明：
// - request：同私有来源及完整配置的原Add计划，至少包含一个真实创建批次。
// 返回：最多MaxFanoutCreatingPublicationBytes的固定JSON控制材料；派生、批次关系或预算不成立整体拒绝，不访问Redis。
func (s *runtimeProfileState) fanoutCreatingPublicationPlan(request *fanoutAddShardsRequestState) (string, error) {
	v := request.description
	b := request.batches[0].begun
	_, prepared, err := s.fanoutRootPreparePlan(b.prepared)
	if err != nil {
		return "", ErrFanoutCreatingPublicationRequest
	}
	begin := s.fanoutBeginArguments(b, prepared[17].(string))
	c := fanoutCreatingPublicationControl{
		PrepareDigest: prepared[17].(string),
		BeginDigest:   begin[17].(string),
		Deadline:      strconv.FormatInt(b.description.PreparedDeadlineAt, 10),
		PlanDigest:    v.PlanDigest,
		BatchSize:     v.BatchSize,
		BatchCount:    v.BatchCount,
		PayloadBytes:  v.PayloadBytes,
		Batches:       make([]string, len(request.batches)),
		Shards:        make([][6]string, 0, int(v.ShardTotal)),
	}
	for index, value := range b.description.Arguments {
		if index != 4 {
			c.Contract = append(c.Contract, value)
		}
	}
	for index, batch := range request.batches {
		if batch.begun != b || batch.config != s.description.Config || batch.description.PlanDigest != v.PlanDigest {
			return "", ErrFanoutCreatingPublicationRequest
		}
		c.Batches[index] = fanoutAddShardsBatchDigest(batch)
		for offset := 0; offset < int(batch.description.Count); offset++ {
			args := batch.description.Arguments[4+offset*15:]
			c.Shards = append(c.Shards, [6]string{args[0], args[9], args[10], args[11], args[12], args[13]})
		}
	}
	if len(c.Shards) != int(v.ShardTotal) || len(c.Batches) != int(v.BatchCount) {
		return "", ErrFanoutCreatingPublicationRequest
	}
	body, err := json.Marshal(c)
	if err != nil || len(body) > MaxFanoutCreatingPublicationBytes {
		return "", ErrFanoutCreatingPublicationRequest
	}
	return string(body), nil
}

// parseFanoutCreatingPublication 业务作用：整体解释原计划逐批发布与完整物理控制观察，普通元数据回复不能升级为发布账本证明。
// 参数说明：
// - raw：同次Lua的完整控制投影、明确证明标记与逐批确认。
// - request：入口冻结的原私有Add计划，禁止从响应更换分批边界。
// - root：原只读根投影，脚本已经复验完整取消保护和当前控制合同。
// 返回：同原计划不可变观察；未知类别、畸形、缺项或逐批与物理记录不一致整体拒绝，不交付部分证明。
func (s *runtimeProfileState) parseFanoutCreatingPublication(raw any, request *fanoutAddShardsRequestState, root FanoutRootRecordDescription) (*FanoutCreatingPublication, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutCreatingPublicationRead
	}
	name, ok := fields[0].(string)
	if !ok {
		return nil, ErrFanoutCreatingPublicationRead
	}
	if name != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutCreatingPublicationRead
		}
		switch name {
		case "LEDGER_MISMATCH":
			return nil, ErrFanoutCreatingPublicationLedger
		case "UNCONFIRMED":
			return nil, ErrFanoutCreatingPublicationUnconfirmed
		case "COMMIT_PRESENT":
			return nil, ErrFanoutCreatingPublicationCommitted
		case "PUBLICATION_MISMATCH":
			return nil, ErrFanoutCreatingPublicationRecord
		default:
			err := fanoutCancelBatchRefusal(name)
			if err == ErrFanoutCancelBatchRead {
				err = ErrFanoutCreatingPublicationRead
			}
			return nil, err
		}
	}
	if len(fields) != 15 {
		return nil, ErrFanoutCreatingPublicationRecord
	}
	marker, ok := fields[13].(string)
	if !ok || marker != "PUBLICATION_CHECKED" {
		return nil, ErrFanoutCreatingPublicationRecord
	}
	flags, ok := fields[14].([]any)
	if !ok || len(flags) != len(request.batches) {
		return nil, ErrFanoutCreatingPublicationRecord
	}
	batch, err := s.parseFanoutCancelBatch(fields[:13], root, root.ShardTotal)
	if err != nil {
		return nil, err
	}
	published := make([]bool, len(flags))
	created, cancelled := int32(0), int32(0)
	for index, flag := range flags {
		text, ok := flag.(string)
		if !ok || (text != "0" && text != "1") {
			return nil, ErrFanoutCreatingPublicationRecord
		}
		published[index] = text == "1"
		b := request.batches[index].description
		if published[index] {
			created += b.Count
		}
		for offset := int32(0); offset < b.Count; offset++ {
			row := batch.state.description.Shards[b.Offset+offset]
			args := request.batches[index].description.Arguments[4+int(offset)*15:]
			if row.Exists != published[index] || row.Seq != int64(b.Offset+offset) || row.ExecutionKey != args[9] {
				return nil, ErrFanoutCreatingPublicationRecord
			}
			if !row.Exists {
				continue
			}
			heartbeat, parseErr := strconv.ParseInt(args[12], 10, 64)
			if parseErr != nil || row.TargetNodeIdentity != args[10] || row.TargetStartupID != args[11] || row.TargetHeartbeatRevision != heartbeat || row.OriginExecutorID != args[13] || row.AssignmentEpoch != 0 || row.AssignmentCount != 1 || row.Attempt != 0 || row.AttemptToken != 0 || row.Owner != "" || row.LeaseUntil != 0 || row.InboxMessageID != "" || row.ReceiptRetryCount != 0 || row.ReadyWakeupCount != 0 || row.CancelRequestedAt != 0 {
				return nil, ErrFanoutCreatingPublicationRecord
			}
			if row.State == StateCancelled {
				if row.FinishedAt <= 0 || row.FinishedAt > batch.state.description.RedisNow || row.ResultCode != ResultCancelled {
					return nil, ErrFanoutCreatingPublicationRecord
				}
				cancelled++
			} else if row.State != StateAwaitingReceipt || row.FinishedAt != 0 || row.ResultCode != 0 {
				return nil, ErrFanoutCreatingPublicationRecord
			}
		}
	}
	v := batch.state.description
	if created != v.CreatedShardCount || cancelled != v.CancelledCount || v.SuccessCount != 0 || v.FailedCount != 0 || v.DeadCount != 0 || v.SkippedCount != 0 || v.SnapshotID != request.batches[0].begun.description.SnapshotID {
		return nil, ErrFanoutCreatingPublicationRecord
	}
	return &FanoutCreatingPublication{state: &fanoutCreatingPublicationState{
		plan:      request,
		batch:     batch.state,
		published: published,
	}}, nil
}
