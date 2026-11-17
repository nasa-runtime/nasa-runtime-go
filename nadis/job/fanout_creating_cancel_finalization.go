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
	ErrFanoutCreatingFinalizationRequest  = errors.New("nadis/job: creating final observation plan rejected")
	ErrFanoutCreatingFinalizationRead     = errors.New("nadis/job: creating final observation unavailable")
	ErrFanoutCreatingFinalizationRecord   = errors.New("nadis/job: creating final evidence malformed")
	ErrFanoutCreatingFinalizationNotReady = errors.New("nadis/job: creating cancellation batches are not complete")
	ErrFanoutCreatingFinalizationLedger   = errors.New("nadis/job: creating cancellation final ledger inconsistent")
)

//go:embed lua/read_fanout_creating_cancel_finalization.lua
var readFanoutCreatingCancelFinalizationTemplate string

var readFanoutCreatingCancelFinalizationScript = strings.Replace(
	strings.Replace(readFanoutCreatingCancelFinalizationTemplate, "-- CREATING_PUBLICATION_READER", readFanoutCreatingPublicationScript, 1),
	"-- CREATING_CANCEL_LEDGER_READER", verifyFanoutCreatingCancelLedgerScript, 1,
)

// ReadFanoutCreatingCancelFinalization 业务作用：以独立类型原子确认原计划全部物理取消及独立缺席覆盖，不让声明计数或旧全物理证明代替完整批次责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原预算，覆盖真实读取、完整解释、defer和最终日志。
// - request：同私有来源及完整配置的原Add计划，携带真实Begin与Prepare、冻结创建选择和完整成员顺序。
// 返回：全部固定创建取消批次完整、现有片真实CANCELLED、缺席逐批完整登记且全量索引退出的只读证据；任一未处理、部分字段、孤立动作或计数矛盾整体拒绝。不读取业务正文或创建marker，不最终化、完成普通根、标记对账或清除Unknown。
func (p *RuntimeProfile) ReadFanoutCreatingCancelFinalization(ctx context.Context, request *FanoutAddShardsRequest) (proof *FanoutCreatingCancelFinalizationProof, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if request == nil || request.state == nil || len(request.state.batches) == 0 {
		return nil, ErrFanoutCreatingFinalizationRequest
	}
	r := request.state
	b := r.batches[0].begun
	if b.prepared.declaration.keyspace != s.layout.keyspace || b.config != s.description.Config || b.prepared.config != s.description.Config || b.prepared.declaration.config != s.description.Config {
		return nil, ErrFanoutCreatingFinalizationRequest
	}
	control, planErr := s.fanoutCreatingPublicationPlan(r)
	if planErr != nil {
		return nil, ErrFanoutCreatingFinalizationRequest
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCreatingFinalization(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			proof, err = nil, ErrFanoutCreatingFinalizationRead
		}
		s.observeFanoutCreatingFinalization(proof, err)
	}()
	s.recoverFanoutCreatingFinalizationCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 只读证据必须依赖既有运行声明，原计划存在不能成为新建持久权威的理由。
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
		return nil, ErrFanoutCreatingFinalizationRead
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
	// 全量最终证据不能从进行中的legacy取消游标拼接，也不能夹带已经开始的最终发布或回收。
	if v.CancelCursor != 0 {
		completed = true
		return nil, ErrFanoutCancelBatchStale
	}
	if v.ShardTotal != r.description.ShardTotal || v.ExpireAt != 0 || v.CleanupCursor != 0 || v.ReconciledAt != 0 {
		completed = true
		return nil, ErrFanoutCreatingFinalizationRecord
	}
	metadataKeys, args, planErr := s.fanoutCancelMetadataPlan(v, v.ShardTotal)
	ledger, ledgerErr := s.fanoutCreatingCancelLedgerDigest(r, v)
	k := &Keyspace{state: s.layout.keyspace}
	indices, indexErr := k.Fanout(v.Bucket)
	if planErr != nil || ledgerErr != nil || indexErr != nil {
		completed = true
		return nil, ErrFanoutCreatingFinalizationRecord
	}
	keys := []string{metadataKeys[0], metadataKeys[1], indices.Receipts, indices.Ready, indices.Leases}
	keys = append(keys, metadataKeys[2:]...)
	args = append(args, control, ledger, strconv.FormatInt(int64(s.description.Config.FanoutCleanupBatchSize), 10), strconv.FormatInt(s.description.Config.MinScanIntervalMillis, 10))
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 物理终态、缺席覆盖、全部完成批次与watch在同次Lua核对，网络间隔中的分别成立不能组成最终证据。
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutCreatingCancelFinalizationScript, keys, args...).Result()
	if ctx.Err() != nil {
		proof, err = nil, ErrLayoutContext
	} else if commandErr != nil {
		proof, err = nil, ErrFanoutCreatingFinalizationRead
	} else {
		proof, err = s.parseFanoutCreatingFinalization(raw, r, v, keys, ledger)
		if ctx.Err() != nil {
			proof, err = nil, ErrLayoutContext
		}
	}
	completed = true
	return proof, err
}

// parseFanoutCreatingFinalization 业务作用：整体核对明确的创建最终证据标记、全量物理控制和全部固定批次，不把普通发布观察升级为最终许可。
// 参数说明：
// - raw：同次Lua完整响应，不调用任意对象方法。
// - request：入口冻结的原Add计划，限定来源、成员及分批策略。
// - root：原只读根投影，脚本已复验同一保护及创建合同。
// - keys：本次真实预检的原5+N键。
// - ledger：由同完整配置、原计划及取消保护派生的共同账摘要。
// 返回：独立typed只读证据；未知、部分、范围、计数或时序不成立整体拒绝，不交付前缀或写入任何完成事实。
func (s *runtimeProfileState) parseFanoutCreatingFinalization(raw any, request *fanoutAddShardsRequestState, root FanoutRootRecordDescription, keys []string, ledger string) (*FanoutCreatingCancelFinalizationProof, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 20 {
		return nil, ErrFanoutCreatingFinalizationRead
	}
	name, ok := fields[0].(string)
	if !ok {
		return nil, ErrFanoutCreatingFinalizationRead
	}
	if name != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutCreatingFinalizationRead
		}
		if name == "NOT_READY" {
			return nil, ErrFanoutCreatingFinalizationNotReady
		}
		if name == "LEDGER_MISMATCH" {
			return nil, ErrFanoutCreatingFinalizationLedger
		}
		_, err := s.parseFanoutCreatingPublication(raw, request, root)
		if err == ErrFanoutCreatingPublicationRead {
			err = ErrFanoutCreatingFinalizationRead
		}
		return nil, err
	}
	if len(fields) != 20 {
		return nil, ErrFanoutCreatingFinalizationRecord
	}
	marker, markerOK := fields[15].(string)
	observedLedger, ledgerOK := fields[16].(string)
	batchText, batchOK := fields[17].(string)
	absentText, absentOK := fields[18].(string)
	if !markerOK || marker != "CREATING_FINAL_CHECKED" || !ledgerOK || observedLedger != ledger || !batchOK || !absentOK {
		return nil, ErrFanoutCreatingFinalizationRecord
	}
	batchSize, sizeErr := runRecordInteger(batchText)
	absent, absentErr := runRecordInteger(absentText)
	if sizeErr != nil || absentErr != nil || batchSize != int64(s.description.Config.FanoutCleanupBatchSize) || batchSize <= 0 || absent <= 0 || absent > int64(root.ShardTotal) {
		return nil, ErrFanoutCreatingFinalizationRecord
	}
	publication, err := s.parseFanoutCreatingPublication(fields[:15], request, root)
	if err != nil {
		return nil, err
	}
	v := publication.state.batch.description
	count := (int64(root.ShardTotal)-1)/batchSize + 1
	rows, ok := fields[19].([]any)
	if !ok || int64(len(rows)) != count || int64(v.CancelledCount)+absent != int64(root.ShardTotal) || v.CancelledCount != v.CreatedShardCount {
		return nil, ErrFanoutCreatingFinalizationLedger
	}
	actions := make([]FanoutCreatingCancelBatchEvidence, len(rows))
	intents := make(map[string]struct{}, len(rows))
	var totalPhysical, totalAbsent int64
	var lastWatch int64
	for index, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok || len(row) != 9 {
			return nil, ErrFanoutCreatingFinalizationRecord
		}
		var values [9]int64
		var intent string
		for field, rawValue := range row {
			text, ok := rawValue.(string)
			if !ok {
				return nil, ErrFanoutCreatingFinalizationRecord
			}
			if field == 3 {
				if !snapshotDigestText(text) {
					return nil, ErrFanoutCreatingFinalizationRecord
				}
				// 每份完整动作绑定固定范围，重复摘要不能被计入另一批以补齐覆盖。
				if _, exists := intents[text]; exists {
					return nil, ErrFanoutCreatingFinalizationLedger
				}
				intents[text] = struct{}{}
				intent = text
				continue
			}
			values[field], err = runRecordInteger(text)
			if err != nil {
				return nil, ErrFanoutCreatingFinalizationRecord
			}
		}
		first := int64(index) * batchSize
		length := min(batchSize, int64(root.ShardTotal)-first)
		if values[0] != int64(index) || values[1] != first || values[2] != length || values[4] < v.ProtectedAt || values[4] > v.RedisNow || s.description.Config.MinScanIntervalMillis > MaxPersistentInteger-values[4] || values[5] != values[4]+s.description.Config.MinScanIntervalMillis || values[6]+values[7]+values[8] != length {
			return nil, ErrFanoutCreatingFinalizationRecord
		}
		var physical, missing, atApplied int64
		for seq := first; seq < first+length; seq++ {
			shard := v.Shards[seq]
			if shard.Exists {
				if shard.State != StateCancelled {
					return nil, ErrFanoutCreatingFinalizationNotReady
				}
				physical++
				if shard.FinishedAt == values[4] {
					atApplied++
				}
			} else {
				missing++
			}
		}
		if physical != values[6]+values[8] || missing != values[7] || atApplied < values[6] {
			return nil, ErrFanoutCreatingFinalizationLedger
		}
		totalPhysical, totalAbsent = totalPhysical+physical, totalAbsent+missing
		lastWatch = max(lastWatch, values[5])
		actions[index] = FanoutCreatingCancelBatchEvidence{
			BatchIndex:       int32(index),
			Start:            int32(first),
			Count:            int32(length),
			IntentDigest:     intent,
			AppliedAt:        values[4],
			NextWatchAt:      values[5],
			Cancelled:        int32(values[6]),
			AbsentRegistered: int32(values[7]),
			AlreadyCancelled: int32(values[8]),
		}
	}
	if totalPhysical != int64(v.CancelledCount) || totalAbsent != absent || totalAbsent != int64(root.ShardTotal-v.CreatedShardCount) || lastWatch != v.NextWatchAt {
		return nil, ErrFanoutCreatingFinalizationLedger
	}
	// 保留已整体解释的原wire控制，最终发布逐项复验全部范围，不能由重新拼装的部分投影省略既有责任。
	wire, wireErr := json.Marshal(fields)
	if wireErr != nil || len(wire) > MaxFanoutCancelFinalizationBytes {
		return nil, ErrFanoutCreatingFinalizationRecord
	}
	return &FanoutCreatingCancelFinalizationProof{state: &fanoutCreatingCancelFinalizationProofState{
		publication: publication.state,
		ledger:      ledger,
		batchSize:   int32(batchSize),
		absent:      int32(absent),
		actions:     actions,
		keys:        append([]string(nil), keys...),
		wire:        string(wire),
	}}, nil
}
