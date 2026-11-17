package job

import (
	"context"
	_ "embed"
	"errors"
	"strings"

	"github.com/redis/go-redis/v9"
)

var (
	ErrFanoutCancelFinalizationRead       = errors.New("nadis/job: fanout cancellation terminal observation unavailable")
	ErrFanoutCancelFinalizationRecord     = errors.New("nadis/job: fanout cancellation terminal evidence rejected")
	ErrFanoutCancelFinalizationNotReady   = errors.New("nadis/job: fanout cancellation records are not terminal")
	ErrFanoutCancelFinalizationIncomplete = errors.New("nadis/job: fanout cancellation terminal record absent")
	ErrFanoutCancelFinalizationCounters   = errors.New("nadis/job: fanout cancellation terminal counters inconsistent")
	ErrFanoutCancelFinalizationIndexes    = errors.New("nadis/job: fanout cancellation control indexes remain")
)

//go:embed lua/read_fanout_cancel_finalization.lua
var readFanoutCancelFinalizationTemplate string

var readFanoutCancelFinalizationScript = strings.Replace(readFanoutCancelFinalizationTemplate, "-- CANCEL_METADATA_READER", readFanoutCancelBatchScript, 1)

// ReadFanoutCancelFinalization 业务作用：在取消保护中原子核对全部持久分片终态、逐类计数与索引退出，为后续独立最终发布保留全量历史证据。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的预算，来源额度覆盖真实读取、完整解释、defer和最终日志。
// - fanoutID：本来源原32字符小写hex批次身份，不搜索或接管其它命名空间。
// 返回：同次全量终态证据；原根须CANCELLING、cursor为零且保护和Action完整，最多1024个完整现有终态与实际计数相符、无对应执行索引。不读取正文、不创建marker或补计数，不发布根终态、完成普通根或清未知，也不证明所有旧Handler已经真实退出。
func (p *RuntimeProfile) ReadFanoutCancelFinalization(ctx context.Context, fanoutID string) (proof *FanoutCancelFinalizationProof, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if !canonicalRunID(fanoutID) {
		return nil, ErrIdentifier
	}
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutCancelFinalization(nil, err)
		return nil, err
	}
	k := &Keyspace{state: s.layout.keyspace}
	rootKey, err := k.FanoutRoot(fanoutID)
	if err != nil {
		return nil, err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutCancelFinalization(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			proof, err = nil, ErrFanoutCancelFinalizationRead
		}
		s.observeFanoutCancelFinalization(proof, err)
	}()
	s.recoverFanoutCancelFinalizationCapacity()
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 全量证明只能借已有配置权威，观察不能为缺席marker创建新的运行合同。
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
		return nil, ErrFanoutCancelFinalizationRead
	}
	if marker != s.description.Fingerprint {
		completed = true
		return nil, ErrRuntimeProfileMismatch
	}
	root, readErr := s.layout.readFanoutRoot(ctx, fanoutID, rootKey)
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
	if v.CancelCursor != 0 {
		completed = true
		return nil, ErrFanoutCancelFinalizationNotReady
	}
	if v.ExpireAt != 0 || v.CleanupCursor != 0 || v.ReconciledAt != 0 {
		completed = true
		return nil, ErrFanoutCancelFinalizationRecord
	}
	if v.ShardTotal < 0 || int64(v.ShardTotal) > MaxSnapshotMembers {
		completed = true
		return nil, ErrFanoutCancelBatchLimit
	}
	metadataKeys, args, planErr := s.fanoutCancelMetadataPlan(v, v.ShardTotal)
	indices, indexErr := k.Fanout(v.Bucket)
	if planErr != nil || indexErr != nil {
		completed = true
		return nil, ErrFanoutCancelFinalizationRecord
	}
	keys := []string{metadataKeys[0], metadataKeys[1], indices.Receipts, indices.Ready, indices.Leases}
	keys = append(keys, metadataKeys[2:]...)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 全量终态与三个索引在同次脚本内比较，不能将跨读取时刻的各自成立拼成不存在的完成证据。
	raw, commandErr := s.layout.source.client.Eval(ctx, readFanoutCancelFinalizationScript, keys, args...).Result()
	if ctx.Err() != nil {
		proof, err = nil, ErrLayoutContext
	} else if commandErr != nil {
		proof, err = nil, ErrFanoutCancelFinalizationRead
	} else {
		proof, err = s.parseFanoutCancelFinalization(raw, v, keys)
		if ctx.Err() != nil {
			proof, err = nil, ErrLayoutContext
		}
	}
	completed = true
	return proof, err
}

// parseFanoutCancelFinalization 业务作用：整体核对原全量记录和独立索引退出标记，不让普通单页回复或错误计数成为最终发布材料。
// 参数说明：
// - raw：同次全量脚本的完整响应。
// - root：原固定取消根投影，脚本已再次复验合同和零游标。
// - keys：本次实际只读root/watch/三个索引及全部原序分片键。
// 返回：同来源不可变历史证据；未终态、缺席、计数或索引不一致及畸形整体拒绝，不交付前缀或扩大普通取消批次权限。
func (s *runtimeProfileState) parseFanoutCancelFinalization(raw any, root FanoutRootRecordDescription, keys []string) (*FanoutCancelFinalizationProof, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutCancelFinalizationRead
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, ErrFanoutCancelFinalizationRead
	}
	if name != "OK" {
		if len(fields) != 1 {
			return nil, ErrFanoutCancelFinalizationRead
		}
		switch name {
		case "NOT_READY":
			return nil, ErrFanoutCancelFinalizationNotReady
		case "INCOMPLETE":
			return nil, ErrFanoutCancelFinalizationIncomplete
		case "COUNT_MISMATCH":
			return nil, ErrFanoutCancelFinalizationCounters
		case "INDEX_MISMATCH":
			return nil, ErrFanoutCancelFinalizationIndexes
		default:
			err := fanoutCancelBatchRefusal(name)
			if err == ErrFanoutCancelBatchRead {
				err = ErrFanoutCancelFinalizationRead
			}
			return nil, err
		}
	}
	if len(fields) != 14 {
		return nil, ErrFanoutCancelFinalizationRecord
	}
	indexProof, ok := fields[13].(string)
	if !ok || indexProof != "INDEXES_CLEAR" {
		return nil, ErrFanoutCancelFinalizationRecord
	}
	batch, err := s.parseFanoutCancelBatch(fields[:13], root, root.ShardTotal)
	if err != nil {
		return nil, ErrFanoutCancelFinalizationRecord
	}
	v := batch.state.description
	var counts [5]int32
	for _, row := range v.Shards {
		if !row.Exists {
			return nil, ErrFanoutCancelFinalizationIncomplete
		}
		index := -1
		switch row.State {
		case StateSucceeded:
			index = 0
		case StateFailed:
			index = 1
		case StateDead:
			index = 2
		case StateSkipped:
			index = 3
		case StateCancelled:
			index = 4
		default:
			return nil, ErrFanoutCancelFinalizationNotReady
		}
		if row.Owner != "" || row.LeaseUntil != 0 || row.FinishedAt <= 0 || row.FinishedAt > v.RedisNow || row.ResultCode == 0 {
			return nil, ErrFanoutCancelFinalizationRecord
		}
		counts[index]++
	}
	if counts != ([5]int32{v.SuccessCount, v.FailedCount, v.DeadCount, v.SkippedCount, v.CancelledCount}) {
		return nil, ErrFanoutCancelFinalizationCounters
	}
	return &FanoutCancelFinalizationProof{state: &fanoutCancelFinalizationProofState{
		batch: batch.state,
		keys:  append([]string(nil), keys...),
	}}, nil
}
