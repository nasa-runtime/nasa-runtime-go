package job

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
)

const MaxFanoutDueScanItems = 4096

var (
	ErrFanoutDueScanInput  = errors.New("nadis/job: fanout index scan input rejected")
	ErrFanoutDueScanRead   = errors.New("nadis/job: fanout index scan unavailable")
	ErrFanoutDueScanRecord = errors.New("nadis/job: fanout index scan snapshot rejected")
)

//go:embed lua/scan_fanout_due.lua
var scanFanoutDueScript string

// ScanFanoutDue 业务作用：在同一服务端时刻只读扫描原桶四类期限索引，交付持久重驱候选而不推进任何状态。
// 参数说明：
// - ctx：存活且剩余最多30秒的调用预算，覆盖来源、解释和最终日志的真实退出。
// - bucket：原冻结布局内的Fanout桶，不接收其它来源的自由索引键。
// - limit：每个期限索引1至MaxFanoutDueScanItems的明确候选上限。
// 返回：四组全部有效时交付独立快照；输入、布局或记录不成立整体拒绝，不补marker、授予租约或隐式重发通知。
func (l *Layout) ScanFanoutDue(ctx context.Context, bucket, limit uint32) (*FanoutDueSnapshot, error) {
	return scanFanoutIndexes(l, ctx, bucket, limit, false, (*layoutState).parseFanoutDueScan)
}

// ScanFanoutWatchDue 业务作用：在原桶的 roots/watch 索引内选取已到期根，供根观察与对账协调器确定候选顺序。
// 参数说明：
// - ctx：存活且剩余最多30秒的调用预算，覆盖只读确认、扫描和诊断的真实退出。
// - bucket：原冻结布局内的 Fanout 桶。
// - limit：1至MaxFanoutDueScanItems的候选上限。
// 返回：同次服务端时刻、根索引总数、最小分数和有界候选；布局、时钟或候选不成立时整体拒绝。候选不保证根仍存在，后续推进必须复验当前状态。
func (l *Layout) ScanFanoutWatchDue(ctx context.Context, bucket, limit uint32) (*FanoutWatchDueSnapshot, error) {
	return scanFanoutIndexes(l, ctx, bucket, limit, true, (*layoutState).parseFanoutWatchDueScan)
}

// scanFanoutIndexes 业务作用：在共同的只读确认与来源责任内扫描原桶索引，按入口的固定合同解释整个回执。
// 参数说明：
// - l：冻结布局，决定私有来源和桶键。
// - ctx：本次扫描与解释共享的存活预算。
// - bucket：原冻结布局内的 Fanout 桶。
// - limit：每组候选上限。
// - watchOnly：选择只读 roots/watch；否则读取根总数与四类期限索引。
// - parse：入口固定的回执解释，必须在释放来源额度前结束。
// 返回：通过整批验证的快照或固定错误；不补建布局证据，不推进任何索引状态。
func scanFanoutIndexes[T any](l *Layout, ctx context.Context, bucket, limit uint32, watchOnly bool, parse func(*layoutState, any, uint32, uint32) (*T, error)) (snapshot *T, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	if limit == 0 || limit > MaxFanoutDueScanItems {
		return nil, ErrFanoutDueScanInput
	}
	s := l.state
	keyspace := &Keyspace{state: s.keyspace}
	indexes, err := keyspace.Fanout(bucket)
	if err != nil {
		return nil, ErrFanoutDueScanInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	select {
	case s.source.slots <- struct{}{}:
	default:
		if d := s.fanoutDueScanBusy.Failure(); d.Emit {
			jobLogger.Warn("RedisJob fanout index scan capacity refused", "source_id", s.source.id, "layout_id", s.id, "operation", "fanout_due_scan", "reason", "source_busy", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
		}
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			snapshot, err = nil, ErrFanoutDueScanRead
		}
		s.observeFanoutDueScan(err)
	}()
	if d := s.fanoutDueScanBusy.Recovery(); d.Emit {
		jobLogger.Info("RedisJob fanout index scan capacity recovered", "source_id", s.source.id, "layout_id", s.id, "operation", "fanout_due_scan", "suppressed", d.Suppressed, "event_sequence", d.Sequence)
	}
	// 恢复诊断也属于真实责任；它耗尽原预算时不能再开启marker或候选读取。
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	// 候选解释依赖原布局，只读复验不能补建marker，也不把随后同桶扫描扩成跨槽事务。
	raw, commandErr := s.source.client.Eval(ctx, readExecutionMarkerScript, []string{s.marker}, s.description.Fingerprint).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if commandErr != nil {
		completed = true
		return nil, ErrFanoutDueScanRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) != 1 {
		completed = true
		return nil, ErrFanoutDueScanRead
	}
	code, ok := fields[0].(string)
	if !ok || code != "OK" {
		completed = true
		if ok && code == "ABSENT" {
			return nil, ErrLayoutUnconfirmed
		}
		if ok && (code == "MISMATCH" || code == "LIMIT") {
			return nil, ErrLayoutMismatch
		}
		return nil, ErrFanoutDueScanRead
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	keys := []string{indexes.Roots}
	if !watchOnly {
		keys = append(keys, indexes.Receipts, indexes.Ready, indexes.Leases, indexes.GC)
	}
	raw, commandErr = s.source.client.Eval(ctx, scanFanoutDueScript, keys, strconv.FormatUint(uint64(limit), 10)).Result()
	if commandErr != nil {
		err = ErrFanoutDueScanRead
	} else {
		snapshot, err = parse(s, raw, bucket, limit)
	}
	if ctx.Err() != nil {
		snapshot, err = nil, ErrLayoutContext
	}
	completed = true
	return snapshot, err
}
