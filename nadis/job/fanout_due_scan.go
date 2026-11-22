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
func (l *Layout) ScanFanoutDue(ctx context.Context, bucket, limit uint32) (snapshot *FanoutDueSnapshot, err error) {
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
	raw, commandErr = s.source.client.Eval(ctx, scanFanoutDueScript, []string{
		indexes.Roots,
		indexes.Receipts,
		indexes.Ready,
		indexes.Leases,
		indexes.GC,
	}, strconv.FormatUint(uint64(limit), 10)).Result()
	if commandErr != nil {
		err = ErrFanoutDueScanRead
	} else {
		snapshot, err = s.parseFanoutDueScan(raw, bucket, limit)
	}
	if ctx.Err() != nil {
		snapshot, err = nil, ErrLayoutContext
	}
	completed = true
	return snapshot, err
}
