package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

const MaxRunDueScanItems = 4096

var (
	ErrRunDueScanInput  = errors.New("nadis/job: run index scan input rejected")
	ErrRunDueScanRead   = errors.New("nadis/job: run index scan unavailable")
	ErrRunDueScanRecord = errors.New("nadis/job: run index scan snapshot rejected")
)

//go:embed lua/scan_run_due.lua
var scanRunDueScript string

type RunDueIndex uint8

const (
	RunDueLeases RunDueIndex = iota + 1
	RunDueWaiting
)

type RunDueEntry struct {
	RunID string
	DueAt int64
}

type RunDueDescription struct {
	Qualifier string
	Namespace string
	Shard     uint32
	Index     RunDueIndex
	RedisNow  int64
	HasNext   bool
	NextDueAt int64
	Entries   []RunDueEntry
}

type RunDueSnapshot struct {
	description *RunDueDescription
}

// ScanLeasesDue 业务作用：只读取得原分片内服务端已到期的租约候选，供宿主定位Run并请求受控恢复。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖读取、解释及最终日志。
// - shard：原冻结布局内的调度分片，不接收自由索引键。
// - limit：1至MaxRunDueScanItems的明确数量上限，不静默截断。
// 返回：完整不可变时刻及候选快照；不撤销owner、不取得领导权或Handler执行权，后续恢复必须重新复验当前状态和租约。
func (l *Layout) ScanLeasesDue(ctx context.Context, shard, limit uint32) (*RunDueSnapshot, error) {
	return l.scanRunIndexDue(ctx, shard, limit, RunDueLeases, nil)
}

// ScanWaitingDue 业务作用：只读取得原分片内创建等待已到期的Run坐标，供宿主显式接入Fanout创建中断收敛。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的总预算，覆盖读取、解释及最终日志。
// - shard：原冻结布局内的调度分片，不接收自由索引键。
// - limit：1至MaxRunDueScanItems的明确数量上限。
// 返回：完整不可变候选快照；不认定根已失败、不清理waiting、不改变assignment或授予普通恢复资格。
func (l *Layout) ScanWaitingDue(ctx context.Context, shard, limit uint32) (*RunDueSnapshot, error) {
	return l.scanRunIndexDue(ctx, shard, limit, RunDueWaiting, nil)
}

// scanRunIndexDue 业务作用：封闭选择原索引并保留真实来源责任，既有布局证据与同槽只读扫描分别核对。
// 参数说明：
// - ctx：本次最多30秒的存活预算。
// - shard：原明确分片。
// - limit：有界候选数量。
// - index：仅leases或waiting的内部固定选择。
// - publications：普通等待监视器可在同槽检查待公布凭据，普通索引查询传入空值。
// 返回：完整候选或固定读取错误；异常和取消不提前归还真实I/O及日志额度，不补建布局marker。
func (l *Layout) scanRunIndexDue(ctx context.Context, shard, limit uint32, index RunDueIndex, publications *nativeTimeoutScan) (snapshot *RunDueSnapshot, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	if limit == 0 || limit > MaxRunDueScanItems || index != RunDueLeases && index != RunDueWaiting {
		return nil, ErrRunDueScanInput
	}
	k := &Keyspace{state: l.state.keyspace}
	indexes, err := k.Shard(shard)
	if err != nil {
		return nil, ErrRunDueScanInput
	}
	if err = layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := l.state
	slot := int(index) - 1
	select {
	case s.source.slots <- struct{}{}:
	default:
		s.observeRunDueScan(index, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			snapshot, err = nil, ErrRunDueScanRead
		}
		s.observeRunDueScan(index, err)
	}()
	if d := s.runDueScanBusy[slot].Recovery(); d.Emit {
		jobLogger.Info("RedisJob run index scan capacity recovered",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", runDueOperation(index),
			"suppressed", d.Suppressed,
			"event_sequence", d.Sequence,
		)
	}
	// 读取不能自动采用未知布局或补写marker；有界只读确认也不构成随后索引的跨槽事务。
	raw, commandErr := s.source.client.Eval(
		ctx,
		readExecutionMarkerScript,
		[]string{s.marker},
		s.description.Fingerprint,
	).Result()
	if ctx.Err() != nil {
		completed = true
		return nil, ErrLayoutContext
	}
	if commandErr != nil {
		completed = true
		return nil, ErrRunDueScanRead
	}
	fields, ok := raw.([]any)
	if !ok || len(fields) != 1 {
		completed = true
		return nil, ErrRunDueScanRead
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
		return nil, ErrRunDueScanRead
	}
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	key := indexes.Leases
	if index == RunDueWaiting {
		key = indexes.Waiting
	}
	keys := []string{key}
	publicationLimit, history := "", ""
	if publications != nil {
		keys = append(keys, indexes.Waiting+nativeTimeoutPublicationSuffix, indexes.Completion)
		publicationLimit = strconv.FormatUint(uint64(publications.limit), 10)
		if publications.history {
			history = "HISTORY"
		}
	}
	raw, commandErr = s.source.client.Eval(ctx, scanRunDueScript, keys, strconv.FormatUint(uint64(limit), 10), publicationLimit, history).Result()
	if commandErr != nil {
		err = ErrRunDueScanRead
	} else {
		if publications != nil {
			raw, err = publications.read(raw)
		}
		if err == nil {
			snapshot, err = s.parseRunDueScan(raw, shard, limit, index)
		}
	}
	if ctx.Err() != nil {
		snapshot, err = nil, ErrLayoutContext
	}
	completed = true
	return snapshot, err
}

// parseRunDueScan 业务作用：整批核对共同时间、最小分数、候选顺序及Run身份，不能交付残缺或自相矛盾的恢复坐标。
// 参数说明：
// - raw：一次同槽只读脚本完整回复。
// - shard：原明确分片。
// - limit：原候选上限。
// - index：固定leases或waiting类别。
// 返回：不可变快照；任一形状、整数、重复、顺序或最小值不成立整体拒绝，不改变索引或授予恢复权。
func (s *layoutState) parseRunDueScan(raw any, shard, limit uint32, index RunDueIndex) (*RunDueSnapshot, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) < 2 || (len(fields)-2)%2 != 0 || (len(fields)-2)/2 > int(limit) {
		return nil, ErrRunDueScanRecord
	}
	texts := make([]string, len(fields))
	for n, field := range fields {
		text, ok := field.(string)
		bound := 16
		if n >= 2 && n%2 == 0 {
			bound = 32
		}
		if !ok || len(text) > bound {
			return nil, ErrRunDueScanRecord
		}
		texts[n] = text
	}
	now, err := runRecordInteger(texts[0])
	if err != nil || now <= 0 {
		return nil, ErrRunDueScanRecord
	}
	view := &RunDueDescription{
		Qualifier: s.source.qualifier,
		Namespace: s.keyspace.config.Namespace,
		Shard:     shard,
		Index:     index,
		RedisNow:  now,
		HasNext:   texts[1] != "",
		Entries:   make([]RunDueEntry, 0, (len(fields)-2)/2),
	}
	if view.HasNext {
		view.NextDueAt, err = runRecordInteger(texts[1])
		if err != nil {
			return nil, ErrRunDueScanRecord
		}
	}
	seen := make(map[string]struct{}, cap(view.Entries))
	for n := 2; n < len(texts); n += 2 {
		id := texts[n]
		if !canonicalRunID(id) {
			return nil, ErrRunDueScanRecord
		}
		score, err := runRecordInteger(texts[n+1])
		if err != nil || score > now {
			return nil, ErrRunDueScanRecord
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, ErrRunDueScanRecord
		}
		seen[id] = struct{}{}
		if len(view.Entries) > 0 {
			previous := view.Entries[len(view.Entries)-1]
			if previous.DueAt > score || previous.DueAt == score && previous.RunID >= id {
				return nil, ErrRunDueScanRecord
			}
		}
		view.Entries = append(view.Entries, RunDueEntry{
			RunID: id,
			DueAt: score,
		})
	}
	if len(view.Entries) > 0 && (!view.HasNext || view.NextDueAt != view.Entries[0].DueAt) || len(view.Entries) == 0 && view.HasNext && view.NextDueAt <= now {
		return nil, ErrRunDueScanRecord
	}
	return &RunDueSnapshot{description: view}, nil
}

// Description 业务作用：显式交付独立的候选切片与原来源坐标，调用方不能改写原快照或借快照取得执行权。
// 参数说明: 无。
// 返回：完整值及切片副本；空句柄拒绝，不重新读取当前索引。
func (s *RunDueSnapshot) Description() (RunDueDescription, error) {
	if s == nil || s.description == nil {
		return RunDueDescription{}, ErrRunDueScanRecord
	}
	view := *s.description
	view.Entries = append([]RunDueEntry(nil), view.Entries...)
	return view, nil
}

// String 业务作用：默认格式化不披露Run恢复坐标或索引时刻。
// 参数说明: 无。
// 返回：固定扫描类别摘要。
func (s RunDueSnapshot) String() string {
	return "job.RunDueSnapshot"
}

// GoString 业务作用：详细格式化仍保持恢复候选不透明。
// 参数说明: 无。
// 返回：固定类别摘要，不触发读取或恢复。
func (s RunDueSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不隐式展开候选、来源或时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不取得租约或改变持久状态。
func (s RunDueSnapshot) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
