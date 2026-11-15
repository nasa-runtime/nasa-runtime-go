package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const MaxScheduleScanItems = 4096

var (
	ErrScheduleScanInput  = errors.New("nadis/job: schedule scan limit rejected")
	ErrScheduleScanRead   = errors.New("nadis/job: schedule scan unavailable")
	ErrScheduleScanRecord = errors.New("nadis/job: schedule scan snapshot rejected")
	ErrScheduleScanSource = errors.New("nadis/job: schedule scan definition source mismatch")
)

//go:embed lua/scan_schedule_due.lua
var scanScheduleDueScript string

type ScheduleDueEntry struct {
	JobName            string
	LogicalFireAt      int64
	DefinitionRevision int64
}

type ScheduleDueDescription struct {
	Qualifier      string
	Namespace      string
	Shard          uint32
	RedisNow       int64
	HasNext        bool
	NextFireAt     int64
	NamespaceState DefinitionState
	Entries        []ScheduleDueEntry
}

type ScheduleDueSnapshot struct {
	description *ScheduleDueDescription
}

// ScanScheduleDue 业务作用：在原来源的明确调度分片读取有界到期候选与同刻门禁，供后续触发再次复验而不提前改变调度事实。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的读取，来源额度持续保留到真实命令、解释与日志退出。
// - shard：冻结布局内的明确分片，不搜索其它分片或取得其领导权。
// - limit：本次候选上限，必须为1至MaxScheduleScanItems，不隐式截断调用方声明。
// 返回：完整不可变快照，空索引也提供权威时刻与门禁；布局、来源、字段或读取失败明确拒绝，不创建marker、不移除候选，不授予触发或执行权。
func (l *Layout) ScanScheduleDue(ctx context.Context, shard uint32, limit uint32) (snapshot *ScheduleDueSnapshot, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	if limit == 0 || limit > MaxScheduleScanItems {
		return nil, ErrScheduleScanInput
	}
	keyspace := &Keyspace{
		state: l.state.keyspace,
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := l.state
	select {
	case s.source.slots <- struct{}{}:
	default:
		if decision := s.scheduleScanBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob schedule scan capacity refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "schedule_scan",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return nil, ErrSourceBusy
	}
	// 读取取消不代表底层脚本或解析已退出，同来源后续扫描不能绕过真实在途额度。
	defer func() {
		<-s.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			snapshot, err = nil, ErrScheduleScanRead
		}
		s.observeScheduleScan(err)
	}()
	if decision := s.scheduleScanBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob schedule scan capacity recovered",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", "schedule_scan",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	snapshot, err = s.scanScheduleDue(ctx, shard, limit, indexes)
	completed = true
	return snapshot, err
}

// scanScheduleDue 业务作用：只读复验既有基础布局，再以单个同slot脚本取得时刻、门禁、索引最小值与有限定义修订。
// 参数说明：
// - ctx：已持有来源额度的同一调用期限。
// - shard：已核对的原调度分片。
// - limit：已受固定上限约束的候选数量。
// - indexes：原Keyspace派生的分片索引，不接外部自由key。
// 返回：完整快照；marker、字段、来源或命令失败不交付部分候选，不补齐或改写持久记录。
func (s *layoutState) scanScheduleDue(ctx context.Context, shard, limit uint32, indexes ShardKeys) (*ScheduleDueSnapshot, error) {
	marker, err := s.source.client.Get(ctx, s.marker).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err == redis.Nil {
		return nil, ErrLayoutUnconfirmed
	}
	if err != nil {
		return nil, ErrScheduleScanRead
	}
	// 缺少已确认布局不能把另一套索引解释为当前调度事实，读取不得借机创建marker。
	if marker != s.description.Fingerprint {
		return nil, ErrLayoutMismatch
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	raw, err := s.source.client.Eval(
		ctx,
		scanScheduleDueScript,
		[]string{indexes.Schedule, indexes.Control},
		strconv.FormatUint(uint64(limit), 10), "SCHEDULE", indexes.Prefix, s.source.qualifier,
	).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrScheduleScanRead
	}
	snapshot, err := s.parseScheduleDue(shard, limit, raw)
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	return snapshot, err
}

// parseScheduleDue 业务作用：复验完整扫描头、候选数量、顺序、整数域与原分片，禁止部分或自相矛盾的材料形成触发候选快照。
// 参数说明：
// - shard：原明确查询分片，候选名称必须按同一布局映射到该分片。
// - limit：本次原始候选上限，不接受多交付的记录。
// - raw：脚本的原始响应，不调用任意对象的方法。
// 返回：完整不可变快照；非法来源、字段、重复成员或时刻关系固定拒绝，无部分候选或权限推断。
func (s *layoutState) parseScheduleDue(shard, limit uint32, raw any) (*ScheduleDueSnapshot, error) {
	fields, ok := raw.([]any)
	if !ok {
		return nil, ErrScheduleScanRecord
	}
	if len(fields) == 1 && fields[0] == "SOURCE_MISMATCH" {
		return nil, ErrScheduleScanSource
	}
	if len(fields) < 3 || (len(fields)-3)%3 != 0 || (len(fields)-3)/3 > int(limit) {
		return nil, ErrScheduleScanRecord
	}
	texts := make([]string, len(fields))
	for index, field := range fields {
		text, ok := field.(string)
		bound := 16
		if index >= 3 && (index-3)%3 == 0 {
			bound = MaxNameBytes
		}
		if !ok || len(text) > bound {
			return nil, ErrScheduleScanRecord
		}
		texts[index] = text
	}
	now, err := runRecordInteger(texts[0])
	if err != nil || now <= 0 {
		return nil, ErrScheduleScanRecord
	}
	state, err := ParseDefinitionState(texts[2])
	if err != nil || state != DefinitionEnabled && state != DefinitionPaused {
		return nil, ErrScheduleScanRecord
	}
	next := int64(0)
	if texts[1] != "" {
		next, err = runRecordInteger(texts[1])
		if err != nil || next <= 0 {
			return nil, ErrScheduleScanRecord
		}
	}
	entries := make([]ScheduleDueEntry, 0, (len(fields)-3)/3)
	seen := make(map[string]struct{}, cap(entries))
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	for index := 3; index < len(texts); index += 3 {
		name := texts[index]
		actualShard, err := keyspace.ScheduleShard(name)
		if err != nil || actualShard != shard {
			return nil, ErrScheduleScanRecord
		}
		score, err := runRecordInteger(texts[index+1])
		if err != nil || score <= 0 || score > now {
			return nil, ErrScheduleScanRecord
		}
		revision, err := runRecordInteger(texts[index+2])
		if err != nil || revision <= 0 {
			return nil, ErrScheduleScanRecord
		}
		if _, duplicate := seen[name]; duplicate {
			return nil, ErrScheduleScanRecord
		}
		if len(entries) > 0 {
			previous := entries[len(entries)-1]
			if previous.LogicalFireAt > score || previous.LogicalFireAt == score && previous.JobName >= name {
				return nil, ErrScheduleScanRecord
			}
		}
		seen[name] = struct{}{}
		entries = append(entries, ScheduleDueEntry{
			JobName:            name,
			LogicalFireAt:      score,
			DefinitionRevision: revision,
		})
	}
	// 同一脚本中最小score必须与首个到期项对应；空批次不能同时声称仍有可立即读取的最小项。
	if len(entries) > 0 && (next == 0 || entries[0].LogicalFireAt != next) || len(entries) == 0 && next > 0 && next <= now {
		return nil, ErrScheduleScanRecord
	}
	return &ScheduleDueSnapshot{
		description: &ScheduleDueDescription{
			Qualifier:      s.source.qualifier,
			Namespace:      s.keyspace.config.Namespace,
			Shard:          shard,
			RedisNow:       now,
			HasNext:        next != 0,
			NextFireAt:     next,
			NamespaceState: state,
			Entries:        entries,
		},
	}, nil
}

// Description 业务作用：显式交付扫描时刻、门禁和独立候选列表，不允许调用方改写原快照或将其当成触发授权。
// 参数说明: 无。
// 返回：完整描述与候选切片副本；空或零快照拒绝，不查询当前状态或持续保证候选仍有效。
func (s *ScheduleDueSnapshot) Description() (ScheduleDueDescription, error) {
	if s == nil || s.description == nil {
		return ScheduleDueDescription{}, ErrScheduleScanRecord
	}
	value := *s.description
	value.Entries = append([]ScheduleDueEntry(nil), value.Entries...)
	return value, nil
}

// String 业务作用：默认格式化隔离来源、任务名与调度时刻材料。
// 参数说明: 无。
// 返回：固定快照摘要。
func (s *ScheduleDueSnapshot) String() string {
	return "RedisJobScheduleDueSnapshot"
}

// GoString 业务作用：详细格式化继续隔离调度候选列表。
// 参数说明: 无。
// 返回：固定快照摘要。
func (s *ScheduleDueSnapshot) GoString() string {
	return "RedisJobScheduleDueSnapshot"
}

// LogValue 业务作用：结构日志不隐式展开调度候选与来源材料。
// 参数说明: 无。
// 返回：固定日志摘要，不执行Redis读取。
func (s *ScheduleDueSnapshot) LogValue() slog.Value {
	return slog.StringValue("RedisJobScheduleDueSnapshot")
}
