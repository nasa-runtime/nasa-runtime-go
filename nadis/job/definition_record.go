package job

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

var (
	ErrLayoutUnconfirmed      = errors.New("nadis/job: persistent layout absent")
	ErrDefinitionRead         = errors.New("nadis/job: definition read unavailable")
	ErrDefinitionRecord       = errors.New("nadis/job: definition record rejected")
	ErrDefinitionRecordSource = errors.New("nadis/job: definition record source mismatch")
)

var definitionRecordFields = [...]string{
	"schedulerQualifier",
	"jobName",
	"scheduleShard",
	"scheduleType",
	"state",
	"definitionRevision",
	"definitionDigest",
	"nextFireAt",
}

type DefinitionRecordDescription struct {
	Qualifier     string
	Namespace     string
	Name          string
	Shard         uint32
	ScheduleType  ScheduleType
	State         DefinitionState
	Revision      int64
	Digest        string
	NextFireAt    int64
	JobListed     bool
	Scheduled     bool
	ScheduleScore int64
}

type DefinitionRecord struct {
	state *definitionRecordState
}

type definitionRecordState struct {
	description DefinitionRecordDescription
	origin      *keyspaceState
}

// ReadDefinition 业务作用：从原来源取得定义核心与索引的同一事务快照，使不存在、部分记录和已有调度事实保持可区分。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的本次调用，容量持续保留到真实退出。
// - name：已规范任务名，不裁剪或重新解释身份。
// 返回：完整记录的不可变快照；定义与相关成员均确实缺席时返回nil、nil。布局缺失、不一致、来源冲突、非法字段或命令失败明确拒绝；读取不建立marker、不改写记录，也不证明执行或管理权限。
func (l *Layout) ReadDefinition(ctx context.Context, name string) (record *DefinitionRecord, err error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	if !canonicalName(name) {
		return nil, ErrName
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	state := l.state
	select {
	case state.source.slots <- struct{}{}:
	default:
		if decision := state.definitionReadBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob definition read capacity refused",
				"source_id", state.source.id,
				"layout_id", state.id,
				"operation", "definition_read",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return nil, ErrSourceBusy
	}
	// 只读调用也承担真实连接与日志责任，期限取消不能让尚未退出的pipeline获得额外容量。
	defer func() {
		<-state.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			record, err = nil, ErrDefinitionRead
		}
		state.observeDefinitionRead(err)
	}()
	if decision := state.definitionReadBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob definition read capacity recovered",
			"source_id", state.source.id,
			"layout_id", state.id,
			"operation", "definition_read",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	record, err = state.readDefinition(ctx, name)
	completed = true
	return record, err
}

// readDefinition 业务作用：先只读复验共同布局，再以同slot事务读取固定字段、记录存在性和两个索引成员。
// 参数说明：
// - ctx：已经核对的本次调用上下文。
// - name：已规范的任务名。
// 返回：完整事务结果解释后的快照；基础marker缺失或不符时不查询任务，任何错误不交付部分记录且不执行补偿。
func (s *layoutState) readDefinition(ctx context.Context, name string) (*DefinitionRecord, error) {
	marker, err := s.source.client.Get(ctx, s.marker).Result()
	if err == redis.Nil {
		return nil, ErrLayoutUnconfirmed
	}
	if err != nil {
		return nil, definitionReadUnavailable(ctx)
	}
	// 无既有布局证据不能推断任务不存在，读取不得借机建立或覆盖不相容的布局。
	if marker != s.description.Fingerprint {
		return nil, ErrLayoutMismatch
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	shard, err := keyspace.ScheduleShard(name)
	if err != nil {
		return nil, ErrDefinitionRecord
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrDefinitionRecord
	}
	keys, err := keyspace.Job(shard, name)
	if err != nil {
		return nil, ErrDefinitionRecord
	}
	// 四个读取必须在同一MULTI/EXEC快照内完成，不能把并发登记、暂停或删除的不同瞬间拼成不存在。
	pipe := s.source.client.TxPipeline()
	fields := pipe.HMGet(ctx, keys.Definition, definitionRecordFields[:]...)
	exists := pipe.Exists(ctx, keys.Definition)
	listed := pipe.SIsMember(ctx, indexes.Jobs, name)
	score := pipe.ZScore(ctx, indexes.Schedule, name)
	_, executeErr := pipe.Exec(ctx)
	if executeErr != nil && executeErr != redis.Nil {
		return nil, definitionReadUnavailable(ctx)
	}
	if fields.Err() != nil || exists.Err() != nil || listed.Err() != nil || score.Err() != nil && score.Err() != redis.Nil {
		return nil, definitionReadUnavailable(ctx)
	}
	return s.definitionRecord(
		name,
		shard,
		fields.Val(),
		exists.Val(),
		listed.Val(),
		score.Err() == nil,
		score.Val(),
	)
}

// definitionRecord 业务作用：严格解释同一快照的定义投影与索引事实，缺失关键证据不能被当成允许覆盖的空记录。
// 参数说明：
// - name：当前已规范的查询身份。
// - shard：原布局计算的调度分片。
// - fields：八个固定HMGET字段，保持请求顺序。
// - exists：定义键的EXISTS结果，必须为0或1。
// - listed：任务是否在该分片枚举集合中。
// - scheduled：schedule是否包含该任务成员。
// - score：仅scheduled为true时解释的实际ZSET分数。
// 返回：完整已验证快照，或干净缺席时nil；来源、字段、摘要或整数拒绝不交付部分值，也不裁决索引差异是否需要管理动作。
func (s *layoutState) definitionRecord(
	name string,
	shard uint32,
	fields []any,
	exists int64,
	listed, scheduled bool,
	score float64,
) (*DefinitionRecord, error) {
	if len(fields) != len(definitionRecordFields) || exists < 0 || exists > 1 {
		return nil, ErrDefinitionRecord
	}
	empty := true
	for _, value := range fields {
		if value != nil {
			empty = false
		}
	}
	if exists == 0 {
		// 枚举或调度仍有成员即保留未解释事实，不能将孤立索引静默折叠成允许重新创建的未命中。
		if !empty || listed || scheduled {
			return nil, ErrDefinitionRecord
		}
		return nil, nil
	}
	// 来源证据先于其它字段完整性成立，包含缺少修订等字段的历史记录也不能作为另一来源交付。
	source, ok := fields[0].(string)
	if !ok || source == "" {
		return nil, ErrDefinitionRecord
	}
	if source != s.source.qualifier {
		return nil, ErrDefinitionRecordSource
	}
	values := make([]string, len(fields))
	for index, value := range fields {
		text, ok := value.(string)
		if !ok {
			return nil, ErrDefinitionRecord
		}
		values[index] = text
	}
	if values[1] != name {
		return nil, ErrDefinitionRecord
	}
	storedShard, err := definitionRecordInteger(values[2], true)
	if err != nil || storedShard != int64(shard) {
		return nil, ErrDefinitionRecord
	}
	schedule, err := ParseScheduleType(values[3])
	if err != nil {
		return nil, ErrDefinitionRecord
	}
	state, err := ParseDefinitionState(values[4])
	if err != nil {
		return nil, ErrDefinitionRecord
	}
	revision, err := definitionRecordInteger(values[5], false)
	if err != nil {
		return nil, err
	}
	// 定义身份使用完整SHA256小写hex，不接受截断、替代字符或其它形状的摘要。
	if len(values[6]) != 64 || !canonicalRunID(values[6][:32]) || !canonicalRunID(values[6][32:]) {
		return nil, ErrDefinitionRecord
	}
	next, err := definitionRecordInteger(values[7], true)
	if err != nil {
		return nil, err
	}
	var scoreMillis int64
	if scheduled {
		if math.IsNaN(score) || math.IsInf(score, 0) || score < 0 || score > float64(MaxPersistentInteger) || math.Trunc(score) != score {
			return nil, ErrDefinitionRecord
		}
		scoreMillis = int64(score)
	}
	return &DefinitionRecord{
		state: &definitionRecordState{
			origin: s.keyspace,
			description: DefinitionRecordDescription{
				Qualifier:     s.source.qualifier,
				Namespace:     s.keyspace.config.Namespace,
				Name:          strings.Clone(name),
				Shard:         shard,
				ScheduleType:  schedule,
				State:         state,
				Revision:      revision,
				Digest:        strings.Clone(values[6]),
				NextFireAt:    next,
				JobListed:     listed,
				Scheduled:     scheduled,
				ScheduleScore: scoreMillis,
			},
		},
	}, nil
}

// definitionRecordInteger 业务作用：在固定解析工作量内读取持久核心整数，禁止浮点别名或非规范十进制改变快照身份。
// 参数说明：
// - text：最多16位的规范非负十进制。
// - zero：当前业务字段是否允许0，修订号不允许。
// 返回：共同精确范围内的整数；编码、符号、前导零、边界或正值要求不成立时固定拒绝。
func definitionRecordInteger(text string, zero bool) (int64, error) {
	if len(text) == 0 || len(text) > 16 {
		return 0, ErrDefinitionRecord
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 || value > MaxPersistentInteger || !zero && value == 0 || strconv.FormatInt(value, 10) != text {
		return 0, ErrDefinitionRecord
	}
	return value, nil
}

// definitionReadUnavailable 业务作用：区分只读调用的取消与基础设施不可用，正常取消不被机械升级为执行故障。
// 参数说明：
// - ctx：本次仍持有来源容量的读取上下文。
// 返回：已取消或期限耗尽时返回固定上下文拒绝，其它读取失败返回固定不可用；不解释底层错误或输出正文。
func definitionReadUnavailable(ctx context.Context) error {
	if ctx.Err() != nil {
		return ErrLayoutContext
	}
	return ErrDefinitionRead
}

// Description 业务作用：显式交付定义核心与同一事务索引事实的独立副本，不把历史观察值当成执行或修订权威。
// 参数说明: 无。
// 返回：不可变快照的描述副本；空或零记录拒绝，不查询当前状态或补齐缺失索引。
func (r *DefinitionRecord) Description() (DefinitionRecordDescription, error) {
	if r == nil || r.state == nil {
		return DefinitionRecordDescription{}, ErrDefinitionRecord
	}
	return r.state.description, nil
}

// observeDefinitionRead 业务作用：以固定来源观察读取拒绝与回执恢复，正常未命中不升级为故障或产生逐次日志。
// 参数说明：
// - err：本次只读操作的固定错误或nil；nil可表示完整记录或干净缺席。
// 返回：有界记录保护、不可用及恢复事件，不输出来源、任务名、字段、摘要或底层错误。
func (s *layoutState) observeDefinitionRead(err error) {
	if err != nil {
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrDefinitionRecord:
			index, reason = 1, "record_invalid"
		case ErrDefinitionRecordSource:
			index, reason = 2, "source_mismatch"
		case ErrLayoutMismatch:
			index, reason = 3, "layout_mismatch"
		case ErrLayoutUnconfirmed:
			index, reason, level = 4, "layout_absent", slog.LevelWarn
		case ErrLayoutContext:
			return
		}
		if decision := s.definitionRead[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(),
				level,
				"RedisJob definition read refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "definition_read",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range s.definitionRead {
		if decision := s.definitionRead[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob definition read receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "definition_read",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
}

// String 业务作用：默认展示不展开定义核心、来源、任务名或内容摘要。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r DefinitionRecord) String() string {
	return "job.DefinitionRecord"
}

// GoString 业务作用：详细格式化同样保持定义快照材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r DefinitionRecord) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式读取定义核心或索引成员。
// 参数说明: 无。
// 返回：固定摘要，不访问Redis。
func (r DefinitionRecord) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
