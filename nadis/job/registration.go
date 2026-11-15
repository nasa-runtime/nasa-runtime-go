package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strconv"
)

const MaxPersistentInteger = int64(1<<53 - 1)

var (
	ErrRegistrationInput    = errors.New("nadis/job: registration declaration rejected")
	ErrRegistrationRejected = errors.New("nadis/job: registration refused")
	ErrRegistrationUnknown  = errors.New("nadis/job: registration outcome unknown")
)

//go:embed lua/job_register.lua
var registerDefinitionScript string

type registrationPlan struct {
	keys     []string
	args     []any
	revision int64
}

// Register 业务作用：在原来源与布局内登记不可变定义，以单调修订和完整摘要维护任务枚举、定义及首个调度时刻。
// 参数说明：
// - ctx：本次存活且剩余期限最多30秒的调用，来源借用一直保留到真实退出。
// - definition：必须来自本Layout.Keyspace的原私有身份，不能仅凭相同字段改绑来源。
// - nextFireAt：调用方明确选择的首个逻辑毫秒；手工和定向为0，自动调度为正，Cron须是共同年份域内匹配整秒。
// 返回：完整OK或ADOPTED及修订号成功；STALE、CONFLICT、DELETED、SOURCE_MISMATCH返回完整拒绝回执与ErrRegistrationRejected。布局前置失败不发登记脚本；登记命令错误或异常返回零回执与Unknown，可能已有全部或部分写入，不登记Worker或取得执行权。
func (l *Layout) Register(
	ctx context.Context,
	definition *Definition,
	nextFireAt int64,
) (result RegistrationResult, err error) {
	if l == nil || l.state == nil {
		return RegistrationResult{}, ErrLayout
	}
	plan, err := l.state.registrationPlan(definition, nextFireAt)
	if err != nil {
		return RegistrationResult{}, err
	}
	// 基础布局必须先在原source确认，拒绝或未知时不能继续把定义写入另一套持久布局。
	if err := l.Confirm(ctx); err != nil {
		return RegistrationResult{}, err
	}
	// 基础确认可能耗尽期限，真正登记前再次复验，取消不能成为继续开启新写入的许可。
	if err := layoutCallContext(ctx); err != nil {
		return RegistrationResult{}, err
	}
	state := l.state
	// 定义写入继续使用原source共享额度，不能因上一段确认已结束而绕开其它真实在途操作。
	select {
	case state.source.slots <- struct{}{}:
	default:
		if decision := state.registrationBusy.Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob registration capacity refused",
				"source_id", state.source.id,
				"layout_id", state.id,
				"operation", "job_register",
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return RegistrationResult{}, ErrSourceBusy
	}
	// 原始命令、回执解析及终态日志共同持有容量，等待取消不能让尚未退出的写入失去责任。
	defer func() {
		<-state.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			result, err = RegistrationResult{}, ErrRegistrationUnknown
		}
		state.observeRegistration(result, err)
	}()
	if decision := state.registrationBusy.Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob registration capacity recovered",
			"source_id", state.source.id,
			"layout_id", state.id,
			"operation", "job_register",
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	raw, commandErr := state.source.client.Eval(ctx, registerDefinitionScript, plan.keys, plan.args...).Result()
	if commandErr != nil {
		result, err = RegistrationResult{}, ErrRegistrationUnknown
	} else {
		result, err = parseRegistrationReply(raw, plan.revision)
	}
	completed = true
	return result, err
}

// registrationPlan 业务作用：在任何Redis副作用前复验原定义身份与持久整数界限，并冻结共享三键及25项参数。
// 参数说明：
// - definition：原布局键空间形成的不可变声明。
// - nextFireAt：明确的首个逻辑毫秒，不从本地时钟推断。
// 返回：有界同slot计划；来源、数值或调度语义不成立时固定拒绝，不形成部分可执行计划。
func (s *layoutState) registrationPlan(definition *Definition, nextFireAt int64) (registrationPlan, error) {
	// 只有原私有键空间身份能绑定登记，描述字段相同不能把另一来源或另一布局的声明冒充为原件。
	if definition == nil || definition.state == nil || definition.state.source != s.keyspace {
		return registrationPlan{}, ErrRegistrationInput
	}
	description := &definition.state.description
	for _, value := range []int64{
		description.IntervalMillis,
		description.TimeoutMillis,
		description.RetryDelayMillis,
		description.ContractRevision,
		description.FanoutReceiptTimeoutMillis,
		description.DefinitionRevision,
		nextFireAt,
	} {
		// Lua数字与ZSET score必须精确表示，纯定义摘要支持完整int64不代表可窄化后进入持久裁决。
		if value < 0 || value > MaxPersistentInteger {
			return registrationPlan{}, ErrRegistrationInput
		}
	}
	// 手工和定向能力不能因额外score进入自动调度，自动定义也不能用零时刻伪装完整登记。
	if description.ScheduleType == ScheduleManual || description.ScheduleType == ScheduleFanoutOnly {
		if nextFireAt != 0 {
			return registrationPlan{}, ErrRegistrationInput
		}
	} else {
		if nextFireAt == 0 {
			return registrationPlan{}, ErrRegistrationInput
		}
		if description.ScheduleType == ScheduleCron {
			// 显式时刻仍须匹配原Cron计划，不能把任意正score登记成另一条逻辑调度序列。
			matching, err := definition.state.cron.next(nextFireAt - 1)
			if err != nil || matching != nextFireAt {
				return registrationPlan{}, ErrRegistrationInput
			}
		}
	}
	wireValues := []interface{ WireName() (string, error) }{
		DefinitionEnabled,
		description.Trigger,
		description.ScheduleType,
		description.Concurrency,
		description.Misfire,
		description.FanoutFailurePolicy,
	}
	names := make([]string, len(wireValues))
	for index, value := range wireValues {
		name, err := value.WireName()
		if err != nil {
			return registrationPlan{}, ErrRegistrationInput
		}
		names[index] = name
	}
	keyspace := &Keyspace{
		state: s.keyspace,
	}
	shard, err := keyspace.ScheduleShard(description.Name)
	if err != nil {
		return registrationPlan{}, ErrRegistrationInput
	}
	indexes, err := keyspace.Shard(shard)
	if err != nil {
		return registrationPlan{}, ErrRegistrationInput
	}
	record, err := keyspace.Job(shard, description.Name)
	if err != nil {
		return registrationPlan{}, ErrRegistrationInput
	}
	return registrationPlan{
		revision: description.DefinitionRevision,
		keys: []string{
			indexes.Jobs,
			indexes.Schedule,
			record.Definition,
		},
		args: []any{
			description.Name,
			strconv.FormatInt(description.DefinitionRevision, 10),
			description.DefinitionDigest,
			names[0],
			strconv.FormatUint(uint64(shard), 10),
			description.WorkerName,
			description.WorkerKey,
			names[1],
			names[2],
			description.Cron,
			description.Zone,
			strconv.FormatInt(description.IntervalMillis, 10),
			names[3],
			names[4],
			strconv.FormatInt(description.TimeoutMillis, 10),
			strconv.FormatInt(int64(description.MaxAttempts), 10),
			strconv.FormatInt(description.RetryDelayMillis, 10),
			strconv.FormatInt(description.ContractRevision, 10),
			description.SchemaID,
			description.WireCodecs,
			strconv.FormatInt(description.FanoutReceiptTimeoutMillis, 10),
			strconv.FormatInt(int64(description.FanoutReceiptMaxRetries), 10),
			names[5],
			strconv.FormatInt(nextFireAt, 10),
			description.Qualifier,
		},
	}, nil
}

// parseRegistrationReply 业务作用：严格解释共享登记脚本的完整结局，未知形状或整数不能冒充已生效修订。
// 参数说明：
// - raw：真实命令交付的两项共享回复，不调用其中任意对象的方法。
// - requestedRevision：本次原不可变计划请求的修订，完整回执还须满足各结局的修订因果关系。
// 返回：完整成功或已知拒绝回执；来源拒绝不暴露既有source，未知材料不交付部分回执。
func parseRegistrationReply(raw any, requestedRevision int64) (RegistrationResult, error) {
	values, ok := raw.([]any)
	if !ok || len(values) != 2 {
		return RegistrationResult{}, ErrRegistrationUnknown
	}
	name, ok := values[0].(string)
	if !ok {
		return RegistrationResult{}, ErrRegistrationUnknown
	}
	code, err := ParseRegistrationCode(name)
	if err != nil {
		return RegistrationResult{}, ErrRegistrationUnknown
	}
	text, ok := values[1].(string)
	if !ok {
		return RegistrationResult{}, ErrRegistrationUnknown
	}
	if code == RegistrationSourceMismatch {
		if text == "" {
			return RegistrationResult{}, ErrRegistrationUnknown
		}
		return RegistrationResult{
			Code: code,
		}, ErrRegistrationRejected
	}
	// 共同正整数最多16位，先限制解析工作，既有异常长字段不能扩大回执处理成本。
	if len(text) == 0 || len(text) > 16 {
		return RegistrationResult{}, ErrRegistrationUnknown
	}
	revision, err := strconv.ParseInt(text, 10, 64)
	if err != nil || revision <= 0 || revision > MaxPersistentInteger || strconv.FormatInt(revision, 10) != text {
		return RegistrationResult{}, ErrRegistrationUnknown
	}
	// 形状合法不足以确认本次写入：成功与冲突必须对应本次修订，旧请求拒绝必须指向更高或删除栅栏修订。
	switch code {
	case RegistrationCreated, RegistrationAdopted, RegistrationConflict:
		if revision != requestedRevision {
			return RegistrationResult{}, ErrRegistrationUnknown
		}
	case RegistrationStale:
		if revision <= requestedRevision {
			return RegistrationResult{}, ErrRegistrationUnknown
		}
	case RegistrationDeleted:
		if revision < requestedRevision {
			return RegistrationResult{}, ErrRegistrationUnknown
		}
	}
	result := RegistrationResult{
		Code:     code,
		Revision: revision,
	}
	if code != RegistrationCreated && code != RegistrationAdopted {
		return result, ErrRegistrationRejected
	}
	return result, nil
}

// observeRegistration 业务作用：记录已知登记、保护性拒绝与未知写入，保持有限故障恢复而不泄露定义或底层错误。
// 参数说明：
// - result：完整封闭回执，未知结局为空。
// - err：本次命令的固定成功、拒绝或Unknown类别。
// 返回：锁外通过组件日志记录实际结局；拒绝或未知不开放任何本地业务路由。
func (s *layoutState) observeRegistration(result RegistrationResult, err error) {
	if err != nil {
		index, reason, level := 0, "unknown", slog.LevelError
		if err == ErrRegistrationRejected {
			switch result.Code {
			case RegistrationConflict:
				index, reason = 1, "conflict"
			case RegistrationStale:
				index, reason, level = 2, "stale", slog.LevelWarn
			case RegistrationDeleted:
				index, reason, level = 3, "deleted", slog.LevelWarn
			case RegistrationSourceMismatch:
				index, reason = 4, "source_mismatch"
			}
		}
		if decision := s.registration[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(),
				level,
				"RedisJob definition registration refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "job_register",
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	code, _ := result.Code.WireName()
	for index := range s.registration {
		if decision := s.registration[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob registration receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", "job_register",
				"outcome", code,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	jobLogger.Info(
		"RedisJob definition registered",
		"source_id", s.source.id,
		"layout_id", s.id,
		"operation", "job_register",
		"outcome", code,
		"revision", result.Revision,
	)
}
