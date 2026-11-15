package job

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"strings"

	"github.com/redis/go-redis/v9"
)

var (
	ErrNamespaceStateInput    = errors.New("nadis/job: namespace state declaration rejected")
	ErrNamespaceStateRejected = errors.New("nadis/job: namespace state refused")
	ErrNamespaceStateUnknown  = errors.New("nadis/job: namespace state outcome unknown")
	ErrNamespaceStateRead     = errors.New("nadis/job: namespace state read unavailable")
	ErrNamespaceStateSnapshot = errors.New("nadis/job: namespace state snapshot rejected")
)

//go:embed lua/namespace_set_state.lua
var setNamespaceStateScript string

type NamespaceStateResult struct {
	State    DefinitionState
	RedisNow int64
}

type NamespaceStateDescription struct {
	Qualifier  string
	Namespace  string
	Shard      uint32
	Configured bool
	State      DefinitionState
	UpdatedAt  int64
	UpdatedBy  string
}

type NamespaceStateSnapshot struct {
	description *NamespaceStateDescription
}

type namespaceAction uint8

const (
	namespaceRead namespaceAction = iota
	namespaceWrite
)

// SetNamespaceState 业务作用：显式设置单个调度分片的普通Run准入门禁，以原子状态、权威时刻和操作来源阻止新执行权绕过暂停。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的管理调用。
// - shard：原布局中的单个调度分片，整个命名空间须由宿主逐分片操作并核对收敛。
// - state：只允许ENABLED或PAUSED，不把定义冲突或删除状态用作命名空间门禁。
// - actor：已规范的有界操作来源，由宿主核对管理权限；其文本不构成授权证明。
// 返回：完整OK提供本次状态与Redis权威毫秒；输入、布局或容量拒绝不发送门禁脚本。命令、异常或畸形回复为零结果与Unknown，可能已生效；不撤销已有attempt或证明Handler退出。
func (l *Layout) SetNamespaceState(
	ctx context.Context,
	shard uint32,
	state DefinitionState,
	actor string,
) (NamespaceStateResult, error) {
	if l == nil || l.state == nil {
		return NamespaceStateResult{}, ErrLayout
	}
	if state != DefinitionEnabled && state != DefinitionPaused || !canonicalName(actor) {
		return NamespaceStateResult{}, ErrNamespaceStateInput
	}
	keyspace := &Keyspace{
		state: l.state.keyspace,
	}
	keys, err := keyspace.Shard(shard)
	if err != nil {
		return NamespaceStateResult{}, ErrNamespaceStateInput
	}
	// 命名空间准入只能落在已确认的原共同布局；每个分片的真正状态发布仍由后续EVAL独立完成。
	if err := l.Confirm(ctx); err != nil {
		return NamespaceStateResult{}, err
	}
	name, _ := state.WireName()
	var result NamespaceStateResult
	err = l.namespaceCall(ctx, namespaceWrite, shard, state, func() error {
		raw, commandErr := l.state.source.client.Eval(ctx, setNamespaceStateScript, []string{keys.Control}, name, actor).Result()
		if commandErr != nil {
			return ErrNamespaceStateUnknown
		}
		values, ok := raw.([]any)
		if !ok || len(values) == 0 {
			return ErrNamespaceStateUnknown
		}
		code, ok := values[0].(string)
		if !ok {
			return ErrNamespaceStateUnknown
		}
		if len(values) == 1 && (code == "INVALID" || code == "CLOCK_MISMATCH") {
			return ErrNamespaceStateRejected
		}
		if len(values) != 2 || code != "OK" {
			return ErrNamespaceStateUnknown
		}
		text, ok := values[1].(string)
		if !ok {
			return ErrNamespaceStateUnknown
		}
		now, parseErr := definitionRecordInteger(text, false)
		if parseErr != nil {
			return ErrNamespaceStateUnknown
		}
		result = NamespaceStateResult{
			State:    state,
			RedisNow: now,
		}
		return nil
	})
	if err != nil {
		return NamespaceStateResult{}, err
	}
	return result, nil
}

// ReadNamespaceState 业务作用：只读核对原布局并取得单个分片门禁的完整快照，将未配置的默认开放与残缺记录区分。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的读取调用。
// - shard：原布局内单个调度分片，不跨分片拼装原子快照。
// 返回：不可变快照；控制键确实不存在时Configured为false且默认ENABLED。布局、存储或字段拒绝无部分快照，不创建marker、控制键或任何执行权。
func (l *Layout) ReadNamespaceState(ctx context.Context, shard uint32) (*NamespaceStateSnapshot, error) {
	if l == nil || l.state == nil {
		return nil, ErrLayout
	}
	keyspace := &Keyspace{
		state: l.state.keyspace,
	}
	keys, err := keyspace.Shard(shard)
	if err != nil {
		return nil, ErrNamespaceStateInput
	}
	var snapshot *NamespaceStateSnapshot
	err = l.namespaceCall(ctx, namespaceRead, shard, 0, func() error {
		var readErr error
		snapshot, readErr = l.state.readNamespaceState(ctx, shard, keys.Control)
		return readErr
	})
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// namespaceCall 业务作用：以封闭读写类别约束命名空间操作的真实容量责任，异常不能释放尚未退出的调用或形成成功回执。
// 参数说明：
// - ctx：本次显式调用的有界期限。
// - action：私有读写类别，隔离日志与错误语义。
// - shard：已通过布局范围校验的分片，只用于有界关联。
// - target：写调用的目标状态；读调用为零，不作为执行权限。
// - call：私有入口冻结键与参数后的实际命令和解析，不交由外部实现。
// 返回：实际业务结局；读异常为固定不可用，写异常为Unknown，正常读取取消使用上下文拒绝。
func (l *Layout) namespaceCall(
	ctx context.Context,
	action namespaceAction,
	shard uint32,
	target DefinitionState,
	call func() error,
) (err error) {
	if err := layoutCallContext(ctx); err != nil {
		return err
	}
	state := l.state
	operation := "namespace_read"
	if action == namespaceWrite {
		operation = "namespace_set_state"
	}
	select {
	case state.source.slots <- struct{}{}:
	default:
		if decision := state.namespaceBusy[action].Failure(); decision.Emit {
			jobLogger.Warn(
				"RedisJob namespace capacity refused",
				"source_id", state.source.id,
				"layout_id", state.id,
				"operation", operation,
				"reason", "capacity",
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return ErrSourceBusy
	}
	// 来源额度覆盖真实命令、解释和日志退出，取消不代表Redis已经停止读写。
	defer func() {
		<-state.source.slots
	}()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = ErrNamespaceStateRead
			if action == namespaceWrite {
				err = ErrNamespaceStateUnknown
			}
		}
		state.observeNamespaceState(action, shard, target, err)
	}()
	if decision := state.namespaceBusy[action].Recovery(); decision.Emit {
		jobLogger.Info(
			"RedisJob namespace capacity recovered",
			"source_id", state.source.id,
			"layout_id", state.id,
			"operation", operation,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	err = call()
	completed = true
	return err
}

// readNamespaceState 业务作用：保持只读marker校验并用同slot事务取得三个字段及存在性，防止残缺证据伪装默认开放。
// 参数说明：
// - ctx：已持有来源额度的本次读取期限。
// - shard：已选择的原分片。
// - key：该分片原控制HASH键。
// 返回：完整不可变快照，或固定布局、存储、快照拒绝；不交付部分actor或隐式写入。
func (s *layoutState) readNamespaceState(ctx context.Context, shard uint32, key string) (*NamespaceStateSnapshot, error) {
	marker, err := s.source.client.Get(ctx, s.marker).Result()
	if err == redis.Nil {
		return nil, ErrLayoutUnconfirmed
	}
	if err != nil {
		return nil, namespaceReadUnavailable(ctx)
	}
	// 读取不能自行建立缺失布局或接受另一指纹，否则默认ENABLED会掩盖布局身份不成立。
	if marker != s.description.Fingerprint {
		return nil, ErrLayoutMismatch
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	pipe := s.source.client.TxPipeline()
	fields := pipe.HMGet(ctx, key, "namespaceState", "updatedAt", "updatedBy")
	exists := pipe.Exists(ctx, key)
	if _, err := pipe.Exec(ctx); err != nil || fields.Err() != nil || exists.Err() != nil {
		return nil, namespaceReadUnavailable(ctx)
	}
	values := fields.Val()
	if len(values) != 3 || exists.Val() < 0 || exists.Val() > 1 {
		return nil, ErrNamespaceStateSnapshot
	}
	description := NamespaceStateDescription{
		Qualifier: s.source.qualifier,
		Namespace: s.keyspace.config.Namespace,
		Shard:     shard,
		State:     DefinitionEnabled,
	}
	if exists.Val() == 0 {
		if values[0] != nil || values[1] != nil || values[2] != nil {
			return nil, ErrNamespaceStateSnapshot
		}
	} else {
		name, nameOK := values[0].(string)
		text, timeOK := values[1].(string)
		actor, actorOK := values[2].(string)
		if !nameOK || !timeOK || !actorOK || !canonicalName(actor) {
			return nil, ErrNamespaceStateSnapshot
		}
		state, err := ParseDefinitionState(name)
		if err != nil || state != DefinitionEnabled && state != DefinitionPaused {
			return nil, ErrNamespaceStateSnapshot
		}
		now, err := definitionRecordInteger(text, false)
		if err != nil {
			return nil, ErrNamespaceStateSnapshot
		}
		description.Configured, description.State = true, state
		description.UpdatedAt, description.UpdatedBy = now, strings.Clone(actor)
	}
	return &NamespaceStateSnapshot{
		description: &description,
	}, nil
}

// namespaceReadUnavailable 业务作用：将读取取消与基础设施不可用区分，正常停止不被机械升级成错误日志。
// 参数说明：
// - ctx：仍持有真实来源额度的读取调用。
// 返回：已取消时为上下文拒绝，其它存储失败为固定不可用，不解释任意错误正文。
func namespaceReadUnavailable(ctx context.Context) error {
	if ctx.Err() != nil {
		return ErrLayoutContext
	}
	return ErrNamespaceStateRead
}

// Description 业务作用：交付独立门禁事实，使调用方可核对逐分片治理收敛而不改写原快照。
// 参数说明: 无。
// 返回：完整描述；零快照拒绝。描述不是管理许可、执行权或跨分片一致性证明。
func (s *NamespaceStateSnapshot) Description() (NamespaceStateDescription, error) {
	if s == nil || s.description == nil {
		return NamespaceStateDescription{}, ErrNamespaceStateSnapshot
	}
	return *s.description, nil
}

// String 业务作用：默认格式化时隔离来源、分片操作来源等管理材料。
// 参数说明: 无。
// 返回：固定类型摘要，不交付actor或持久内容。
func (s *NamespaceStateSnapshot) String() string {
	return "RedisJobNamespaceState"
}

// GoString 业务作用：在详细格式化中保持门禁管理材料的默认隔离。
// 参数说明: 无。
// 返回：固定类型摘要，不展开私有快照。
func (s *NamespaceStateSnapshot) GoString() string {
	return "RedisJobNamespaceState"
}

// LogValue 业务作用：避免结构日志隐式输出操作来源或完整门禁记录。
// 参数说明: 无。
// 返回：固定类型值；业务观察须显式读取Description并遵守宿主权限。
func (s *NamespaceStateSnapshot) LogValue() slog.Value {
	return slog.StringValue("RedisJobNamespaceState")
}

// observeNamespaceState 业务作用：分别记录门禁发布和读取的有限故障与恢复，实际状态发布先于日志，不暗示已有attempt停止。
// 参数说明：
// - action：私有封闭读写类别。
// - shard：本次操作的原分片。
// - target：写调用的已知目标状态，读取为零。
// - err：固定业务结局，不输出任意错误正文。
// 返回：锁外固定来源日志；正常读取和未配置默认状态不刷屏，读取取消不升级ERROR。
func (s *layoutState) observeNamespaceState(action namespaceAction, shard uint32, target DefinitionState, err error) {
	operation := "namespace_read"
	if action == namespaceWrite {
		operation = "namespace_set_state"
	}
	gates := &s.namespaceState[action]
	if err != nil {
		if err == ErrLayoutContext {
			return
		}
		index, reason, level := 0, "unavailable", slog.LevelError
		switch err {
		case ErrNamespaceStateUnknown:
			reason = "unknown"
		case ErrNamespaceStateRejected, ErrNamespaceStateSnapshot:
			index, reason = 1, "state_contract"
		case ErrLayoutUnconfirmed:
			index, reason, level = 2, "layout_absent", slog.LevelWarn
		case ErrLayoutMismatch:
			index, reason = 3, "layout_mismatch"
		}
		if decision := gates[index].Failure(); decision.Emit {
			jobLogger.Log(
				context.Background(),
				level,
				"RedisJob namespace operation refused",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", operation,
				"reason", reason,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			jobLogger.Info(
				"RedisJob namespace receipt recovered",
				"source_id", s.source.id,
				"layout_id", s.id,
				"operation", operation,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
	}
	if action == namespaceWrite {
		name, _ := target.WireName()
		jobLogger.Info(
			"RedisJob namespace state applied",
			"source_id", s.source.id,
			"layout_id", s.id,
			"operation", operation,
			"shard", shard,
			"state", name,
		)
	}
}
