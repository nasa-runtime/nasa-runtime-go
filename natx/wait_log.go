package natx

import (
	"errors"
	"log/slog"
	"sync"
	"time"
)

const MaxConnectionWaitThresholdMilliseconds uint64 = 300000
const MaxConnectionWaitLogCooldownMilliseconds uint64 = 86400000

var ErrConnectionWaitLogPolicyInvalid = errors.New("natx: invalid connection wait log policy or source identity")

type ConnectionPurpose uint8

const (
	ConnectionPurposeMapper ConnectionPurpose = iota + 1
	ConnectionPurposeMigration
	ConnectionPurposeProbe
	ConnectionPurposeDirect
)

// String 业务作用：将显式连接用途映射为固定日志值，避免使用任务或SQL扩张用途维度。
// 参数说明: 无。
// 返回：四个固定小写名称之一，未知值为invalid且不能取得等待政策资格。
func (p ConnectionPurpose) String() string {
	switch p {
	case ConnectionPurposeMapper:
		return "mapper"
	case ConnectionPurposeMigration:
		return "migration"
	case ConnectionPurposeProbe:
		return "probe"
	case ConnectionPurposeDirect:
		return "direct"
	default:
		return "invalid"
	}
}

type ConnectionWaitKind uint8

const (
	ConnectionWaitAcquire ConnectionWaitKind = iota + 1
	ConnectionWaitTransactionSlot
)

type ConnectionAcquireOutcome uint8

const (
	ConnectionAcquireOK ConnectionAcquireOutcome = iota + 1
	ConnectionAcquireTimeout
	ConnectionAcquireClosed
	ConnectionAcquireWorker
	ConnectionAcquireCancelled
	ConnectionAcquireOther
)

type ConnectionWaitLogConfig struct {
	ThresholdMilliseconds uint64
	Enabled               bool
	Level                 slog.Level
	CooldownMilliseconds  uint64
}

type ConnectionWaitLogDecision struct {
	Delayed               bool
	Emit                  bool
	Level                 slog.Level
	ThresholdMilliseconds uint64
	Suppressed            uint64
	Sequence              uint64
}

type ConnectionWaitLogSnapshot struct {
	Kind              ConnectionWaitKind
	Delayed           uint64
	Allowed           uint64
	Suppressed        uint64
	PendingSuppressed uint64
	Saturated         bool
}

type ConnectionWaitLogPolicy struct {
	state *connectionWaitLogState
}

type connectionWaitLogState struct {
	source  *sourceState
	configs [2]ConnectionWaitLogConfig
	start   time.Time
	cells   [2]connectionWaitLogCell
}

type connectionWaitLogCell struct {
	mu         sync.Mutex
	next       uint64
	delayed    uint64
	allowed    uint64
	suppressed uint64
	pending    uint64
	saturated  bool
}

// DefaultConnectionWaitLogConfig 业务作用：为连接成功等待提供默认关闭的有界日志政策，不代替基础等待统计。
// 参数说明: 无。
// 返回：250毫秒阈值、WARN、60秒冷却及停用日志，不执行I/O或改变连接准入。
func DefaultConnectionWaitLogConfig() ConnectionWaitLogConfig {
	return ConnectionWaitLogConfig{
		ThresholdMilliseconds: 250,
		Level:                 slog.LevelWarn,
		CooldownMilliseconds:  60000,
	}
}

// NewConnectionWaitLogPolicy 业务作用：为原来源冻结取池和事务连接槽两个独立许可单元，不按用途或请求扩张冷却状态。
// 参数说明：
// - source：已经构造的原来源，不接受零值；政策不会替调用方持有来源在途责任。
// - acquire：四个固定用途共享的取池等待政策，阈值1至300000毫秒、Info或Warn、冷却0至24小时。
// - transactionSlot：事务连接槽的独立完整政策，使用同一范围，停用仍校验。
// 返回：原来源政策或声明错误；不安装政策、等待连接、创建排队者、输出日志或访问数据库。
func NewConnectionWaitLogPolicy(source *Source, acquire, transactionSlot ConnectionWaitLogConfig) (*ConnectionWaitLogPolicy, error) {
	// 原来源与两份完整声明必须先确定，不能以名字或代际描述替代实际来源权限。
	if source == nil || source.state == nil || source.state.identity.Generation == 0 || !validConnectionWaitLogConfig(acquire) || !validConnectionWaitLogConfig(transactionSlot) {
		return nil, ErrConnectionWaitLogPolicyInvalid
	}
	return &ConnectionWaitLogPolicy{state: &connectionWaitLogState{
		source: source.state,
		configs: [2]ConnectionWaitLogConfig{
			acquire,
			transactionSlot,
		},
		start: time.Now(),
	}}, nil
}

// validConnectionWaitLogConfig 业务作用：在停用时也拒绝不可执行的等待阈值、级别或冷却声明。
// 参数说明：
// - config：完整等待日志政策。
// 返回：阈值、Info或Warn及冷却范围都合法时为true，不分配或修改许可。
func validConnectionWaitLogConfig(config ConnectionWaitLogConfig) bool {
	return config.ThresholdMilliseconds >= 1 && config.ThresholdMilliseconds <= MaxConnectionWaitThresholdMilliseconds && (config.Level == slog.LevelInfo || config.Level == slog.LevelWarn) && config.CooldownMilliseconds <= MaxConnectionWaitLogCooldownMilliseconds
}

// ValidateSource 业务作用：复验等待日志仍属于原来源，阻止同名重建来源借用旧冷却和许可。
// 参数说明：
// - source：实际承担当前等待责任的原来源句柄。
// 返回：共享同一原来源状态时成功，零值、nil或同名新来源拒绝；来源关闭不抹去已受理等待的终态资格。
func (p *ConnectionWaitLogPolicy) ValidateSource(source *Source) error {
	if p == nil || p.state == nil || source == nil || source.state != p.state.source {
		return ErrConnectionWaitLogPolicyInvalid
	}
	return nil
}

// Decide 业务作用：为原来源已经成功取得连接后的完整等待事实发放有界日志许可。
// 参数说明：
// - source：实际等待所属的原来源，不能只传来源名字。
// - kind：固定取池或事务连接槽类别，不表示事务容量准入排队。
// - purpose：取池只接受四个固定用途，事务连接槽必须使用Direct。
// - outcome：已经确定的六类获取结果，只有OK可命中等待日志。
// - duration：真实等待的非负完整时长，不含SQL、消费者、连接持有或日志时间。
// 返回：成功超阈值事实及许可；不改连接结果或替调用方归还来源责任，失败、取消和超时不产生本政策日志。
func (p *ConnectionWaitLogPolicy) Decide(source *Source, kind ConnectionWaitKind, purpose ConnectionPurpose, outcome ConnectionAcquireOutcome, duration time.Duration) (ConnectionWaitLogDecision, error) {
	if err := p.ValidateSource(source); err != nil {
		return ConnectionWaitLogDecision{}, err
	}
	state := p.state
	elapsed := time.Since(state.start)
	if elapsed < 0 {
		elapsed = 0
	}
	return state.decide(kind, purpose, outcome, duration, uint64(elapsed/time.Millisecond)+1)
}

// decide 业务作用：在固定等待类别短锁中提交许可，四个取池用途共同限频而不争用事务槽窗口。
// 参数说明：
// - kind：两个固定等待类别之一。
// - purpose：明确固定用途，事务槽只接受Direct。
// - outcome：有效获取结果，不从错误正文推断。
// - duration：已完成等待的非负时长。
// - now：正单调毫秒序号，零不作为有效时刻。
// 返回：原始Duration直接比较阈值，许可先于I/O且不退还，抑制和许可数饱和，无排队或定时补发。
func (s *connectionWaitLogState) decide(kind ConnectionWaitKind, purpose ConnectionPurpose, outcome ConnectionAcquireOutcome, duration time.Duration, now uint64) (ConnectionWaitLogDecision, error) {
	// 未知用途或把事务槽伪装成取池用途会混淆责任，因此拒绝时不改变任何单元。
	if kind < ConnectionWaitAcquire || kind > ConnectionWaitTransactionSlot || purpose < ConnectionPurposeMapper || purpose > ConnectionPurposeDirect || kind == ConnectionWaitTransactionSlot && purpose != ConnectionPurposeDirect || outcome < ConnectionAcquireOK || outcome > ConnectionAcquireOther || duration < 0 || now == 0 {
		return ConnectionWaitLogDecision{}, ErrConnectionWaitLogPolicyInvalid
	}
	index := int(kind) - 1
	config := s.configs[index]
	decision := ConnectionWaitLogDecision{
		Level:                 config.Level,
		ThresholdMilliseconds: config.ThresholdMilliseconds,
		Delayed:               outcome == ConnectionAcquireOK && duration >= time.Duration(config.ThresholdMilliseconds)*time.Millisecond,
	}
	if !decision.Delayed {
		return decision, nil
	}
	cell := &s.cells[index]
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = connectionWaitLogAdd(&cell.delayed) || cell.saturated
	if !config.Enabled {
		return decision, nil
	}
	if config.CooldownMilliseconds != 0 && cell.next > now {
		cell.saturated = connectionWaitLogAdd(&cell.suppressed) || cell.saturated
		cell.saturated = connectionWaitLogAdd(&cell.pending) || cell.saturated
		return decision, nil
	}
	if config.CooldownMilliseconds != 0 {
		// 先提交窗口再交给输出者，过滤或阻塞不能重复分配同一等待许可。
		cell.next = now + config.CooldownMilliseconds
		if cell.next < now {
			cell.next = ^uint64(0)
		}
	}
	cell.saturated = connectionWaitLogAdd(&cell.allowed) || cell.saturated
	decision.Emit, decision.Sequence, decision.Suppressed = true, cell.allowed, cell.pending
	cell.pending = 0
	return decision, nil
}

// connectionWaitLogAdd 业务作用：保持等待日志事实在长时间运行后饱和，不因回绕重新表现为零。
// 参数说明：
// - value：当前固定单元内由调用方持锁保护的计数。
// 返回：已饱和则true并保留上界，否则累加一次并返回false。
func connectionWaitLogAdd(value *uint64) bool {
	if *value == ^uint64(0) {
		return true
	}
	*value++
	return false
}

// Snapshot 业务作用：读取原政策两个固定等待类别的许可与抑制事实，不把它们当作全部等待指标。
// 参数说明: 无。
// 返回：取池和事务槽顺序的独立快照，单元自洽而非跨单元同一时刻；Allowed只证明许可，零值拒绝。
func (p *ConnectionWaitLogPolicy) Snapshot() ([]ConnectionWaitLogSnapshot, error) {
	if p == nil || p.state == nil {
		return nil, ErrConnectionWaitLogPolicyInvalid
	}
	state := p.state
	snapshots := make([]ConnectionWaitLogSnapshot, len(state.cells))
	for index := range state.cells {
		cell := &state.cells[index]
		cell.mu.Lock()
		snapshots[index] = ConnectionWaitLogSnapshot{
			Kind:              ConnectionWaitKind(index + 1),
			Delayed:           cell.delayed,
			Allowed:           cell.allowed,
			Suppressed:        cell.suppressed,
			PendingSuppressed: cell.pending,
			Saturated:         cell.saturated,
		}
		cell.mu.Unlock()
	}
	return snapshots, nil
}

// String 业务作用：格式化等待政策时隐藏原来源及内部状态。
// 参数说明: 无。
// 返回：固定类型标识，不读取来源、池或连接材料。
func (p ConnectionWaitLogPolicy) String() string {
	return "natx.ConnectionWaitLogPolicy"
}

// GoString 业务作用：详细格式化也保持等待政策及来源权限不透明。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (p ConnectionWaitLogPolicy) GoString() string {
	return p.String()
}
