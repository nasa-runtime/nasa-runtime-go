package namapper_core

import (
	"errors"
	"log/slog"
	"sync"
	"time"
)

var ErrMapperErrorLogPolicyInvalid = errors.New("namapper-core: invalid execution error log policy or method identity")

type MapperErrorLogConfig struct {
	Enabled              bool
	Level                slog.Level
	CooldownMilliseconds uint64
	IncludeSQL           bool
	IncludeDatabaseCode  bool
	MaxSQLCharacters     int
}

type MapperErrorMethodLogConfig struct {
	Method string
	Config MapperErrorLogConfig
}

type MapperErrorLogDecision struct {
	ExecutionError bool
	Selected       bool
	Emit           bool
	Level          slog.Level
	Suppressed     uint64
	Sequence       uint64
	SQLTemplate    string
	DatabaseCode   string
}

type MapperErrorLogSnapshot struct {
	Method            MapperMethod
	Outcome           MapperDatabaseOutcome
	Errors            uint64
	Allowed           uint64
	Suppressed        uint64
	PendingSuppressed uint64
	Saturated         bool
}

type MapperErrorLogPolicy struct {
	state *mapperErrorLogState
}

type mapperErrorLogState struct {
	catalog   *mapperMethodCatalogState
	configs   []MapperErrorLogConfig
	templates []string
	start     time.Time
	cells     []mapperErrorLogCell
}

type mapperErrorLogCell struct {
	mu         sync.Mutex
	next       uint64
	errors     uint64
	allowed    uint64
	suppressed uint64
	pending    uint64
	saturated  bool
}

// DefaultMapperErrorLogConfig 业务作用：提供默认启用且不暴露SQL的数据库执行错误日志政策。
// 参数说明: 无。
// 返回：ERROR、无冷却、不带SQL、允许受限数据库代码及2048字符模板预算，不执行日志动作。
func DefaultMapperErrorLogConfig() MapperErrorLogConfig {
	return MapperErrorLogConfig{
		Enabled:             true,
		Level:               slog.LevelError,
		IncludeDatabaseCode: true,
		MaxSQLCharacters:    2048,
	}
}

// NewMapperErrorLogPolicy 业务作用：为原静态目录建立按方法和固定结果分类隔离的执行错误日志许可。
// 参数说明：
// - catalog：原静态方法目录，空目录合法。
// - config：完整输出政策，停用时仍验证全部输出预算。
// 返回：独立政策或声明错误，不创建后台任务，不调用错误对象或执行I/O。
func NewMapperErrorLogPolicy(catalog *MapperMethodCatalog, config MapperErrorLogConfig) (*MapperErrorLogPolicy, error) {
	return NewMapperErrorLogPolicyWithMethods(catalog, config, nil)
}

// NewMapperErrorLogPolicyWithMethods 业务作用：冻结完整方法覆盖及SQL权限，禁止运行期按错误正文扩张日志状态。
// 参数说明：
// - catalog：原静态目录，不接受目录外方法。
// - config：未覆盖方法的完整默认政策，即使全部方法覆盖仍须合法。
// - methods：最多原方法数的精确Method和完整Config，不允许重复，不作逐叶继承。
// 返回：整份政策；任一非法值整体拒绝，最多预留原方法数乘16个固定冷却单元。
func NewMapperErrorLogPolicyWithMethods(catalog *MapperMethodCatalog, config MapperErrorLogConfig, methods []MapperErrorMethodLogConfig) (*MapperErrorLogPolicy, error) {
	// 无原目录或完整政策不合法时不分配许可，避免停用配置在以后暴露未受限材料。
	if catalog == nil || catalog.state == nil || !validMapperErrorLogConfig(config) || len(methods) > len(catalog.state.methods) {
		return nil, ErrMapperErrorLogPolicyInvalid
	}
	configs := make([]MapperErrorLogConfig, len(catalog.state.methods))
	for index := range configs {
		configs[index] = config
	}
	seen := make(map[int]struct{}, len(methods))
	for _, override := range methods {
		method, err := catalog.Lookup(override.Method)
		if err != nil || !validMapperErrorLogConfig(override.Config) {
			return nil, ErrMapperErrorLogPolicyInvalid
		}
		// 重复覆盖会让输入顺序改变输出权限，因此整份声明必须拒绝。
		if _, duplicate := seen[method.index]; duplicate {
			return nil, ErrMapperErrorLogPolicyInvalid
		}
		seen[method.index] = struct{}{}
		configs[method.index] = override.Config
	}
	state := &mapperErrorLogState{
		catalog:   catalog.state,
		configs:   configs,
		templates: make([]string, len(configs)),
		start:     time.Now(),
		cells:     make([]mapperErrorLogCell, len(configs)*MapperDatabaseOutcomeCount),
	}
	for index, method := range state.catalog.methods {
		if configs[index].IncludeSQL {
			state.templates[index] = mapperSlowLogTemplate(method.SQLTemplate, configs[index].MaxSQLCharacters)
		}
	}
	return &MapperErrorLogPolicy{state: state}, nil
}

// validMapperErrorLogConfig 业务作用：保证默认和覆盖的错误日志级别、冷却与模板预算全部可执行。
// 参数说明：
// - config：完整政策，不根据Enabled跳过验证。
// 返回：仅WARN或ERROR、冷却不超过24小时及SQL字符预算合法时为true。
func validMapperErrorLogConfig(config MapperErrorLogConfig) bool {
	return (config.Level == slog.LevelWarn || config.Level == slog.LevelError) && config.CooldownMilliseconds <= MaxMapperLogCooldownMilliseconds && config.MaxSQLCharacters >= MinMapperSQLLogCharacters && config.MaxSQLCharacters <= MaxMapperSQLLogCharacters
}

// ValidateCatalog 业务作用：在适配器装配前确认错误日志政策仍绑定原静态目录。
// 参数说明：
// - catalog：必须与政策拥有同一原目录权限，同名新目录不接受。
// 返回：原身份一致时成功；零值或不符时拒绝，不转移或重建冷却状态。
func (p *MapperErrorLogPolicy) ValidateCatalog(catalog *MapperMethodCatalog) error {
	if p == nil || p.state == nil || catalog == nil || catalog.state != p.state.catalog {
		return ErrMapperErrorLogPolicyInvalid
	}
	return nil
}

// Decide 业务作用：为已完成的数据库分类选择执行错误事件并发放一次独立冷却许可。
// 参数说明：
// - method：原目录精确方法身份。
// - outcome：适配器已确认的固定数据库结果，不能用错误正文生成分类。
// - databaseCode：显式结构化数据库证据，不应通过任意错误对象的方法或Error文本取得。
// 返回：Selected表示启用的执行错误事件已占据优先级，即使受冷却抑制也不能回退重复慢日志；许可不证明日志交付。
func (p *MapperErrorLogPolicy) Decide(method MapperMethod, outcome MapperDatabaseOutcome, databaseCode string) (MapperErrorLogDecision, error) {
	if p == nil || p.state == nil {
		return MapperErrorLogDecision{}, ErrMapperErrorLogPolicyInvalid
	}
	state := p.state
	elapsed := time.Since(state.start)
	if elapsed < 0 {
		elapsed = 0
	}
	return state.decide(method, outcome, databaseCode, uint64(elapsed/time.Millisecond)+1)
}

// decide 业务作用：在固定方法及分类短锁内提交许可和抑制事实，使输出延迟不能重复占用同一冷却窗口。
// 参数说明：
// - method：原方法身份。
// - outcome：有效固定分类，正常、未命中、取消和panic不属于执行错误。
// - databaseCode：仅在获许可且显式启用时接受最多32字节ASCII字母、数字或下划线。
// - now：正单调毫秒序号，零不作为有效时刻。
// 返回：饱和计数及独立输出值；不持锁执行I/O，不排队补发，停用仍记录执行错误命中。
func (s *mapperErrorLogState) decide(method MapperMethod, outcome MapperDatabaseOutcome, databaseCode string, now uint64) (MapperErrorLogDecision, error) {
	// 同名新目录、未知分类和无效时刻均不能借用原单元，拒绝时不改变许可或计数。
	if method.catalog != s.catalog || method.index < 0 || method.index >= len(s.configs) || outcome < MapperDatabaseOK || outcome > MapperDatabaseOther || now == 0 {
		return MapperErrorLogDecision{}, ErrMapperErrorLogPolicyInvalid
	}
	config := s.configs[method.index]
	decision := MapperErrorLogDecision{
		ExecutionError: outcome != MapperDatabaseOK && outcome != MapperDatabaseNotFound && outcome != MapperDatabaseCancelled && outcome != MapperDatabasePanic,
		Level:          config.Level,
	}
	if !decision.ExecutionError {
		return decision, nil
	}
	decision.Selected = config.Enabled
	cell := &s.cells[method.index*MapperDatabaseOutcomeCount+int(outcome)-1]
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = mapperCallAdd(&cell.errors, 1) || cell.saturated
	if !decision.Selected {
		return decision, nil
	}
	if config.CooldownMilliseconds != 0 && cell.next > now {
		cell.saturated = mapperCallAdd(&cell.suppressed, 1) || cell.saturated
		cell.saturated = mapperCallAdd(&cell.pending, 1) || cell.saturated
		return decision, nil
	}
	if config.CooldownMilliseconds != 0 {
		// 先提交许可再交付日志材料，过滤、慢写入或失败都不能退还这一窗口。
		cell.next = now + config.CooldownMilliseconds
		if cell.next < now {
			cell.next = ^uint64(0)
		}
	}
	cell.saturated = mapperCallAdd(&cell.allowed, 1) || cell.saturated
	decision.Emit, decision.Sequence, decision.Suppressed = true, cell.allowed, cell.pending
	decision.SQLTemplate = s.templates[method.index]
	if config.IncludeDatabaseCode && validMapperDatabaseLogCode(databaseCode) {
		decision.DatabaseCode = databaseCode
	}
	cell.pending = 0
	return decision, nil
}

// validMapperDatabaseLogCode 业务作用：只允许有界机器代码进入日志字段，阻止正文、控制字符或Unicode混入。
// 参数说明：
// - code：宿主显式交付的结构化代码。
// 返回：最多32字节且全部为ASCII字母、数字或下划线时为true，空串保持为空字段。
func validMapperDatabaseLogCode(code string) bool {
	if len(code) > 32 {
		return false
	}
	for index := range code {
		character := code[index]
		if (character < 'a' || character > 'z') && (character < 'A' || character > 'Z') && (character < '0' || character > '9') && character != '_' {
			return false
		}
	}
	return true
}

// Snapshot 业务作用：交付原目录乘固定16分类的错误命中、许可及冷却抑制事实。
// 参数说明: 无。
// 返回：按原方法及分类顺序排列的独立有界列表，单元内部自洽，跨单元不保证同一时刻；零值拒绝。
func (p *MapperErrorLogPolicy) Snapshot() ([]MapperErrorLogSnapshot, error) {
	if p == nil || p.state == nil {
		return nil, ErrMapperErrorLogPolicyInvalid
	}
	state := p.state
	snapshots := make([]MapperErrorLogSnapshot, len(state.cells))
	for index := range state.cells {
		cell := &state.cells[index]
		cell.mu.Lock()
		snapshots[index] = MapperErrorLogSnapshot{
			Method: MapperMethod{
				catalog: state.catalog,
				index:   index / MapperDatabaseOutcomeCount,
			},
			Outcome:           MapperDatabaseOutcome(index%MapperDatabaseOutcomeCount + 1),
			Errors:            cell.errors,
			Allowed:           cell.allowed,
			Suppressed:        cell.suppressed,
			PendingSuppressed: cell.pending,
			Saturated:         cell.saturated,
		}
		cell.mu.Unlock()
	}
	return snapshots, nil
}

// String 业务作用：格式化政策时隐藏原目录、SQL及内部状态。
// 参数说明: 无。
// 返回：固定类型标识，不展开任何业务材料。
func (p MapperErrorLogPolicy) String() string {
	return "namapper_core.MapperErrorLogPolicy"
}

// GoString 业务作用：详细格式化也保持政策不透明，防止模板与目录被展开。
// 参数说明: 无。
// 返回：与普通格式化相同的固定类型标识。
func (p MapperErrorLogPolicy) GoString() string {
	return p.String()
}
