package namapper_core

import (
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"
)

const MaxMapperLogCooldownMilliseconds uint64 = 86400000
const MinMapperSQLLogCharacters = 128
const MaxMapperSQLLogCharacters = 16384

var ErrMapperSlowLogPolicyInvalid = errors.New("namapper-core: invalid slow log policy or method identity")

type MapperSlowLogConfig struct {
	Enabled              bool
	Level                slog.Level
	CooldownMilliseconds uint64
	IncludeSQL           bool
	MaxSQLCharacters     int
}

type MapperSlowMethodLogConfig struct {
	Method string
	Config MapperSlowLogConfig
}

type MapperSlowLogDecision struct {
	Slow                  bool
	Emit                  bool
	Level                 slog.Level
	ThresholdMilliseconds uint64
	Suppressed            uint64
	Sequence              uint64
	SQLTemplate           string
}

type MapperSlowLogSnapshot struct {
	Method            MapperMethod
	Slow              uint64
	Allowed           uint64
	Suppressed        uint64
	PendingSuppressed uint64
	Saturated         bool
}

type MapperSlowLogPolicy struct {
	state *mapperSlowLogState
}

type mapperSlowLogState struct {
	catalog    *mapperMethodCatalogState
	thresholds []uint64
	configs    []MapperSlowLogConfig
	start      time.Time
	templates  []string
	cells      []mapperSlowLogCell
}

type mapperSlowLogCell struct {
	mu         sync.Mutex
	next       uint64
	slow       uint64
	allowed    uint64
	suppressed uint64
	pending    uint64
	saturated  bool
}

// DefaultMapperSlowLogConfig 业务作用：为慢执行日志提供固定且默认不泄漏语句的输出政策。
// 参数说明: 无。
// 返回：启用、WARN、无冷却、默认不带SQL、最多2048字符；不启动日志或数据库动作。
func DefaultMapperSlowLogConfig() MapperSlowLogConfig {
	return MapperSlowLogConfig{
		Enabled:          true,
		Level:            slog.LevelWarn,
		MaxSQLCharacters: 2048,
	}
}

// NewMapperSlowLogPolicy 业务作用：按原静态方法目录冻结慢阈值、输出预算和独立冷却单元，禁止按请求扩展状态。
// 参数说明：
// - catalog：原静态方法目录，空目录合法。
// - thresholds：可选原目录阈值，nil使用1000毫秒，非nil零值或同名新目录不接受。
// - config：Info/Warn/Error级别、0至24小时冷却及128至16384字符SQL上限，SQL只在显式启用时预先清理。
// 返回：独立政策；非法声明整体拒绝，不执行日志、通知、SQL或创建后台任务。
func NewMapperSlowLogPolicy(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds, config MapperSlowLogConfig) (*MapperSlowLogPolicy, error) {
	return NewMapperSlowLogPolicyWithMethods(catalog, thresholds, config, nil)
}

// NewMapperSlowLogPolicyWithMethods 业务作用：在原目录内冻结每方法完整日志政策，继承由宿主预先确定，不按调用动态扩张或切换模板权限。
// 参数说明：
// - catalog：原静态方法目录，空目录合法。
// - thresholds：可选原目录阈值，nil使用1000毫秒，不接受同名新目录。
// - config：未被覆盖的方法使用的完整默认政策，即使所有方法被覆盖也必须合法。
// - methods：最多原目录方法数的精确Method及完整Config，不能重复或引用目录外方法，不是逐叶patch。
// 返回：整份冻结政策；任一配置无效均拒绝，不交付部分冷却状态、SQL模板或执行日志I/O。
func NewMapperSlowLogPolicyWithMethods(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds, config MapperSlowLogConfig, methods []MapperSlowMethodLogConfig) (*MapperSlowLogPolicy, error) {
	if catalog == nil || catalog.state == nil || !validMapperSlowLogConfig(config) || len(methods) > len(catalog.state.methods) {
		return nil, ErrMapperSlowLogPolicyInvalid
	}
	values, err := mapperSlowValues(catalog, thresholds)
	if err != nil {
		return nil, ErrMapperSlowLogPolicyInvalid
	}
	configs := make([]MapperSlowLogConfig, len(values))
	for index := range configs {
		configs[index] = config
	}
	seen := make(map[int]struct{}, len(methods))
	for _, override := range methods {
		method, err := catalog.Lookup(override.Method)
		if err != nil || !validMapperSlowLogConfig(override.Config) {
			return nil, ErrMapperSlowLogPolicyInvalid
		}
		// 同一原方法只能有一个完整覆盖，拒绝依赖输入顺序暗中替换模板输出权限。
		if _, duplicate := seen[method.index]; duplicate {
			return nil, ErrMapperSlowLogPolicyInvalid
		}
		seen[method.index] = struct{}{}
		configs[method.index] = override.Config
	}
	state := &mapperSlowLogState{
		catalog:    catalog.state,
		thresholds: values,
		configs:    configs,
		start:      time.Now(),
		templates:  make([]string, len(values)),
		cells:      make([]mapperSlowLogCell, len(values)),
	}
	for index, method := range state.catalog.methods {
		if configs[index].IncludeSQL {
			state.templates[index] = mapperSlowLogTemplate(method.SQLTemplate, configs[index].MaxSQLCharacters)
		}
	}
	return &MapperSlowLogPolicy{state: state}, nil
}

// validMapperSlowLogConfig 业务作用：统一验证默认与方法覆盖的完整预算，停用不允许潜伏非法输出设置。
// 参数说明：
// - config：显式完整慢日志政策。
// 返回：级别、冷却和SQL字符预算都合法时为true，不改变输入或建立日志状态。
func validMapperSlowLogConfig(config MapperSlowLogConfig) bool {
	return (config.Level == slog.LevelInfo || config.Level == slog.LevelWarn || config.Level == slog.LevelError) && config.CooldownMilliseconds <= MaxMapperLogCooldownMilliseconds && config.MaxSQLCharacters >= MinMapperSQLLogCharacters && config.MaxSQLCharacters <= MaxMapperSQLLogCharacters
}

// Thresholds 业务作用：让适配器使用与日志完全一致的原目录阈值建立指标观察域，避免慢计数和事件门禁漂移。
// 参数说明：
// - catalog：必须是政策绑定的原目录，不接受同名或同槽位新目录。
// 返回：独立不可变阈值句柄，公开值重赋不改变政策或其它观察域；身份不符拒绝。
func (p *MapperSlowLogPolicy) Thresholds(catalog *MapperMethodCatalog) (*MapperSlowThresholds, error) {
	if p == nil || p.state == nil || catalog == nil || catalog.state != p.state.catalog {
		return nil, ErrMapperSlowLogPolicyInvalid
	}
	return &MapperSlowThresholds{state: &mapperSlowThresholdState{
		catalog: p.state.catalog,
		values:  append([]uint64(nil), p.state.thresholds...),
	}}, nil
}

// Decide 业务作用：为已经选中的慢执行事件裁决一次输出资格，并在固定方法内累计冷却抑制事实。
// 参数说明：
// - method：必须属于原目录的实际方法。
// - duration：数据库客户端实际活跃时长；流调用方须先排除消费者时间，不能传取池或逻辑调用耗时。
// 返回：达到阈值及输出许可，不执行I/O；适配器须先决定错误或慢日志优先级，许可不证明实际日志已经写入。
func (p *MapperSlowLogPolicy) Decide(method MapperMethod, duration time.Duration) (MapperSlowLogDecision, error) {
	if p == nil || p.state == nil {
		return MapperSlowLogDecision{}, ErrMapperSlowLogPolicyInvalid
	}
	state := p.state
	elapsed := time.Since(state.start)
	if elapsed < 0 {
		elapsed = 0
	}
	return state.decide(method, duration, uint64(elapsed/time.Millisecond)+1)
}

// decide 业务作用：以单调毫秒和同一方法短临界区发放冷却许可，竞争者不等待日志完成或创建补发队列。
// 参数说明：
// - method：原方法身份。
// - duration：已确定的非负活跃时长。
// - now：从政策单调起点起算的正毫秒序号，零不作为有效时刻。
// 返回：零冷却每次允许，正冷却到点才允许并带走抑制数；所有计数饱和，时刻加法不会回绕。
func (s *mapperSlowLogState) decide(method MapperMethod, duration time.Duration, now uint64) (MapperSlowLogDecision, error) {
	if method.catalog != s.catalog || method.index < 0 || method.index >= len(s.cells) || duration < 0 || now == 0 {
		return MapperSlowLogDecision{}, ErrMapperSlowLogPolicyInvalid
	}
	config := s.configs[method.index]
	decision := MapperSlowLogDecision{
		Level:                 config.Level,
		ThresholdMilliseconds: s.thresholds[method.index],
	}
	decision.Slow = duration >= time.Duration(decision.ThresholdMilliseconds)*time.Millisecond
	if !decision.Slow {
		return decision, nil
	}
	cell := &s.cells[method.index]
	cell.mu.Lock()
	defer cell.mu.Unlock()
	cell.saturated = mapperCallAdd(&cell.slow, 1) || cell.saturated
	if !config.Enabled {
		return decision, nil
	}
	if config.CooldownMilliseconds != 0 && cell.next > now {
		cell.saturated = mapperCallAdd(&cell.suppressed, 1) || cell.saturated
		cell.saturated = mapperCallAdd(&cell.pending, 1) || cell.saturated
		return decision, nil
	}
	if config.CooldownMilliseconds != 0 {
		// 先提交许可再交给日志层，慢写入或过滤不能重新分配同一冷却窗口。
		cell.next = now + config.CooldownMilliseconds
		if cell.next < now {
			cell.next = ^uint64(0)
		}
	}
	cell.saturated = mapperCallAdd(&cell.allowed, 1) || cell.saturated
	decision.Emit, decision.Sequence, decision.Suppressed = true, cell.allowed, cell.pending
	decision.SQLTemplate = s.templates[method.index]
	cell.pending = 0
	return decision, nil
}

// Snapshot 业务作用：交付固定方法的慢命中、输出许可和冷却抑制事实，不把许可当成网络或日志交付成功。
// 参数说明: 无。
// 返回：独立有界列表，单方法内部自洽，跨方法不承诺同一瞬间；零值政策拒绝。
func (p *MapperSlowLogPolicy) Snapshot() ([]MapperSlowLogSnapshot, error) {
	if p == nil || p.state == nil {
		return nil, ErrMapperSlowLogPolicyInvalid
	}
	state := p.state
	snapshots := make([]MapperSlowLogSnapshot, len(state.cells))
	for index := range state.cells {
		cell := &state.cells[index]
		cell.mu.Lock()
		snapshots[index] = MapperSlowLogSnapshot{
			Method: MapperMethod{
				catalog: state.catalog,
				index:   index,
			},
			Slow:              cell.slow,
			Allowed:           cell.allowed,
			Suppressed:        cell.suppressed,
			PendingSuppressed: cell.pending,
			Saturated:         cell.saturated,
		}
		cell.mu.Unlock()
	}
	return snapshots, nil
}

// mapperSlowLogTemplate 业务作用：只在显式允许SQL时预先裁剪静态模板并替换控制字符，不触碰运行期绑定参数。
// 参数说明：
// - sql：原目录已经验证为UTF-8的静态模板。
// - maximum：经过政策验证的字符数上限。
// 返回：最多maximum个Unicode字符的独立文本，控制字符统一为空格，不添加后缀或重新拼接SQL。
func mapperSlowLogTemplate(sql string, maximum int) string {
	var builder strings.Builder
	limit := len(sql)
	if limit > maximum*4 {
		limit = maximum * 4
	}
	builder.Grow(limit)
	characters := 0
	for _, value := range sql {
		if characters == maximum {
			break
		}
		if unicode.IsControl(value) {
			value = ' '
		}
		builder.WriteRune(value)
		characters++
	}
	return builder.String()
}

// String 业务作用：政策默认诊断不展开SQL、方法目录或内部冷却状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MapperSlowLogPolicy) String() string {
	return "namapper_core.MapperSlowLogPolicy"
}

// GoString 业务作用：详细格式化同样保持原SQL和静态绑定私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (p MapperSlowLogPolicy) GoString() string {
	return p.String()
}
