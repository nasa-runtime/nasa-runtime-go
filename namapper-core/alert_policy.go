package namapper_core

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	notify "nasa/nanotify-core"
)

var ErrMapperAlertPolicyInvalid = errors.New("namapper-core: invalid alert policy or method identity")
var mapperAlertSequence atomic.Uint64

// MapperAlertRuleConfig 描述单路通知的完整冻结规则；零路由允许保留未接线的规则。
type MapperAlertRuleConfig struct {
	Enabled              bool
	Route                notify.AlertRoute
	Severity             notify.Severity
	CooldownMilliseconds uint64
	IncludeSQL           bool
	MaxSQLCharacters     int
}

type MapperAlertMethodConfig struct {
	Method         string
	SlowSQL        MapperAlertRuleConfig
	ExecutionError MapperAlertRuleConfig
}

type MapperAlertCounters struct {
	Matched    uint64
	Allowed    uint64
	Suppressed uint64
	Enqueued   uint64
	Full       uint64
	Stopping   uint64
	Ignored    uint64
	Invalid    uint64
	Exhausted  uint64
	Saturated  bool
}

type MapperAlertSnapshot struct {
	Method          MapperMethod
	SlowSQL         MapperAlertCounters
	ExecutionErrors [MapperDatabaseOutcomeCount]MapperAlertCounters
}

// MapperAlertDecision 只有Selected且Allowed时才尝试构造消息，Sequence非零后EnqueueOutcome才表示队列结果。
type MapperAlertDecision struct {
	Selected       bool
	Event          notify.EventKind
	Slow           bool
	Allowed        bool
	Sequence       uint64
	EnqueueOutcome notify.EnqueueOutcome
}

// MapperAlertPolicy 只持有原方法目录、具体队列与有限冷却，不拥有数据库、消费端或渠道客户端。
type MapperAlertPolicy struct {
	state *mapperAlertPolicyState
}

type mapperAlertPolicyState struct {
	catalog     *mapperMethodCatalogState
	thresholds  []uint64
	identity    notify.NotificationIdentity
	fingerprint string
	configs     []MapperAlertMethodConfig
	started     time.Time
	cells       []mapperAlertMethodCell
}

type mapperAlertMethodCell struct {
	slow   mapperAlertCell
	errors [MapperDatabaseOutcomeCount]mapperAlertCell
}

type mapperAlertCell struct {
	mu    sync.Mutex
	next  uint64
	facts MapperAlertCounters
}

// DefaultMapperAlertRules 业务作用：提供默认停用且独立预算的慢SQL与执行错误通知声明，不选择具体队列。
// 参数说明: 无。
// 返回：慢通知warning及60秒冷却，错误通知error及30秒冷却；均不附SQL，模板上限1024字符。
func DefaultMapperAlertRules() (slow MapperAlertRuleConfig, executionError MapperAlertRuleConfig) {
	slow = MapperAlertRuleConfig{
		Severity:             notify.SeverityWarning,
		CooldownMilliseconds: 60000,
		MaxSQLCharacters:     1024,
	}
	executionError = slow
	executionError.Severity = notify.SeverityError
	executionError.CooldownMilliseconds = 30000
	return slow, executionError
}

// NewMapperAlertPolicy 业务作用：为原静态方法目录冻结两路通知规则、统一慢阈值和部署身份。
// 参数说明：
// - catalog：实际适配器使用的原方法目录，空目录合法。
// - thresholds：可选原目录慢阈值，nil采用1000毫秒，不接受同名新目录。
// - identity：宿主已冻结的部署归属。
// - slow：完整慢SQL规则，零路由表示该路未接线，启用后仍不能调用渠道。
// - executionError：完整执行错误规则，优先级高于慢SQL，冷却按固定错误分类隔离。
// 返回：独立固定政策；停用仍校验严重度、冷却和SQL预算，不创建任务、执行日志或取得资源关闭权。
func NewMapperAlertPolicy(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds, identity notify.NotificationIdentity, slow, executionError MapperAlertRuleConfig) (*MapperAlertPolicy, error) {
	return NewMapperAlertPolicyWithMethods(catalog, thresholds, identity, slow, executionError, nil)
}

// NewMapperAlertPolicyWithMethods 业务作用：在默认规则上冻结原目录内唯一的完整方法覆盖，不让请求扩张通知维度。
// 参数说明：
// - catalog：原不可变方法目录，最多1024项。
// - thresholds：可选同原目录阈值，流调用须另外提供排除消费者后的活跃时长。
// - identity：原不可变部署身份，不读取进程环境或原始请求。
// - slow：默认完整慢SQL规则。
// - executionError：默认完整执行错误规则。
// - methods：原目录内的唯一完整覆盖，未声明、重复或超量整体拒绝。
// 返回：固定每方法一个慢窗口及十六个错误窗口；SQL材料只在真正获许可时按静态模板有界构造，不预先发送。
func NewMapperAlertPolicyWithMethods(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds, identity notify.NotificationIdentity, slow, executionError MapperAlertRuleConfig, methods []MapperAlertMethodConfig) (*MapperAlertPolicy, error) {
	// 完整规则先验证，不能把停用当作保留越界预算或目录外输出权限的理由。
	if catalog == nil || catalog.state == nil || !validMapperAlertRule(slow) || !validMapperAlertRule(executionError) || len(methods) > len(catalog.state.methods) {
		return nil, ErrMapperAlertPolicyInvalid
	}
	identityFields, err := identity.Fields()
	if err != nil {
		return nil, ErrMapperAlertPolicyInvalid
	}
	values, err := mapperSlowValues(catalog, thresholds)
	if err != nil {
		return nil, ErrMapperAlertPolicyInvalid
	}
	configs := make([]MapperAlertMethodConfig, len(values))
	for index := range configs {
		configs[index] = MapperAlertMethodConfig{
			SlowSQL:        slow,
			ExecutionError: executionError,
		}
	}
	seen := make([]bool, len(configs))
	for _, override := range methods {
		method, err := catalog.Lookup(override.Method)
		if err != nil || seen[method.index] || !validMapperAlertRule(override.SlowSQL) || !validMapperAlertRule(override.ExecutionError) {
			return nil, ErrMapperAlertPolicyInvalid
		}
		// 同一方法只有一份完整覆盖，不能依赖输入顺序暗中替换原路由或输出权限。
		seen[method.index] = true
		override.Method = ""
		configs[method.index] = override
	}
	fingerprint := sha256.Sum256([]byte(identityFields.Instance))
	return &MapperAlertPolicy{state: &mapperAlertPolicyState{
		catalog:     catalog.state,
		thresholds:  values,
		identity:    identity,
		fingerprint: hex.EncodeToString(fingerprint[:16]),
		configs:     configs,
		started:     time.Now(),
		cells:       make([]mapperAlertMethodCell, len(configs)),
	}}, nil
}

// validMapperAlertRule 业务作用：统一限制默认和覆盖的完整通知预算，零路由只表示未接线而不触发回调。
// 参数说明：
// - config：完整通知规则，停用也不能保留非法严重度、冷却或模板容量。
// 返回：四种严重度、最多24小时冷却、128至4096字符模板上限均合法时true。
func validMapperAlertRule(config MapperAlertRuleConfig) bool {
	return config.Severity <= notify.SeverityCritical && config.CooldownMilliseconds <= MaxMapperLogCooldownMilliseconds && config.MaxSQLCharacters >= 128 && config.MaxSQLCharacters <= notify.MaxNotificationSQLCharacters
}

// ValidateCatalog 业务作用：复验通知政策属于适配器实际使用的原目录，禁止用同名方法或槽位重绑。
// 参数说明：
// - catalog：实际Mapper client的原不可变目录。
// 返回：原私有目录相同时成功，nil、零值或同名新目录拒绝，不分配通知或改变冷却。
func (p *MapperAlertPolicy) ValidateCatalog(catalog *MapperMethodCatalog) error {
	// 方法名和下标相同不能授予另一份目录输出原模板或使用原队列的权限。
	if p == nil || p.state == nil || catalog == nil || catalog.state != p.state.catalog {
		return ErrMapperAlertPolicyInvalid
	}
	return nil
}

// ValidateThresholds 业务作用：在适配器准备期复验通知与数据库、流和日志共用同一原目录的完整慢阈值。
// 参数说明：
// - catalog：实际client的原静态目录，不能按名称替代。
// - thresholds：实际观察域的冻结阈值，nil表示统一1000毫秒。
// 返回：目录及每方法阈值全部相同时成功，差异整体拒绝，不改变窗口、发送通知或执行日志。
func (p *MapperAlertPolicy) ValidateThresholds(catalog *MapperMethodCatalog, thresholds *MapperSlowThresholds) error {
	// 输出与统计的慢定义必须一致，不能让同一次执行在不同出口被解释成不同阈值。
	if err := p.ValidateCatalog(catalog); err != nil {
		return err
	}
	values, err := mapperSlowValues(catalog, thresholds)
	if err != nil {
		return ErrMapperAlertPolicyInvalid
	}
	for index, value := range values {
		if value != p.state.thresholds[index] {
			return ErrMapperAlertPolicyInvalid
		}
	}
	return nil
}

// Snapshot 业务作用：读取原方法固定窗口的匹配、许可与实际入队结果，不把许可当作渠道送达。
// 参数说明: 无。
// 返回：每窗口内部自洽的独立累计；跨窗口不承诺同一瞬间事务，零值政策拒绝，不包含SQL或路由材料。
func (p *MapperAlertPolicy) Snapshot() ([]MapperAlertSnapshot, error) {
	if p == nil || p.state == nil {
		return nil, ErrMapperAlertPolicyInvalid
	}
	state := p.state
	result := make([]MapperAlertSnapshot, len(state.cells))
	for index := range state.cells {
		cell := &state.cells[index]
		result[index].Method = MapperMethod{
			catalog: state.catalog,
			index:   index,
		}
		cell.slow.mu.Lock()
		result[index].SlowSQL = cell.slow.facts
		cell.slow.mu.Unlock()
		for outcome := range cell.errors {
			cell.errors[outcome].mu.Lock()
			result[index].ExecutionErrors[outcome] = cell.errors[outcome].facts
			cell.errors[outcome].mu.Unlock()
		}
	}
	return result, nil
}

// String 业务作用：避免格式化展开方法目录、模板、部署身份或队列材料。
// 参数说明: 无。
// 返回：固定类型名称。
func (p MapperAlertPolicy) String() string {
	return "namapper_core.MapperAlertPolicy"
}

// GoString 业务作用：在详细格式化中保持通知声明与执行状态私有。
// 参数说明: 无。
// 返回：固定类型名称。
func (p MapperAlertPolicy) GoString() string {
	return p.String()
}

// LogValue 业务作用：阻止结构化日志递归展开政策或静态SQL模板。
// 参数说明: 无。
// 返回：固定类型文本。
func (p MapperAlertPolicy) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
