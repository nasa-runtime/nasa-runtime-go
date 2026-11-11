// Package naml 在固定来源权限和有限预算内读取、解码 JSON/YAML/TOML、求值并绑定配置，不发布应用运行态。
package naml

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"

	"nasa/nalog"
)

// ErrorKind 是不包含配置正文、路径或环境名称的固定失败类别。
type ErrorKind string

const (
	Invalid       ErrorKind = "invalid"
	Format        ErrorKind = "format"
	Unsupported   ErrorKind = "unsupported"
	Unreadable    ErrorKind = "unreadable"
	Encoding      ErrorKind = "encoding"
	Duplicate     ErrorKind = "duplicate"
	Expression    ErrorKind = "expression"
	Unresolved    ErrorKind = "unresolved"
	Cycle         ErrorKind = "cycle"
	Limit         ErrorKind = "limit"
	Binding       ErrorKind = "binding"
	Denied        ErrorKind = "denied"
	Missing       ErrorKind = "missing"
	FileType      ErrorKind = "file_type"
	SourceChanged ErrorKind = "source_changed"
	CloseFailed   ErrorKind = "close_failed"
	Declaration   ErrorKind = "declaration"
)

// ConfigError 默认只展示固定类别，字段路径必须通过 Path 显式读取并由调用方保护。
type ConfigError struct {
	kind ErrorKind
	path string
}

// Error 业务作用：向普通错误输出提供脱敏原因，不展开配置材料。
// 参数说明: 无。
// 返回：固定 naml 前缀和错误类别。
func (e ConfigError) Error() string {
	return "naml: " + string(e.kind)
}

// GoString 业务作用：避免详细格式化暴露错误关联的配置路径。
// 参数说明: 无。
// 返回：与 Error 相同的安全描述。
func (e ConfigError) GoString() string {
	return e.Error()
}

// Kind 业务作用：让宿主按固定失败类别裁决候选处理。
// 参数说明: 无。
// 返回：本次校验或求值失败类别。
func (e ConfigError) Kind() ErrorKind {
	return e.kind
}

// Path 业务作用：向有权调用者显式提供错误字段，便于定位候选声明。
// 参数说明: 无。
// 返回：字段路径或空根路径；可能包含业务名称，不应直接写入公开日志。
func (e ConfigError) Path() string {
	return e.path
}

// Limits 限制树复制、语法和实际依赖求值，不能由配置正文提高。
type Limits struct {
	// Depth 同时约束树、嵌套默认分支和依赖求值栈，最多256。
	Depth int
	// Nodes 限制整棵输入树与 JSON 字段提示新解析的累计节点，容器本身也计费。
	Nodes int
	// StringBytes 限制单个值文本、原始数字文本与最终拼接文本。
	StringBytes int
	// TextBytes 限制输入及 JSON 字段提示的累计键和值文本，json.Number 按原文计费。
	TextBytes int
	// PathBytes 限制输入及 JSON 字段提示的累计规范化节点路径字节。
	PathBytes int
	// ExpandedBytes 对实际展开文本累计计费，包括再次命中的缓存文本。
	ExpandedBytes int
	// Visits 包含普通遍历、依赖查询和缓存命中。
	Visits int
	// Tokens 限制全树语法节点，包括未采用的默认分支。
	Tokens int
}

// DefaultLimits 业务作用：提供确定的内存配置求值预算，不从待解析数据读取限额。
// 参数说明: 无。
// 返回：深度64、节点和语法节点各100000、单文本1MiB、文本/路径各32MiB、展开16MiB及200000次访问。
func DefaultLimits() Limits {
	return Limits{
		Depth:         64,
		Nodes:         100000,
		StringBytes:   1 << 20,
		TextBytes:     32 << 20,
		PathBytes:     32 << 20,
		ExpandedBytes: 16 << 20,
		Visits:        200000,
		Tokens:        100000,
	}
}

// Options 固定本轮表达式语义；零值使用严格解析、环境回退与默认预算。
type Options struct {
	// Limits 整体为零时使用默认，部分填写或非正值拒绝。
	Limits Limits
	// AllowLiteralKeys 显式接纳含点或方括号的原样对象键，默认保持严格键合同，不进行路径展开。
	AllowLiteralKeys bool
	// DisablePlaceholders 跳过全部表达式语法校验；显式类型提示仍执行。
	DisablePlaceholders bool
	// DisableEnvironment 禁止配置引用未命中后的环境查询。
	DisableEnvironment bool
	// PreserveUnresolved 仅保留语法合法且没有可用值或默认值的引用。
	PreserveUnresolved bool
	// Hints 是受信字段类型与表达式策略；最长父路径优先，构造时复制冻结。
	Hints map[string]ValueHint
}

// Report 是原始候选规模与实际求值消耗，不含配置正文或依赖名称；脱敏投影保留此求值记录，不用它表示投影后树的当前尺寸。
type Report struct {
	Nodes               int
	TextBytes           int
	PathBytes           int
	ExpandedBytes       int
	Visits              int
	Tokens              int
	Dependencies        int
	EnvironmentAccesses int
	// HintNodes、HintTextBytes、HintPathBytes 是 JSON 提示的额外成本，与对应输入成本共同受 Limits 约束。
	HintNodes     int
	HintTextBytes int
	HintPathBytes int
}

// Resolver 固定环境与策略，可并发创建独立候选，使用后不可复制；它不持有文件、连接、监听或应用发布权。
type Resolver struct {
	environment *Environment
	options     Options
	hints       map[string]ValueHint
	protected   map[string]struct{}
	id          uint64
	faults      [len(configErrorKinds) + 3]nalog.EventGate
	selections  [len(configErrorKinds) + 3]nalog.EventGate
}

// Resolution 保存已经完整求值的私有树，显式读取会复制容器，默认格式化不输出正文。
type Resolution struct {
	tree         map[string]any
	dependencies map[string]map[string]struct{}
	environment  map[string]map[string]struct{}
	report       Report
}

var configLogger = nalog.For("naml")
var configSequence atomic.Uint64
var configFault nalog.EventGate
var configErrorKinds = [...]ErrorKind{Invalid, Encoding, Duplicate, Expression, Unresolved, Cycle, Limit, Binding, Denied, Format, Unsupported, Unreadable, Missing, FileType, SourceChanged, CloseFailed, Declaration}

// NewResolver 业务作用：在候选求值前冻结环境快照和受信资源限额。
// 参数说明：
// - environment：显式快照；nil 表示空环境，不自动访问进程环境。
// - options：受信预算、字段提示及显式字面键许可；零值预算使用默认，自定义预算各项必须为正，深度最多256。
// 返回：独立求值器；预算或字段提示非法、重复或超额时返回固定错误且不生成候选。
func NewResolver(environment *Environment, options Options) (*Resolver, error) {
	if !prepareLimits(&options.Limits) {
		if decision := configFault.Failure(); decision.Emit {
			configLogger.Error("configuration resolver rejected", "operation", "resolver_config", "reason", "invalid_limits", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: Invalid}
	}
	hints, err := freezeHints(options.Hints)
	if err != nil {
		if decision := configFault.Failure(); decision.Emit {
			_, reason, level := classifyFailure(err)
			configLogger.Log(context.Background(), level, "configuration resolver rejected", "operation", "resolver_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, err
	}
	options.Hints = nil
	resolver := &Resolver{
		environment: environment,
		options:     options,
		hints:       hints,
		id:          configSequence.Add(1),
	}
	if decision := configFault.Recovery(); decision.Emit {
		configLogger.Info("configuration resolver observed valid", "owner_id", resolver.id, "operation", "resolver_config", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration resolver prepared", "owner_id", resolver.id, "operation", "resolver_prepare")
	return resolver, nil
}

// Resolve 业务作用：在独立副本上求值完整树，失败不改变输入或上一次成功结果。
// 参数说明：
// - ctx：本次取消和期限；在复制、解析与依赖边界检查，不创建取消 goroutine。
// - tree：已由宿主取得的映射树，调用期间不可并发修改；允许嵌套 map[string]any、[]any 和有限标量。
// 返回：完整候选或错误；不读取文件、执行 imports、绑定资源或自动发布配置。
func (r *Resolver) Resolve(ctx context.Context, tree map[string]any) (result *Resolution, err error) {
	return r.resolve(ctx, tree, nil)
}

// ResolveOverlaid 业务作用：求值已覆盖的完整树，同时保留环境输入的字面量身份。
// 参数说明：
// - ctx：复制、解析和依赖边界的取消与期限。
// - document：Overlay 已完成的不可变候选，环境原值不得被重新执行为表达式。
// 返回：完整求值结果；nil 文档或其它失败不修改原候选，不发布业务配置。
func (r *Resolver) ResolveOverlaid(ctx context.Context, document *OverlaidDocument) (*Resolution, error) {
	if document == nil {
		return r.resolve(ctx, nil, nil)
	}
	return r.resolve(ctx, document.tree, document.origins)
}

// resolve 业务作用：在独立副本上共享普通树与受保护环境树的求值路径。
// 参数说明：
// - ctx：当前求值取消与期限。
// - tree：完整映射输入，调用期间不得并发修改。
// - literals：环境覆盖根路径到原始名称的不可变记录，仅用于保护字面量边界。
// 返回：完整候选或脱敏错误，日志责任由当前调用保留。
func (r *Resolver) resolve(ctx context.Context, tree map[string]any, literals map[string]string) (result *Resolution, err error) {
	if r == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		r.observe(result, err)
	}()
	state, err := r.prepare(ctx, tree, literals)
	if err != nil {
		return nil, err
	}
	resolved, err := state.node("")
	if err != nil {
		return nil, err
	}
	return &Resolution{
		tree:         resolved.(map[string]any),
		dependencies: state.dependencies,
		environment:  state.environment,
		report:       state.report,
	}, nil
}

// prepare 业务作用：为完整或选择性求值冻结整个输入结构，未请求字段也不能绕过容量和类型门禁。
// 参数说明：
// - ctx：冻结期间的取消与期限。
// - tree：调用期间不得并发修改的完整映射。
// - literals：不可变的环境覆盖根记录，普通输入为空。
// 返回：独立求值状态；仅校验结构，不提前解析任何字段的表达式。
func (r *Resolver) prepare(ctx context.Context, tree map[string]any, literals map[string]string) (*evaluator, error) {
	if ctx == nil || tree == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	state := &evaluator{
		ctx:          ctx,
		resolver:     r,
		nodes:        make(map[string]any),
		cache:        make(map[string]any),
		active:       make(map[string]bool),
		dependencies: make(map[string]map[string]struct{}),
		environment:  make(map[string]map[string]struct{}),
		literals:     literals,
	}
	if _, err := state.freeze(tree, "", 0); err != nil {
		return nil, err
	}
	return state, nil
}

// Tree 业务作用：向有权调用者交付独立配置容器，避免外部修改污染已完成候选。
// 参数说明: 无。
// 返回：完整树副本；原始配置可能含密钥材料，不应直接格式化为日志。
func (r *Resolution) Tree() map[string]any {
	return copyValue(r.tree).(map[string]any)
}

// Report 业务作用：提供原始候选求值过程的有限规模摘要，脱敏投影不伪造新的求值消耗。
// 参数说明: 无。
// 返回：独立的原始求值计数，不包含原值、环境名称或字段路径；Redact结果沿用源候选的此记录。
func (r *Resolution) Report() Report {
	return r.report
}

// Dependencies 业务作用：向有权调用者解释实际采用的配置字段依赖。
// 参数说明: 无。
// 返回：独立且排序的依赖列表；不包含未采用默认分支，名称由调用方保护。
func (r *Resolution) Dependencies() map[string][]string {
	return copyAccesses(r.dependencies)
}

// EnvironmentAccesses 业务作用：显式解释实际命中的环境名称，不暴露环境值。
// 参数说明: 无。
// 返回：独立且排序的名称列表，不包含未采用的默认分支或未命中候选。
func (r *Resolution) EnvironmentAccesses() map[string][]string {
	return copyAccesses(r.environment)
}

// String 业务作用：阻止配置候选通过普通格式化泄漏正文。
// 参数说明: 无。
// 返回：只含原始求值节点规模的摘要，脱敏投影不将其改写为当前树尺寸。
func (r Resolution) String() string {
	return fmt.Sprintf("naml.Resolution{nodes:%d}", r.report.Nodes)
}

// GoString 业务作用：保持详细格式化与普通格式化相同的脱敏边界。
// 参数说明: 无。
// 返回：只含节点规模的摘要。
func (r Resolution) GoString() string {
	return r.String()
}

// LogValue 业务作用：防止结构化日志序列化候选的内部材料。
// 参数说明: 无。
// 返回：仅节点计数。
func (r Resolution) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("nodes", r.report.Nodes))
}

// observe 业务作用：按有限失败类别观察候选拒绝、后续有效候选与完成规模，不输出材料。
// 参数说明：
// - result：完整候选；失败时为 nil。
// - err：本次求值结果。
// 返回：取消 INFO、期限和限额 WARN、其它错误 ERROR；事件均不持配置锁，不发布应用状态。
func (r *Resolver) observe(result *Resolution, err error) {
	// 异常退出没有候选，不能在 defer 中覆盖原有 panic 或把 Goexit 当作成功。
	if result == nil && err == nil {
		if decision := r.faults[len(configErrorKinds)+2].Failure(); decision.Emit {
			configLogger.Error("configuration candidate interrupted", "owner_id", r.id, "operation", "resolve_reject", "reason", "abnormal_exit", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if err == nil {
		for index := range r.faults {
			if decision := r.faults[index].Recovery(); decision.Emit {
				configLogger.Info("configuration candidate observed valid", "owner_id", r.id, "operation", "resolve_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
		configLogger.Info("configuration candidate resolved", "owner_id", r.id, "operation", "resolve_complete", "nodes", result.report.Nodes, "expanded_bytes", result.report.ExpandedBytes, "visits", result.report.Visits)
		return
	}
	index, reason, level := classifyFailure(err)
	if decision := r.faults[index].Failure(); decision.Emit {
		configLogger.Log(context.Background(), level, "configuration candidate rejected", "owner_id", r.id, "operation", "resolve_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// prepareLimits 业务作用：由内存求值与文档解码共享受信预算校验，不从正文放宽限额。
// 参数说明：
// - limits：调用方限额；整体零值替换为默认值。
// 返回：各项为正且深度最多256时有效，不执行日志或资源动作。
func prepareLimits(limits *Limits) bool {
	if *limits == (Limits{}) {
		*limits = DefaultLimits()
	}
	l := *limits
	return l.Depth >= 1 && l.Depth <= 256 && l.Nodes > 0 && l.StringBytes > 0 && l.TextBytes > 0 && l.PathBytes > 0 && l.ExpandedBytes > 0 && l.Visits > 0 && l.Tokens > 0
}

// classifyFailure 业务作用：让各配置阶段使用固定且无材料的错误类别和事件级别。
// 参数说明：
// - err：阶段返回的错误；不读取任意错误正文。
// 返回：固定门禁索引、原因和级别；取消为 INFO，期限、容量或来源变化为 WARN。
func classifyFailure(err error) (int, string, slog.Level) {
	index, reason, level := 0, string(Invalid), slog.LevelError
	var configured *ConfigError
	if errors.As(err, &configured) {
		for candidate, kind := range configErrorKinds {
			if configured.kind == kind {
				index, reason = candidate, string(kind)
				break
			}
		}
		if configured.kind == Limit || configured.kind == SourceChanged {
			level = slog.LevelWarn
		}
	} else if errors.Is(err, context.Canceled) {
		index, reason, level = len(configErrorKinds), "canceled", slog.LevelInfo
	} else if errors.Is(err, context.DeadlineExceeded) {
		index, reason, level = len(configErrorKinds)+1, "deadline_exceeded", slog.LevelWarn
	}
	return index, reason, level
}
