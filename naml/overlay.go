package naml

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// OverlayMapping 固定环境名称映射规则；空 Separator 使用单下划线前缀和一个平面字段。
type OverlayMapping struct {
	Prefix    string
	Separator string
}

// OverlayOptions 不从配置正文取得覆盖权限，零值采用 APP__ 和默认树预算。
type OverlayOptions struct {
	// AllowLiteralKeys 显式允许输入树、环境路径段及结构化JSON中的字面点或方括号，不改变Separator权限。
	AllowLiteralKeys bool
	// Mapping 为 nil 时使用 APP__；非 nil 时保留显式空前缀或空分隔符，构造时复制。
	Mapping *OverlayMapping
	// Structured 显式允许 JSON 对象/数组值与已有数组下标，默认只写原样字符串映射。
	Structured bool
	// Limits 约束输入树和覆盖工作；Nodes/TextBytes/PathBytes 累计收费，覆盖不退还。
	Limits Limits
}

// OverlayReport 只记录输入和覆盖工作规模，不含环境名称、字段或原值。
type OverlayReport struct {
	InputNodes int
	WorkNodes  int
	TextBytes  int
	PathBytes  int
	Entries    int
}

// OverlaidDocument 保留环境值的字面量身份，须由 ResolveOverlaid 接续求值。
type OverlaidDocument struct {
	tree    map[string]any
	origins map[string]string
	report  OverlayReport
}

// Overlay 固定环境快照及映射规则，可并发构造独立候选，使用后不可复制。
type Overlay struct {
	environment      *Environment
	mapping          OverlayMapping
	structured       bool
	allowLiteralKeys bool
	limits           Limits
	id               uint64
	faults           [len(configErrorKinds) + 3]nalog.EventGate
}

var overlayConfigFault nalog.EventGate

// NewOverlay 业务作用：冻结结构覆盖的环境、命名规则和预算，不隐式读取进程环境。
// 参数说明：
// - environment：固定快照，nil 表示没有环境条目；结构覆盖与占位符回退名单互不替代。
// - options：映射规则、显式字面键许可和完整树限额，零值使用默认严格模式。
// 返回：独立覆盖器；无效编码、控制字符、超过4096字节的完整前缀或非法预算拒绝。
func NewOverlay(environment *Environment, options OverlayOptions) (*Overlay, error) {
	mapping := OverlayMapping{
		Prefix:    "APP",
		Separator: "__",
	}
	if options.Mapping != nil {
		mapping = *options.Mapping
	}
	separator := mapping.Separator
	if separator == "" {
		separator = "_"
	}
	if !prepareLimits(&options.Limits) || len(mapping.Prefix) > 4096-len(separator) ||
		!utf8.ValidString(mapping.Prefix) || !utf8.ValidString(separator) ||
		strings.ContainsFunc(mapping.Prefix, unicode.IsControl) || strings.ContainsFunc(separator, unicode.IsControl) {
		if decision := overlayConfigFault.Failure(); decision.Emit {
			configLogger.Error("configuration overlay rejected", "operation", "overlay_config", "reason", "invalid_options", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: Invalid}
	}
	result := &Overlay{
		environment: environment,
		mapping: OverlayMapping{
			Prefix:    strings.Clone(mapping.Prefix),
			Separator: strings.Clone(mapping.Separator),
		},
		structured:       options.Structured,
		allowLiteralKeys: options.AllowLiteralKeys,
		limits:           options.Limits,
		id:               configSequence.Add(1),
	}
	if decision := overlayConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration overlay observed valid", "owner_id", result.id, "operation", "overlay_config", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration overlay prepared", "owner_id", result.id, "operation", "overlay_prepare")
	return result, nil
}

// Apply 业务作用：在独立配置树上执行固定环境层覆盖，拒绝同层别名和父子路径冲突。
// 参数说明：
// - ctx：复制、计划和逐字段赋值边界的取消与期限。
// - tree：完整映射输入，调用期间不得并发修改；失败不改变输入或此前成功结果。
// 返回：保留字面量身份的完整候选；默认原样字符串，Structured 显式允许 JSON 容器及已有数组下标。
func (o *Overlay) Apply(ctx context.Context, tree map[string]any) (result *OverlaidDocument, err error) {
	if o == nil || o.limits.Nodes <= 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		o.observe(result, err)
	}()
	if ctx == nil || tree == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	state := evaluator{
		ctx: ctx,
		resolver: &Resolver{
			options: Options{
				Limits:           o.limits,
				AllowLiteralKeys: o.allowLiteralKeys,
			},
		},
		nodes: make(map[string]any),
	}
	frozen, err := state.freeze(tree, "", 0)
	if err != nil {
		return nil, err
	}
	report := OverlayReport{
		InputNodes: state.report.Nodes,
		WorkNodes:  state.report.Nodes,
		TextBytes:  state.report.TextBytes,
		PathBytes:  state.report.PathBytes,
	}
	// 在写入私有树前检查全部环境路径，不能以迭代顺序消解同层父子或大小写碰撞。
	plan, err := o.plan(ctx, frozen, &report)
	if err != nil {
		return nil, err
	}
	origins := make(map[string]string, len(plan))
	for _, entry := range plan {
		if _, err := assignOverlay(ctx, frozen, entry.segments, entry.value); err != nil {
			return nil, err
		}
		origins[entry.path] = entry.name
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &OverlaidDocument{
		tree:    frozen.(map[string]any),
		origins: origins,
		report:  report,
	}, nil
}

type overlayEntry struct {
	name     string
	path     string
	segments []overlaySegment
	value    any
}

type overlaySegment struct {
	key     string
	index   int
	indexed bool
}

type overlayPath struct {
	children map[overlaySegment]*overlayPath
	terminal bool
}

// names 业务作用：只选择权限允许且匹配前缀的环境项，未采用的非法编码值不影响装配。
// 参数说明：
// - ctx：逐条检查的取消与期限。
// - prefix：含分隔符的完整前缀，ASCII 大小写不敏感。
// 返回：按原始名称排序的条目；匹配且有权读取的非法值编码拒绝整轮。
func (o *Overlay) names(ctx context.Context, prefix string) ([]string, error) {
	if o.environment == nil {
		return nil, nil
	}
	names := make([]string, 0)
	for name, value := range o.environment.values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if o.environment.overlayAllowed != nil {
			// 覆盖白名单只选择可参与赋值的现存名称，不借占位符权限扩大覆盖范围。
			if _, allowed := o.environment.overlayAllowed[name]; !allowed {
				continue
			}
		}
		if len(name) < len(prefix) || asciiLower(name[:len(prefix)]) != prefix {
			continue
		}
		if !utf8.ValidString(value) {
			return nil, &ConfigError{kind: Encoding}
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// plan 业务作用：在分配路径与值副本前累计覆盖成本，并用有界路径树拒绝父子及同名赋值。
// 参数说明：
// - ctx：逐来源和字段边界的取消与期限。
// - tree：覆盖前的完整私有树，仅用于判定已有数组，不采用同层其它覆盖的中间结果。
// - report：已计入输入树的本轮工作量，任何失败后整体丢弃。
// 返回：全部无歧义且已冻结的赋值计划，不读取当前进程环境或重执行值中的表达式。
func (o *Overlay) plan(ctx context.Context, tree any, report *OverlayReport) ([]overlayEntry, error) {
	separator := o.mapping.Separator
	if separator == "" {
		separator = "_"
	}
	prefix := asciiLower(o.mapping.Prefix + separator)
	names, err := o.names(ctx, prefix)
	if err != nil {
		return nil, err
	}
	plan := make([]overlayEntry, 0, len(names))
	root := &overlayPath{}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		suffix := name[len(prefix):]
		if suffix == "" {
			return nil, &ConfigError{kind: Invalid}
		}
		if len(suffix) > 4096 {
			return nil, &ConfigError{kind: Limit}
		}
		suffix = asciiLower(suffix)
		count := 1
		if o.mapping.Separator != "" {
			count += strings.Count(suffix, o.mapping.Separator)
		}
		if count > o.limits.Depth || !mergeCharge(&report.WorkNodes, count, o.limits.Nodes) {
			return nil, &ConfigError{kind: Limit}
		}
		rawSegments := []string{suffix}
		if o.mapping.Separator != "" {
			rawSegments = strings.Split(suffix, o.mapping.Separator)
		}
		segments, path, err := o.path(tree, rawSegments, report)
		if err != nil {
			return nil, err
		}
		if !root.insert(segments) {
			return nil, &ConfigError{
				kind: Invalid,
				path: path,
			}
		}
		value, err := o.value(ctx, o.environment.values[name], path, len(segments), report)
		if err != nil {
			return nil, err
		}
		plan = append(plan, overlayEntry{
			name:     name,
			path:     path,
			segments: segments,
			value:    value,
		})
	}
	report.Entries = len(plan)
	return plan, nil
}

// insert 业务作用：使用确切字段段检查同层路径，名称前缀相似不等于父子关系。
// 参数说明：
// - segments：已通过深度、节点及文本预算的完整字段路径。
// 返回：无现存父级、同路径或后代赋值时登记成功，否则拒绝且整轮计划废弃。
func (p *overlayPath) insert(segments []overlaySegment) bool {
	current := p
	for _, segment := range segments {
		if current.terminal {
			return false
		}
		if current.children == nil {
			current.children = make(map[overlaySegment]*overlayPath)
		}
		next := current.children[segment]
		if next == nil {
			next = &overlayPath{}
			current.children[segment] = next
		}
		current = next
	}
	if current.terminal || len(current.children) != 0 {
		return false
	}
	current.terminal = true
	return true
}

// assignOverlay 业务作用：只更新已有数组元素或映射字段，不创建稀疏数组或替换不兼容父容器。
// 参数说明：
// - ctx：逐路径节点的取消与期限。
// - node：当前私有候选节点。
// - segments：剩余的已校验字段或数组索引段。
// - value：已经计入预算的私有字符串或结构化 JSON 值。
// 返回：赋值后的私有节点；容器冲突返回 Invalid，不修改调用者原树。
func assignOverlay(ctx context.Context, node any, segments []overlaySegment, value any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(segments) == 0 {
		return value, nil
	}
	segment := segments[0]
	if segment.indexed {
		array, ok := node.([]any)
		// 索引仅有访问已有元素的资格；越界不能扩容或补 null 来猜测调用方意图。
		if !ok || segment.index >= len(array) {
			return nil, &ConfigError{kind: Invalid}
		}
		child, err := assignOverlay(ctx, array[segment.index], segments[1:], value)
		if err != nil {
			return nil, err
		}
		array[segment.index] = child
		return array, nil
	}
	if node == nil {
		node = make(map[string]any)
	}
	mapping, ok := node.(map[string]any)
	if !ok {
		// 标量或数组父级没有字段写入资格，不能为了覆盖成功而抹掉已有容器语义。
		return nil, &ConfigError{kind: Invalid}
	}
	child, err := assignOverlay(ctx, mapping[segment.key], segments[1:], value)
	if err != nil {
		return nil, err
	}
	mapping[segment.key] = child
	return mapping, nil
}

// asciiLower 业务作用：仅折叠 ASCII 大小写，保持非 ASCII 环境名称和字段的确切身份。
// 参数说明：
// - text：已经受来源或名称预算约束的输入文本。
// 返回：ASCII 小写表示，不做 Unicode 归一化。
func asciiLower(text string) string {
	return strings.Map(func(char rune) rune {
		if char >= 'A' && char <= 'Z' {
			return char + ('a' - 'A')
		}
		return char
	}, text)
}

// observe 业务作用：以固定来源记录结构覆盖完成、拒绝和恢复，不输出环境原名或原值。
// 参数说明：
// - result：完整覆盖候选，失败或异常退出时为空。
// - err：正常错误；panic/Goexit 不被转换为正常返回。
// 返回：完成及取消 INFO、容量/期限 WARN、其它失败 ERROR，当前调用保留同步输出责任。
func (o *Overlay) observe(result *OverlaidDocument, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "overlay_exited", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := o.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration overlay rejected", "owner_id", o.id, "operation", "overlay_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range o.faults {
		if decision := o.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration overlay observed valid", "owner_id", o.id, "operation", "overlay_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration environment overlaid", "owner_id", o.id, "operation", "overlay_complete", "entries", result.report.Entries, "work_nodes", result.report.WorkNodes)
}
