package naml

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"unicode/utf8"

	"nasa/nalog"
)

var preparedControlFaults [3][len(configErrorKinds) + 3]nalog.EventGate

// WithHints 业务作用：为同次引导固定宿主确认的精确字段提示，同时保留所有不可解除的子树保护。
// 参数说明：
// - ctx：提示合并前后与交付前的取消和期限。
// - hints：追加或替换的受信字段提示，调用期间保持稳定；规范后重复路径拒绝。
// 返回：独立准备句柄，合并后的提示仍受4096项及2MiB预算限制；原句柄、来源权限与保护集合不变。
func (p *PreparedFileConfig) WithHints(ctx context.Context, hints map[string]ValueHint) (result *PreparedFileConfig, err error) {
	defer func() {
		observePreparedControl(2, result != nil && err == nil, err)
	}()
	if ctx == nil || p == nil || p.loader == nil || p.bootstrap == nil || p.base == nil || p.files == nil || p.preparedResolver() == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	additional, err := freezeHints(hints)
	if err != nil {
		return nil, err
	}
	base := p.preparedResolver()
	merged := make(map[string]ValueHint, len(base.hints))
	for path, hint := range base.hints {
		merged[path] = hint
	}
	for path, hint := range additional {
		merged[path] = hint
	}
	frozen, err := freezeHints(merged)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 提示只改变可解释字段的策略；既有保护共享不可变集合，不能因ResolveHint或更具体提示而被撤销。
	resolver := &Resolver{
		environment: base.environment,
		options:     base.options,
		hints:       frozen,
		protected:   base.protected,
		id:          configSequence.Add(1),
	}
	return &PreparedFileConfig{
		loader:    p.loader,
		base:      p.base,
		bootstrap: p.bootstrap,
		imports:   p.imports,
		files:     p.files,
		resolver:  resolver,
	}, nil
}

// Children 业务作用：在不求值子树或读取外部来源的条件下枚举引导对象，让宿主先判定组件启用策略。
// 参数说明：
// - ctx：路径定位、逐项名称复制及交付前的取消与期限。
// - path：引导树中的确切对象路径，空串表示根，采用现有严格字段和数组路径语法。
// 返回：按字节排序的独立直接键名及是否存在；缺失为false，已存在但非对象拒绝，最多4096项且名称原文合计2MiB。
func (p *PreparedFileConfig) Children(ctx context.Context, path string) (result []string, found bool, err error) {
	completed := false
	defer func() {
		observePreparedControl(0, completed, err)
	}()
	if ctx == nil || p == nil || p.loader == nil || p.bootstrap == nil || p.bootstrap.tree == nil {
		return nil, false, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	canonical, err := preparedControlPath(path)
	if err != nil {
		return nil, false, err
	}
	value, exists, err := lookupResolvedNode(ctx, p.bootstrap.tree, canonical)
	if err != nil {
		return nil, false, err
	}
	var names []string
	if exists {
		mapping, ok := value.(map[string]any)
		if !ok {
			return nil, false, &ConfigError{kind: Binding}
		}
		if len(mapping) > MaxSelectionPaths {
			return nil, false, &ConfigError{kind: Limit}
		}
		names = make([]string, 0, len(mapping))
		bytes := 0
		for name := range mapping {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			if len(name) > MaxSelectionPathBytes-bytes {
				return nil, false, &ConfigError{kind: Limit}
			}
			bytes += len(name)
			names = append(names, strings.Clone(name))
		}
		sort.Strings(names)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	completed = true
	return names, exists, nil
}

// Protect 业务作用：为同一次引导追加不可由子字段提示解除的子树保护，避免停用组件消费表达式或类型转换。
// 参数说明：
// - ctx：路径冻结、保护集合合并和交付前的取消与期限。
// - paths：追加保护的确切字段或数组路径，空路径保护整树；允许缺失路径，重复规范路径按一个保护根保留。
// 返回：独立准备句柄，原句柄不变；Select、SelectPresent和Finish共享新增保护及原来源证据，不增加环境、文件或导入权限。
func (p *PreparedFileConfig) Protect(ctx context.Context, paths []string) (result *PreparedFileConfig, err error) {
	defer func() {
		observePreparedControl(1, result != nil && err == nil, err)
	}()
	if ctx == nil || p == nil || p.loader == nil || p.bootstrap == nil || p.base == nil || p.files == nil || p.preparedResolver() == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(paths) > MaxSelectionPaths {
		return nil, &ConfigError{kind: Limit}
	}
	base := p.preparedResolver()
	protected := make(map[string]struct{}, len(base.protected))
	bytes := 0
	for path := range base.protected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		protected[path] = struct{}{}
		bytes += len(path)
	}
	inputBytes := 0
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(path) > MaxSelectionPathBytes-inputBytes {
			return nil, &ConfigError{kind: Limit}
		}
		inputBytes += len(path)
		canonical, err := preparedControlPath(path)
		if err != nil {
			return nil, err
		}
		if _, exists := protected[canonical]; exists {
			continue
		}
		if len(protected) == MaxSelectionPaths || len(canonical) > MaxSelectionPathBytes-bytes {
			return nil, &ConfigError{kind: Limit}
		}
		bytes += len(canonical)
		protected[strings.Clone(canonical)] = struct{}{}
	}
	// 新求值器只收紧解释权限，共享不可变环境与提示；原求值器和同次文件证据都不被改写。
	resolver := &Resolver{
		environment: base.environment,
		options:     base.options,
		hints:       base.hints,
		protected:   protected,
		id:          configSequence.Add(1),
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &PreparedFileConfig{
		loader:    p.loader,
		base:      p.base,
		bootstrap: p.bootstrap,
		imports:   p.imports,
		files:     p.files,
		resolver:  resolver,
	}, nil
}

// preparedResolver 业务作用：让同一准备句柄的选择与完整装配使用一致的收紧策略。
// 参数说明: 无。
// 返回：有派生保护时采用该求值器，否则保留加载器原策略；调用方先验证准备句柄及loader。
func (p *PreparedFileConfig) preparedResolver() *Resolver {
	if p.resolver != nil {
		return p.resolver
	}
	return p.loader.resolver
}

// preparedControlPath 业务作用：在原始结构定位或保护合并前统一验证完整路径，不因缺失前缀跳过语法门禁。
// 参数说明：
// - path：最多4096字节UTF-8的原始控制路径，空串表示根。
// 返回：现有严格语法的规范路径；非法编码、长度或路径均在任何子树访问前拒绝。
func preparedControlPath(path string) (string, error) {
	if len(path) > 4096 {
		return "", &ConfigError{kind: Expression}
	}
	if !utf8.ValidString(path) {
		return "", &ConfigError{kind: Encoding}
	}
	if path == "" {
		return "", nil
	}
	return parsePath(path)
}

// protects 业务作用：沿真实结构祖先匹配只可追加的保护根，避免相似名字的兄弟节点被误判。
// 参数说明：
// - path：已冻结树内的规范节点路径。
// 返回：当前节点或任一祖先被保护时为true，子字段类型提示不提供解除资格。
func (r *Resolver) protects(path string) bool {
	if len(r.protected) == 0 {
		return false
	}
	for {
		if _, exists := r.protected[path]; exists {
			return true
		}
		if path == "" {
			return false
		}
		index := strings.LastIndexAny(path, ".[")
		if index < 0 {
			path = ""
		} else {
			path = path[:index]
		}
	}
}

// observePreparedControl 业务作用：记录引导结构枚举与保护准备的有限结果，不向日志暴露路径或子树名称。
// 参数说明：
// - stage：零为原始子项枚举，一为追加保护，二为合并字段提示。
// - success：完整操作已成功，不表示来源复验或业务安装已完成。
// - err：正常失败或context身份；未完成且nil表示异常退出。
// 返回：按naml固定分类输出拒绝、抑制和恢复事件，全部I/O由原调用在锁外承担。
func observePreparedControl(stage int, success bool, err error) {
	operation := [3]string{"prepared_children", "prepared_protect", "prepared_hints"}[stage]
	gates := &preparedControlFaults[stage]
	if !success {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := gates[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration preparation rejected", "operation", operation+"_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range gates {
		if decision := gates[index].Recovery(); decision.Emit {
			configLogger.Info("configuration preparation recovered", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration preparation completed", "operation", operation+"_complete")
}
