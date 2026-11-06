package naml

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"nasa/nalog"
)

const (
	// Redacted 是显式脱敏位置的固定字符串，不包含原始类型、长度或摘要。
	Redacted = "<redacted>"
	// MaxRedactionPaths 限制一次投影的路径声明数量，重复声明也占输入额度。
	MaxRedactionPaths = 8192
	// MaxRedactionPathBytes 限制一次投影的全部路径原文UTF-8字节，重复声明累计计费。
	MaxRedactionPathBytes = 1 << 20
)

var redactionFaults [len(configErrorKinds) + 3]nalog.EventGate

// Redact 业务作用：从已完成求值的树构造独立脱敏投影，供普通配置读取者使用而不再次执行表达式。
// 参数说明：
// - ctx：声明校验、逐节点复制、逐路径替换及交付边界的取消与期限。
// - paths：最多8192条确切配置路径，合计最多1MiB；每条沿Lookup的4096字节/128段语法，不能为根路径，调用期间保持列表稳定。
// 返回：现存目标节点被固定Redacted字符串替换的完整结果，缺失保持缺失，重复或重叠声明允许；失败不修改原候选或交付部分投影。
func (r *Resolution) Redact(ctx context.Context, paths []string) (result *Resolution, err error) {
	normal := false
	defer func() {
		observeRedaction(normal && err == nil && result != nil, err, len(paths))
	}()
	if ctx == nil || r == nil || r.tree == nil {
		normal = true
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	rules, err := freezeRedactionPaths(ctx, paths)
	if err != nil {
		normal = true
		return nil, err
	}
	value, err := copyResolvedValue(ctx, r.tree)
	if err != nil {
		normal = true
		return nil, err
	}
	tree := value.(map[string]any)
	for _, path := range rules {
		if err := redactResolvedNode(ctx, tree, path); err != nil {
			normal = true
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		normal = true
		return nil, err
	}
	// 投影不取得新的来源或求值事实；保留原依赖与消耗记录，正文只采用完整替换后的独立树。
	result = &Resolution{
		tree:         tree,
		dependencies: r.dependencies,
		environment:  r.environment,
		report:       r.report,
	}
	normal = true
	return result, nil
}

// freezeRedactionPaths 业务作用：在复制配置正文之前完整校验并规范化脱敏声明，避免前段缺失掩盖非法后缀。
// 参数说明：
// - ctx：逐声明检查的取消与期限。
// - paths：宿主声明的完整路径列表，重复项仍占原文字节和条目预算。
// 返回：按首次出现顺序去重的规范路径；根路径、非法语法或超额整批拒绝，不执行替换。
func freezeRedactionPaths(ctx context.Context, paths []string) ([]string, error) {
	if len(paths) > MaxRedactionPaths {
		return nil, &ConfigError{kind: Limit}
	}
	total := 0
	for _, path := range paths {
		if len(path) > MaxRedactionPathBytes-total {
			return nil, &ConfigError{kind: Limit}
		}
		total += len(path)
	}
	seen := make(map[string]struct{}, len(paths))
	rules := make([]string, 0, len(paths))
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if path == "" {
			// Resolution的根必须保持映射身份，不能把整棵配置改成一个字符串并仍冒充完整配置。
			return nil, &ConfigError{kind: Denied}
		}
		if len(path) > 4096 {
			return nil, &ConfigError{kind: Expression}
		}
		if !utf8.ValidString(path) {
			return nil, &ConfigError{kind: Encoding}
		}
		canonical, err := parsePath(path)
		if err != nil {
			return nil, err
		}
		if _, exists := seen[canonical]; !exists {
			canonical = strings.Clone(canonical)
			seen[canonical] = struct{}{}
			rules = append(rules, canonical)
		}
	}
	return rules, nil
}

// redactResolvedNode 业务作用：只替换独立投影中已经存在的确切节点，缺失或父节点被遮蔽时不创建新结构。
// 参数说明：
// - ctx：路径定位前及每段遍历的取消与期限。
// - tree：本次投影独占的已求值树副本。
// - path：非空、已规范化并校验的对象或数组节点路径。
// 返回：目标存在时替换为固定标记，缺失不变；取消返回错误，外层丢弃整个投影。
func redactResolvedNode(ctx context.Context, tree map[string]any, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent, key, index := "", path, -1
	if path[len(path)-1] == ']' {
		open := strings.LastIndexByte(path, '[')
		parent = path[:open]
		index, _ = strconv.Atoi(path[open+1 : len(path)-1])
	} else if dot := strings.LastIndexByte(path, '.'); dot >= 0 {
		parent, key = path[:dot], path[dot+1:]
	}
	node, found, err := lookupResolvedNode(ctx, tree, parent)
	if err != nil || !found {
		return err
	}
	if index >= 0 {
		if array, ok := node.([]any); ok && index < len(array) {
			array[index] = Redacted
		}
		return nil
	}
	if mapping, ok := node.(map[string]any); ok {
		if _, exists := mapping[key]; exists {
			mapping[key] = Redacted
		}
	}
	return nil
}

// observeRedaction 业务作用：观察完整脱敏投影的拒绝、恢复与完成，日志不展开路径、原值或摘要。
// 参数说明：
// - success：是否已经完成整个独立投影。
// - err：正常失败，未完成且nil时表示异常退出。
// - paths：本次输入的声明数量，仅作为非敏感规模。
// 返回：成功与取消INFO、容量与期限WARN、其它拒绝ERROR；同步日志仍属于原调用责任。
func observeRedaction(success bool, err error, paths int) {
	if !success {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := redactionFaults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration redaction rejected", "operation", "redact_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range redactionFaults {
		if decision := redactionFaults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration redaction observed valid", "operation", "redact_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration redaction completed", "operation", "redact_complete", "paths", paths)
}
