package naml

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"nasa/nalog"
)

var lookupFaults [len(configErrorKinds) + 3]nalog.EventGate

// Lookup 业务作用：只从已经完整求值的不可变结果读取指定节点，供宿主按组件准备配置而不重求值其它字段。
// 参数说明：
// - ctx：路径遍历、逐节点复制及交付前的取消和期限。
// - path：a.b[0]形式的确切路径，空串表示根，最多4096字节和128段，沿用配置引用语法。
// 返回：独立节点副本及是否存在，显式null为nil和true，缺失为nil和false；错误无部分值，不读取环境或来源。
func (r *Resolution) Lookup(ctx context.Context, path string) (value any, exists bool, err error) {
	completed := false
	defer func() {
		observeLookup(completed, err)
	}()
	if ctx == nil || r == nil || r.tree == nil {
		return nil, false, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if len(path) > 4096 {
		return nil, false, &ConfigError{kind: Expression}
	}
	if !utf8.ValidString(path) {
		return nil, false, &ConfigError{kind: Encoding}
	}
	canonical := ""
	if path != "" {
		canonical, err = parsePath(path)
		if err != nil {
			return nil, false, err
		}
	}
	// 必须先校验完整路径，不能因前段缺失而忽略后段的非法输入。
	node, found, err := lookupResolvedNode(ctx, r.tree, canonical)
	if err != nil {
		return nil, false, err
	}
	if found {
		value, err = copyResolvedValue(ctx, node)
		if err != nil {
			return nil, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	completed = true
	return value, found, nil
}

// lookupResolvedNode 业务作用：按已经规范化的结构路径定位节点，保持对象键和数组下标的身份区别。
// 参数说明：
// - ctx：每个结构段的取消和期限。
// - tree：Resolver或覆盖阶段已经冻结的私有完整树，本函数只定位原生结构。
// - path：经过parsePath校验的规范路径，空串表示根。
// 返回：仅供内部复制使用的节点及是否存在，不创建中间结构，不把缺失转为环境查询。
func lookupResolvedNode(ctx context.Context, tree map[string]any, path string) (any, bool, error) {
	var current any = tree
	position := 0
	for position < len(path) {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		start := position
		for position < len(path) && path[position] != '.' && path[position] != '[' {
			position++
		}
		mapping, ok := current.(map[string]any)
		if !ok {
			return nil, false, nil
		}
		current, ok = mapping[path[start:position]]
		if !ok {
			return nil, false, nil
		}
		for position < len(path) && path[position] == '[' {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			end := position + strings.IndexByte(path[position:], ']')
			index, _ := strconv.Atoi(path[position+1 : end])
			array, ok := current.([]any)
			if !ok || index >= len(array) {
				return nil, false, nil
			}
			current = array[index]
			position = end + 1
		}
		if position < len(path) {
			position++
		}
	}
	return current, true, nil
}

// copyResolvedValue 业务作用：对已验证结果逐节点复制容器，使取消能在子树读取期间停止而不泄漏内部可变引用。
// 参数说明：
// - ctx：每个复制节点的取消和期限。
// - value：完整求值结果的节点，规模和深度已经受该Resolver固定预算限制。
// 返回：独立容器与不可变标量；取消或异常时调用方不交付已复制前缀，不再次执行表达式或类型提示。
func copyResolvedValue(ctx context.Context, value any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch current := value.(type) {
	case map[string]any:
		result := make(map[string]any, len(current))
		for key, child := range current {
			copied, err := copyResolvedValue(ctx, child)
			if err != nil {
				return nil, err
			}
			result[key] = copied
		}
		return result, nil
	case []any:
		result := make([]any, len(current))
		for index, child := range current {
			copied, err := copyResolvedValue(ctx, child)
			if err != nil {
				return nil, err
			}
			result[index] = copied
		}
		return result, nil
	default:
		return current, nil
	}
}

// observeLookup 业务作用：为不可变配置读取保留固定错误与恢复证据，正常命中和缺失不逐次输出日志。
// 参数说明：
// - completed：结构读取及复制是否完整结束，缺失也属于正常完成。
// - err：正常返回错误，未完成且nil表示异常退出。
// 返回：取消INFO、容量/期限WARN、其它失败ERROR；恢复仅表示读取流程有效，不表示请求字段存在或资源已应用。
func observeLookup(completed bool, err error) {
	if !completed {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := lookupFaults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration read rejected", "operation", "lookup_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range lookupFaults {
		if decision := lookupFaults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration read completed after rejection", "operation", "lookup_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}
