package napp

import (
	"context"

	"nasa/naml"
)

// sameConfigImports 业务作用：比较冻结的有序声明，保证新候选不改变来源选择规则或缺失策略。
// 参数说明：
// - ctx：逐声明比较的取消和期限。
// - previous：启动时已经由 naml 验证的声明。
// - current：本次引导产生的声明；规模和路径均已受固定 loader 限额约束。
// 返回：数量、位置及全部声明属性相同时为 true；不打开文件或访问远端。
func sameConfigImports(ctx context.Context, previous, current []naml.ImportEntry) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(previous) != len(current) {
		return false, nil
	}
	for index, left := range previous {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		right := current[index]
		if left.Kind() != right.Kind() || left.Optional() != right.Optional() || left.Format() != right.Format() {
			return false, nil
		}
		if left.Pattern().Path() != right.Pattern().Path() {
			return false, nil
		}
		leftID, leftGroup, leftExtension := left.Remote()
		rightID, rightGroup, rightExtension := right.Remote()
		if leftID != rightID || leftGroup != rightGroup || leftExtension != rightExtension {
			return false, nil
		}
	}
	return true, nil
}

// sameConfigAuthority 业务作用：按已求值控制树的类型和值核对启动权威，避免对环境字面量再次执行表达式。
// 参数说明：
// - ctx：每个节点及映射查找前的取消和期限。
// - previous：启动选择结果的私有副本。
// - current：本次选择结果的私有副本；两棵树的节点、深度和文本已经受同一 naml 预算约束。
// 返回：完整结构及值相同为 true；缺失与 null、整数与浮点不同，非负有符号/无符号整数可等值，浮点正负零等值。
func sameConfigAuthority(ctx context.Context, previous, current any) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	switch left := previous.(type) {
	case map[string]any:
		right, ok := current.(map[string]any)
		if !ok || len(left) != len(right) {
			return false, nil
		}
		for key, value := range left {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			other, exists := right[key]
			if !exists {
				return false, nil
			}
			equal, err := sameConfigAuthority(ctx, value, other)
			if err != nil || !equal {
				return false, err
			}
		}
		return true, nil
	case []any:
		right, ok := current.([]any)
		if !ok || len(left) != len(right) {
			return false, nil
		}
		for index, value := range left {
			equal, err := sameConfigAuthority(ctx, value, right[index])
			if err != nil || !equal {
				return false, err
			}
		}
		return true, nil
	case nil:
		return current == nil, nil
	case string:
		right, ok := current.(string)
		return ok && left == right, nil
	case bool:
		right, ok := current.(bool)
		return ok && left == right, nil
	case int64:
		switch right := current.(type) {
		case int64:
			return left == right, nil
		case uint64:
			return left >= 0 && uint64(left) == right, nil
		}
	case uint64:
		switch right := current.(type) {
		case uint64:
			return left == right, nil
		case int64:
			return right >= 0 && left == uint64(right), nil
		}
	case float64:
		right, ok := current.(float64)
		return ok && left == right, nil
	}
	return false, nil
}
