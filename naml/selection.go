package naml

import (
	"context"
	"fmt"
	"log/slog"
	"unicode/utf8"
)

const MaxSelectionPaths = 4096
const MaxSelectionPathBytes = 2 << 20

// Selection 只保留显式请求的完整字段结果，不表示其它业务配置已经完成求值。
type Selection struct {
	values       map[string]any
	dependencies map[string]map[string]struct{}
	environment  map[string]map[string]struct{}
	report       Report
}

// ResolveSelected 业务作用：仅求值引导字段及其实际依赖，不提前执行未请求业务字段的表达式。
// 参数说明：
// - ctx：结构冻结、路径准备和实际求值边界的取消与期限。
// - tree：完整映射输入，全部结构仍受预算校验，调用期间不得并发修改。
// - paths：请求的配置路径；空列表不求值字段，空路径显式请求整个根。
// 返回：仅含请求路径的独立结果；任一请求失败不返回已完成前缀，不读取文件或发布配置。
func (r *Resolver) ResolveSelected(ctx context.Context, tree map[string]any, paths []string) (*Selection, error) {
	return r.selectValues(ctx, tree, paths, nil, false)
}

// ResolveSelectedOverlaid 业务作用：按需取得覆盖后的引导字段，同时保留环境子树的字面量身份。
// 参数说明：
// - ctx：本次结构冻结与求值取消和期限。
// - document：已经完成环境覆盖的不可变候选。
// - paths：有限的请求路径，重复路径仍按实际求值访问计费。
// 返回：完整选择结果；不把未请求部分冒充完整候选，nil 文档拒绝。
func (r *Resolver) ResolveSelectedOverlaid(ctx context.Context, document *OverlaidDocument, paths []string) (*Selection, error) {
	if document == nil {
		return r.selectValues(ctx, nil, paths, nil, false)
	}
	return r.selectValues(ctx, document.tree, paths, document.origins, false)
}

// selectValues 业务作用：在固定请求容量与整树结构门禁内共享选择性求值流程。
// 参数说明：
// - ctx：本次调用的取消与期限。
// - tree：完整输入映射，选择性求值不会放宽其类型和结构约束。
// - paths：按声明顺序求值的路径列表，最多4096项和2MiB原文。
// - literals：环境覆盖根记录，禁止其后代字符串重新执行表达式。
// - allowMissing：只跳过本身不存在的请求路径；已存在字段的缺失依赖仍拒绝。
// 返回：全部实际选择成功才交付结果；原始路径保密，不存在的请求不回退同名环境，也不生成 null 占位。
func (r *Resolver) selectValues(ctx context.Context, tree map[string]any, paths []string, literals map[string]string, allowMissing bool) (result *Selection, err error) {
	if r == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		r.observeSelection(result, err)
	}()
	if ctx == nil || tree == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(paths) > MaxSelectionPaths {
		return nil, &ConfigError{kind: Limit}
	}
	canonical := make([]string, len(paths))
	bytes := 0
	for index, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(path) > MaxSelectionPathBytes-bytes {
			return nil, &ConfigError{kind: Limit}
		}
		bytes += len(path)
		if !utf8.ValidString(path) {
			return nil, &ConfigError{kind: Encoding}
		}
		if path != "" {
			canonical[index], err = parsePath(path)
			if err != nil {
				return nil, err
			}
		}
	}
	// 即使没有请求字段，也必须冻结并校验整棵输入，不能用空选择绕过结构或容量限制。
	state, err := r.prepare(ctx, tree, literals)
	if err != nil {
		return nil, err
	}
	values := make(map[string]any, len(canonical))
	for _, path := range canonical {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// 选择入口只指向已有配置节点；环境回退必须由该节点的显式表达式授予。
		if _, exists := state.nodes[path]; !exists {
			if allowMissing {
				continue
			}
			return nil, &ConfigError{
				kind: Unresolved,
				path: path,
			}
		}
		value, err := state.node(path)
		if err != nil {
			return nil, err
		}
		values[path] = value
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &Selection{
		values:       values,
		dependencies: state.dependencies,
		environment:  state.environment,
		report:       state.report,
	}, nil
}

// Values 业务作用：交付请求路径的独立结果容器，不暴露未请求字段作为完整配置。
// 参数说明: 无。
// 返回：规范化路径到结果值的副本；根路径为空，重复路径合并为一个键，字段与值可能敏感。
func (s *Selection) Values() map[string]any {
	return copyValue(s.values).(map[string]any)
}

// Report 业务作用：区分整树输入成本与实际选择求值消耗。
// 参数说明: 无。
// 返回：独立统计，Nodes/TextBytes/PathBytes 包含完整输入，其余项目仅计真实求值。
func (s *Selection) Report() Report {
	return s.report
}

// Dependencies 业务作用：解释请求字段及其传递依赖实际访问的配置关系。
// 参数说明: 无。
// 返回：独立且排序的依赖表，不包含未采用的默认分支或未访问字段。
func (s *Selection) Dependencies() map[string][]string {
	return copyAccesses(s.dependencies)
}

// EnvironmentAccesses 业务作用：解释选择求值期间实际命中的环境名称。
// 参数说明: 无。
// 返回：独立且排序的访问表，不包含原值、未命中候选或未访问字段。
func (s *Selection) EnvironmentAccesses() map[string][]string {
	return copyAccesses(s.environment)
}

// String 业务作用：阻止普通格式化泄漏选择路径和业务值。
// 参数说明: 无。
// 返回：仅结果数量和访问次数。
func (s Selection) String() string {
	return fmt.Sprintf("naml.Selection{paths:%d,visits:%d}", len(s.values), s.report.Visits)
}

// GoString 业务作用：让详细格式化遵守同一字段材料保护。
// 参数说明: 无。
// 返回：仅规模描述。
func (s Selection) GoString() string {
	return s.String()
}

// LogValue 业务作用：让结构化日志只观察选择规模。
// 参数说明: 无。
// 返回：不含路径或值的属性组。
func (s Selection) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("paths", len(s.values)), slog.Int("visits", s.report.Visits))
}

// observeSelection 业务作用：独立观察选择性求值完成、拒绝和恢复，不将部分字段成功当作全树健康。
// 参数说明：
// - result：全部请求成功的结果，失败或异常退出时为空。
// - err：正常返回的错误，原始 panic/Goexit 不被转换。
// 返回：完成及取消 INFO、容量/期限 WARN、其它失败 ERROR，所有输出在控制锁之外完成。
func (r *Resolver) observeSelection(result *Selection, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "selection_exited", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := r.selections[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration selection rejected", "owner_id", r.id, "operation", "selection_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range r.selections {
		if decision := r.selections[index].Recovery(); decision.Emit {
			configLogger.Info("configuration selection observed valid", "owner_id", r.id, "operation", "selection_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration fields resolved", "owner_id", r.id, "operation", "selection_complete", "paths", len(result.values), "visits", result.report.Visits)
}
