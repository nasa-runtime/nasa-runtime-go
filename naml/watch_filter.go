package naml

import (
	"context"
	"io/fs"
	"log/slog"
	"path"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// WatchFilterOptions 固定每批根内事件的规模与关联判断工作量。
type WatchFilterOptions struct {
	// Paths 默认64，限制一批事件携带的路径数。
	Paths int
	// PathBytes 默认64KiB，累计原始事件路径字节；单路径最多4096字节。
	PathBytes int
	// Work 默认8Mi，累计路径比较跨度及文件名匹配状态步。
	Work int
}

// WatchFilter 只关联同一受信根内的规范逻辑路径，不读取文件、不解析别名或安装监听。
// 计划固定，可并发判断独立事件；使用后不可复制。
type WatchFilter struct {
	plan     *WatchPlan
	patterns []*FilePattern
	options  WatchFilterOptions
	id       uint64
	faults   [len(configErrorKinds) + 3]nalog.EventGate
}

type watchFilterState struct {
	ctx    context.Context
	filter *WatchFilter
	work   int
}

var watchFilterConfigFault nalog.EventGate

// NewWatchFilter 业务作用：按完整观察计划冻结事件关联范围，避免只关心已存在文件而遗漏新增或缺失恢复。
// 参数说明：
// - plan：WatchPlanner 交付的完整不可变观察计划。
// - options：单批事件路径和工作容量，各零值采用默认，负值拒绝。
// 返回：纯内存过滤器；不能将其用于其它根、未转换的绝对路径或未经确认的符号链接别名。
func NewWatchFilter(plan *WatchPlan, options WatchFilterOptions) (result *WatchFilter, err error) {
	defer func() {
		if err != nil {
			if decision := watchFilterConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration watch filter options rejected", "operation", "watch_filter_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if plan == nil || len(plan.files) == 0 || plan.report.FileSlots != len(plan.files) || plan.report.Patterns != len(plan.patterns) || options.Paths < 0 || options.PathBytes < 0 || options.Work < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Paths == 0 {
		options.Paths = 64
	}
	if options.PathBytes == 0 {
		options.PathBytes = 64 << 10
	}
	if options.Work == 0 {
		options.Work = 8 << 20
	}
	result = &WatchFilter{
		plan:    plan,
		options: options,
		id:      configSequence.Add(1),
	}
	for _, group := range plan.patterns {
		pattern, err := NewFilePattern(group.path, PatternOptions{Work: options.Work})
		if err != nil {
			return nil, err
		}
		result.patterns = append(result.patterns, pattern)
	}
	if decision := watchFilterConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration watch filter options observed valid", "operation", "watch_filter_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration watch filter prepared", "operation", "watch_filter_prepare", "owner_id", result.id)
	return result, nil
}

// Matches 业务作用：判断事件是否可能改变完整来源观察，路径祖先和新通配命中同样要求重新装配。
// 参数说明：
// - ctx：事件校验、路径比较及文件名匹配边界的取消和期限。
// - paths：同一受信根内以斜杠分段的规范路径，点号表示根；调用期间不得修改。
// 返回：true 表示需要重扫而非来源确定已变；空列表也返回 true。错误必须保守重扫，不能当作不相关事件。
func (f *WatchFilter) Matches(ctx context.Context, paths []string) (matched bool, err error) {
	if f == nil || f.id == 0 {
		return false, &ConfigError{kind: Invalid}
	}
	completed := false
	defer func() {
		f.observeWatchFilter(completed, matched, len(paths), err)
	}()
	if ctx == nil {
		return false, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(paths) > f.options.Paths {
		return false, &ConfigError{kind: Limit}
	}
	total := 0
	// 先校验整批材料，前面命中不能掩盖后续无效路径或事件丢失所需的保守重扫。
	for _, name := range paths {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(name) > 4096 || !mergeCharge(&total, len(name), f.options.PathBytes) {
			return false, &ConfigError{kind: Limit}
		}
		if !utf8.ValidString(name) {
			return false, &ConfigError{kind: Encoding}
		}
		if !fs.ValidPath(name) || strings.Contains(name, "\\") || strings.ContainsFunc(name, unicode.IsControl) {
			return false, &ConfigError{kind: Invalid}
		}
	}
	state := watchFilterState{
		ctx:    ctx,
		filter: f,
	}
	matched = len(paths) == 0
	for _, name := range paths {
		matched, err = state.matches(name)
		if err != nil {
			return false, err
		}
		if matched {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	completed = true
	return matched, nil
}

// take 业务作用：在路径或模式比较前预约全批工作成本，防止多模式各自重新取得完整额度。
// 参数说明：
// - amount：本次比较跨度或状态步数。
// 返回：取消或超额立即拒绝，调用方不得把尚未判断的路径当作无关。
func (s *watchFilterState) take(amount int) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if !mergeCharge(&s.work, amount, s.filter.options.Work) {
		return &ConfigError{kind: Limit}
	}
	return nil
}

// ancestor 业务作用：关联目录自身和祖先的替换或恢复，防止只匹配叶文件而遗漏整棵子目录的变化。
// 参数说明：
// - event：规范根内事件路径。
// - target：固定文件或模式目录。
// 返回：同路径、根事件或按完整目录分段的祖先为 true；字节前缀相似不构成关联。
func (s *watchFilterState) ancestor(event, target string) (bool, error) {
	if err := s.take(min(len(event), len(target)) + 1); err != nil {
		return false, err
	}
	return event == "." || event == target || len(target) > len(event) && target[len(event)] == '/' && strings.HasPrefix(target, event), nil
}

// matches 业务作用：将一个事件与精确槽位、目录祖先和共享文件名语法关联，不使用当前命中集合限制新增。
// 参数说明：
// - name：已通过整批编码和路径检查的逻辑路径。
// 返回：任一来源可能受影响即为 true；累计容量或取消失败返回错误，不读取文件系统。
func (s *watchFilterState) matches(name string) (bool, error) {
	for _, file := range s.filter.plan.files {
		matched, err := s.ancestor(name, file.input.Path)
		if err != nil || matched {
			return matched, err
		}
	}
	directory, filename := path.Dir(name), path.Base(name)
	for _, pattern := range s.filter.patterns {
		matched, err := s.ancestor(name, pattern.directory)
		if err != nil || matched {
			return matched, err
		}
		if err := s.take(min(len(directory), len(pattern.directory)) + 1); err != nil {
			return false, err
		}
		if directory != pattern.directory {
			continue
		}
		// 共享名称匹配实现继承本批已用额度，不能让每个模式重新获得完整工作预算。
		state := patternState{
			ctx:     s.ctx,
			pattern: pattern,
			report:  PatternReport{Work: s.work},
		}
		matched = state.matches(filename)
		s.work = state.report.Work
		if state.err != nil || matched {
			return matched, state.err
		}
	}
	return false, nil
}

// observeWatchFilter 业务作用：将事件关联失败与无关事件分开记录，保留调用完成及异常退出责任。
// 参数说明：
// - completed：仅在整次关联判断完成时为 true。
// - matched：完整判断是否要求重扫。
// - count：输入路径数量，不包含路径材料。
// - err：正常返回错误；未完成且无错误表示异常退出。
// 返回：固定拒绝、恢复和相关事件记录；不相关事件不重复输出完成日志，全部日志在状态锁之外执行。
func (f *WatchFilter) observeWatchFilter(completed, matched bool, count int, err error) {
	if !completed {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := f.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration watch event rejected", "operation", "watch_filter_reject", "owner_id", f.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range f.faults {
		if decision := f.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration watch event observed valid", "operation", "watch_filter_recovered", "owner_id", f.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if matched {
		configLogger.Info("configuration watch event requires rescan", "operation", "watch_filter_match", "owner_id", f.id, "paths", count)
	}
}

// String 业务作用：阻止默认格式化展开事件关联目标与预算。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *WatchFilter) String() string {
	return "naml.WatchFilter{}"
}

// GoString 业务作用：使详细格式化保持观察目标脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *WatchFilter) GoString() string {
	return f.String()
}

// LogValue 业务作用：阻止结构化日志反射事件关联材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (f *WatchFilter) LogValue() slog.Value {
	return slog.StringValue(f.String())
}
