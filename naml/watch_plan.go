package naml

import (
	"context"
	"log/slog"

	"nasa/nalog"
)

// WatchPlanOptions 约束观察材料的条目与路径规模，不配置操作系统监听器。
type WatchPlanOptions struct {
	// Entries 默认4096，累计文件槽位、通配声明和每个命中路径。
	Entries int
	// PathBytes 默认4MiB，累计上述条目的原始路径字节，重复出现仍计费。
	PathBytes int
}

// WatchPlanReport 描述观察需求，不能解释为已经安装的监听资源。
type WatchPlanReport struct {
	Entries       int
	PathBytes     int
	FileSlots     int
	BaselineSlots int
	PresentFiles  int
	Patterns      int
	Matches       int
}

// WatchFile 保留一个固定文件槽位，包括未命中的 profile 候选和可选精确导入。
type WatchFile struct {
	input    FileInput
	evidence *FileEvidence
}

// WatchPattern 保留通配声明及同次目录观察，零命中也不会被省略。
type WatchPattern struct {
	index    int
	path     string
	optional bool
	snapshot *DirectorySnapshot
}

// WatchPlan 是不可变来源观察需求，不持有配置树、根访问句柄或监听器。
type WatchPlan struct {
	files    []WatchFile
	patterns []WatchPattern
	report   WatchPlanReport
}

// WatchPlanner 固定观察材料容量，可并发构造独立计划，使用后不可复制。
type WatchPlanner struct {
	options WatchPlanOptions
	id      uint64
	faults  [len(configErrorKinds) + 3]nalog.EventGate
}

var watchPlanConfigFault nalog.EventGate

// NewWatchPlanner 业务作用：冻结宿主可接收的观察需求规模，避免来源数量直接变成无界监听需求。
// 参数说明：
// - options：条目与路径容量，各零值采用默认，负值拒绝。
// 返回：纯内存规划器，不访问文件、打开监听或启动后台任务。
func NewWatchPlanner(options WatchPlanOptions) (result *WatchPlanner, err error) {
	defer func() {
		if err != nil {
			if decision := watchPlanConfigFault.Failure(); decision.Emit {
				configLogger.Error("configuration watch plan options rejected", "operation", "watch_plan_config", "reason", "invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if options.Entries < 0 || options.PathBytes < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Entries == 0 {
		options.Entries = 4096
	}
	if options.PathBytes == 0 {
		options.PathBytes = 4 << 20
	}
	result = &WatchPlanner{
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := watchPlanConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration watch plan options observed valid", "operation", "watch_plan_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration watch planner prepared", "operation", "watch_plan_prepare", "owner_id", result.id)
	return result, nil
}

// Build 业务作用：保留完整文件和目录观察需求，使新增、删除及缺失恢复不因当前值相同而被忽略。
// 参数说明：
// - ctx：逐条规划与交付边界的取消和期限。
// - candidate：FileImportLoader 交付的不可变完整候选。
// 返回：只含来源事实的完整计划；不读取当前文件系统，不取得监听、加载或应用权限，失败无部分结果。
func (p *WatchPlanner) Build(ctx context.Context, candidate *ImportedFiles) (result *WatchPlan, err error) {
	if p == nil || p.id == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		p.observeWatchPlan(result, err)
	}()
	if ctx == nil || candidate == nil || candidate.owner == 0 || candidate.files == nil || candidate.files.document == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if candidate.baseCount <= 0 || candidate.baseCount > len(candidate.plan) || len(candidate.plan) != len(candidate.files.observations) || len(candidate.groups) != len(candidate.directories) {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 文件槽位即使全部缺失也占用内存，先按最小条目成本裁决再分配容器。
	if len(candidate.plan) > p.options.Entries {
		return nil, &ConfigError{kind: Limit}
	}
	next := &WatchPlan{
		files:  make([]WatchFile, 0, len(candidate.plan)),
		report: WatchPlanReport{BaselineSlots: candidate.baseCount},
	}
	for index, input := range candidate.plan {
		if err := p.charge(ctx, &next.report, input.Path); err != nil {
			return nil, err
		}
		evidence := candidate.files.observations[index]
		if evidence != nil {
			if evidence.path != input.Path {
				return nil, &ConfigError{kind: Invalid}
			}
			next.report.PresentFiles++
		}
		next.files = append(next.files, WatchFile{
			input:    input,
			evidence: evidence,
		})
	}
	for index, group := range candidate.groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if group.glob != (candidate.directories[index] != nil) {
			return nil, &ConfigError{kind: Invalid}
		}
		if !group.glob {
			continue
		}
		if err := p.charge(ctx, &next.report, group.path); err != nil {
			return nil, err
		}
		snapshot := candidate.directories[index]
		if snapshot.expansion == nil {
			return nil, &ConfigError{kind: Invalid}
		}
		for _, name := range snapshot.expansion.paths {
			if err := p.charge(ctx, &next.report, name); err != nil {
				return nil, err
			}
			next.report.Matches++
		}
		// 零命中或缺失目录仍保留声明，否则后续新命中无法唤醒完整装配。
		next.patterns = append(next.patterns, WatchPattern{
			index:    index,
			path:     group.path,
			optional: group.optional,
			snapshot: snapshot,
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	next.report.FileSlots = len(next.files)
	next.report.Patterns = len(next.patterns)
	return next, nil
}

// charge 业务作用：在保留每份观察路径前计费，不以路径重复或当前缺失规避规划上限。
// 参数说明：
// - ctx：当前条目边界的取消与期限。
// - report：仅本次构造持有的累计成本。
// - name：既有不可变观察中的路径。
// 返回：条目和路径字节均容纳才成功；失败后本轮候选必须丢弃。
func (p *WatchPlanner) charge(ctx context.Context, report *WatchPlanReport, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !mergeCharge(&report.Entries, 1, p.options.Entries) || !mergeCharge(&report.PathBytes, len(name), p.options.PathBytes) {
		return &ConfigError{kind: Limit}
	}
	return nil
}

// observeWatchPlan 业务作用：区分观察需求构造与实际监听安装，只记录有限规划终态。
// 参数说明：
// - result：完整计划，nil 表示没有可交付需求。
// - err：正常返回错误；无结果且无错误表示异常退出。
// 返回：固定拒绝、恢复和完成事件，不输出路径或来源证据，日志返回前调用责任继续保留。
func (p *WatchPlanner) observeWatchPlan(result *WatchPlan, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := p.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration watch plan rejected", "operation", "watch_plan_reject", "owner_id", p.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range p.faults {
		if decision := p.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration watch plan observed valid", "operation", "watch_plan_recovered", "owner_id", p.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration watch plan completed", "operation", "watch_plan_complete", "owner_id", p.id, "entries", result.report.Entries, "path_bytes", result.report.PathBytes, "file_slots", result.report.FileSlots, "patterns", result.report.Patterns)
}
