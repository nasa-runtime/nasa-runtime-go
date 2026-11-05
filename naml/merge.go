package naml

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// MergeOptions 固定一轮合并的累计输入预算，各零值使用默认值，负值拒绝。
// 计费来自已完成文档，不限制宿主此前的读取、解析和持有成本。
type MergeOptions struct {
	// Sources 默认128，同一文档出现多次分别计费。
	Sources int
	// SourceBytes 默认32MiB，包含每份原文的 BOM 和空白。
	SourceBytes int
	// ReadCalls 默认65536，累计各文档实际 Reader 调用次数，直接字节解码为零。
	ReadCalls int
	// Nodes 默认100000，包含每份输入的根及被覆盖的节点。
	Nodes int
	// TextBytes 默认32MiB，沿用解码报告的原始数字、键、值和锚点名称成本。
	TextBytes int
	// PathBytes 默认32MiB，累计输入路径字节，不因覆盖退还。
	PathBytes int
	// SyntaxNodes 默认100000，累计 YAML 语法回调和 TOML 预检单元，JSON 不消耗此项。
	SyntaxNodes int
	// NameBytes 默认512KiB，来源名称还受单项4096字节限制。
	NameBytes int
}

// DocumentSource 是宿主明确排序的已解析文档；名称仅作记录，不授予读取权限。
type DocumentSource struct {
	Name     string
	Document *ParsedDocument
}

// SourceRecord 按本轮出现顺序区分来源，重复名称和相同正文仍是不同的记录。
type SourceRecord struct {
	ID          int
	SourceBytes int
	name        string
	digest      [32]byte
}

// MergeReport 记录本轮完整输入成本及最终树规模，不包含来源名、字段或摘要。
type MergeReport struct {
	Sources        int
	SourceBytes    int
	SourceReads    int
	InputNodes     int
	InputTextBytes int
	InputPathBytes int
	SyntaxNodes    int
	NameBytes      int
	ResultNodes    int
	OriginEntries  int
}

// MergedDocument 是未求值的独立候选，来源和覆盖历史不会随下一轮合并改变。
type MergedDocument struct {
	tree    map[string]any
	sources []SourceRecord
	origins map[string][]int
	report  MergeReport
}

// Merger 不持有业务配置或上一轮候选，可并发使用，使用后不可复制。
type Merger struct {
	options MergeOptions
	id      uint64
	faults  [len(configErrorKinds) + 3]nalog.EventGate
}

var mergerConfigFault nalog.EventGate

// NewMerger 业务作用：在合并来源前冻结跨文档容量，不由配置正文提高装配权限。
// 参数说明：
// - options：累计输入限额，各零值采用独立默认。
// 返回：独立合并器；负限额拒绝，不读取来源或发布运行态。
func NewMerger(options MergeOptions) (*Merger, error) {
	if options.Sources < 0 || options.SourceBytes < 0 || options.ReadCalls < 0 || options.Nodes < 0 || options.TextBytes < 0 || options.PathBytes < 0 || options.SyntaxNodes < 0 || options.NameBytes < 0 {
		if decision := mergerConfigFault.Failure(); decision.Emit {
			configLogger.Error("configuration merger rejected", "operation", "merger_config", "reason", "invalid_limits", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Sources == 0 {
		options.Sources = 128
	}
	if options.SourceBytes == 0 {
		options.SourceBytes = 32 << 20
	}
	if options.ReadCalls == 0 {
		options.ReadCalls = 65536
	}
	if options.Nodes == 0 {
		options.Nodes = 100000
	}
	if options.TextBytes == 0 {
		options.TextBytes = 32 << 20
	}
	if options.PathBytes == 0 {
		options.PathBytes = 32 << 20
	}
	if options.SyntaxNodes == 0 {
		options.SyntaxNodes = 100000
	}
	if options.NameBytes == 0 {
		options.NameBytes = 512 << 10
	}
	result := &Merger{
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := mergerConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration merger observed valid", "owner_id", result.id, "operation", "merger_config", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration merger prepared", "owner_id", result.id, "operation", "merger_prepare")
	return result, nil
}

// Merge 业务作用：从空基线按声明顺序叠加完整文档，保留仍有效字段的覆盖来源。
// 参数说明：
// - ctx：预检、逐节点合并及结果组装边界的取消和期限。
// - sources：至少一份已解析文档，顺序即优先级；调用期间不得修改切片及其元素。
// 返回：完整独立候选或脱敏错误；不求值表达式、不读取文件，不返回部分结果或保留上轮字段。
func (m *Merger) Merge(ctx context.Context, sources []DocumentSource) (result *MergedDocument, err error) {
	if m == nil || m.options.Sources <= 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		m.observe(result, err)
	}()
	if ctx == nil || len(sources) == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(sources) > m.options.Sources {
		return nil, &ConfigError{kind: Limit}
	}
	// 全批报告先通过累计门禁，再分配私有候选；后层覆盖不能掩盖此前消耗。
	report, err := m.preflight(ctx, sources)
	if err != nil {
		return nil, err
	}
	var root *mergeNode
	records := make([]SourceRecord, len(sources))
	for index, source := range sources {
		root, err = mergeValue(ctx, root, source.Document.tree, index)
		if err != nil {
			return nil, err
		}
		records[index] = SourceRecord{
			ID:          index,
			SourceBytes: source.Document.report.SourceBytes,
			name:        strings.Clone(source.Name),
			digest:      source.Document.digest,
		}
	}
	origins := make(map[string][]int)
	tree, err := root.collect(ctx, "", origins, &report)
	if err != nil {
		return nil, err
	}
	// 组装结束再复验取消，尚未交付的候选不能在失去调用资格后作为成功结果发布。
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &MergedDocument{
		tree:    tree.(map[string]any),
		sources: records,
		origins: origins,
		report:  report,
	}, nil
}

// preflight 业务作用：使用不可变解码报告累计所有已解析成本，并在复制前检查来源名称。
// 参数说明：
// - ctx：逐来源检查的取消和期限。
// - sources：已通过数量门禁的有序输入。
// 返回：完整累计报告；缺失文档、无效名称或任何总量超限拒绝整批。
func (m *Merger) preflight(ctx context.Context, sources []DocumentSource) (MergeReport, error) {
	report := MergeReport{Sources: len(sources)}
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return MergeReport{}, err
		}
		if source.Document == nil || source.Document.tree == nil || source.Document.report.Nodes <= 0 || source.Name == "" {
			return MergeReport{}, &ConfigError{kind: Invalid}
		}
		if err := checkSourceName(source.Name, &report.NameBytes, m.options.NameBytes); err != nil {
			return MergeReport{}, err
		}
		if !chargeDocument(&report, source.Document.report, m.options) {
			return MergeReport{}, &ConfigError{kind: Limit}
		}
	}
	return report, nil
}

// checkSourceName 业务作用：在读取或保存来源之前约束记录名称，名称本身不授予访问权。
// 参数说明：
// - name：宿主提供的确切来源名称。
// - total：本轮名称累计字节。
// - limit：已冻结的名称总量。
// 返回：非空、无控制字符且在预算内的 UTF-8 名称通过；错误不输出原名。
func checkSourceName(name string, total *int, limit int) error {
	if name == "" {
		return &ConfigError{kind: Invalid}
	}
	if len(name) > 4096 || !mergeCharge(total, len(name), limit) {
		return &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(name) {
		return &ConfigError{kind: Encoding}
	}
	if strings.ContainsFunc(name, unicode.IsControl) {
		return &ConfigError{kind: Invalid}
	}
	return nil
}

// chargeDocument 业务作用：累计完整文档的实际成本，让预解析合并与有序来源装配遵守同一总限额。
// 参数说明：
// - report：本轮私有累计报告，失败后必须整体放弃。
// - input：不可变文档报告，包含真实读取次数与原始解析成本。
// - options：宿主冻结的总容量。
// 返回：所有成本均在范围内为 true；任何项失败后不允许继续装配。
func chargeDocument(report *MergeReport, input DocumentReport, options MergeOptions) bool {
	return mergeCharge(&report.SourceBytes, input.SourceBytes, options.SourceBytes) &&
		mergeCharge(&report.SourceReads, input.SourceReads, options.ReadCalls) &&
		mergeCharge(&report.InputNodes, input.Nodes, options.Nodes) &&
		mergeCharge(&report.InputTextBytes, input.TextBytes, options.TextBytes) &&
		mergeCharge(&report.InputPathBytes, input.PathBytes, options.PathBytes) &&
		mergeCharge(&report.SyntaxNodes, input.SyntaxNodes, options.SyntaxNodes)
}

// mergeCharge 业务作用：累计实际输入成本，避免整数溢出把超额材料变成可接受值。
// 参数说明：
// - total：当前累计消耗。
// - amount：本次新增的非负成本。
// - limit：已冻结的正上限。
// 返回：容量内计入并返回 true；否则不改该项累计值。
func mergeCharge(total *int, amount, limit int) bool {
	if amount < 0 || amount > limit-*total {
		return false
	}
	*total += amount
	return true
}

type mergeNode struct {
	scalar  any
	object  map[string]*mergeNode
	array   []*mergeNode
	sources []int
}

// mergeValue 业务作用：深合并映射，其余节点整体替换，并同步丢弃失效子树的来源历史。
// 参数说明：
// - ctx：逐节点复验的取消与期限。
// - target：当前私有节点，首次出现时为 nil。
// - value：已通过解析与整批预算的不可变输入节点。
// - source：本轮确切来源序号。
// 返回：更新后的私有节点；取消时整轮放弃，不修改输入文档。
func mergeValue(ctx context.Context, target *mergeNode, value any, source int) (*mergeNode, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if target == nil {
		target = &mergeNode{}
	}
	target.sources = append(target.sources, source)
	if current, ok := value.(map[string]any); ok && target.object != nil {
		for key, child := range current {
			next, err := mergeValue(ctx, target.object[key], child, source)
			if err != nil {
				return nil, err
			}
			target.object[key] = next
		}
		return target, nil
	}
	// 类型替换保留当前位置的历史，但旧后代已不属于有效树，不能继续作为字段来源证据。
	target.scalar, target.object, target.array = nil, nil, nil
	switch current := value.(type) {
	case map[string]any:
		target.object = make(map[string]*mergeNode, len(current))
		for key, child := range current {
			next, err := mergeValue(ctx, nil, child, source)
			if err != nil {
				return nil, err
			}
			target.object[key] = next
		}
	case []any:
		target.array = make([]*mergeNode, len(current))
		for index, child := range current {
			next, err := mergeValue(ctx, nil, child, source)
			if err != nil {
				return nil, err
			}
			target.array[index] = next
		}
	default:
		target.scalar = value
	}
	return target, nil
}

// collect 业务作用：把完整私有合并结构转为独立树和只含有效路径的来源索引。
// 参数说明：
// - ctx：逐节点复验的取消与期限。
// - path：当前已校验的规范化字段路径。
// - origins：本轮私有来源索引，不交给日志系统。
// - report：累计最终节点及来源条目数，均不超过已计费输入节点数。
// 返回：完整结果节点；失败时不交付部分候选。
func (n *mergeNode) collect(ctx context.Context, path string, origins map[string][]int, report *MergeReport) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	report.ResultNodes++
	report.OriginEntries += len(n.sources)
	origins[path] = n.sources
	if n.object != nil {
		result := make(map[string]any, len(n.object))
		for key, child := range n.object {
			value, err := child.collect(ctx, fieldPath(path, key), origins, report)
			if err != nil {
				return nil, err
			}
			result[key] = value
		}
		return result, nil
	}
	if n.array != nil {
		result := make([]any, len(n.array))
		for index, child := range n.array {
			value, err := child.collect(ctx, path+"["+strconv.Itoa(index)+"]", origins, report)
			if err != nil {
				return nil, err
			}
			result[index] = value
		}
		return result, nil
	}
	return n.scalar, nil
}

// observe 业务作用：以有限来源记录合并完成、拒绝和恢复，不展开来源名称或字段材料。
// 参数说明：
// - result：完整候选，正常失败或异常退出时为空。
// - err：正常返回的错误；panic/Goexit 不在此转换。
// 返回：完成及取消 INFO、容量/期限 WARN、其它失败 ERROR；同步日志结束前保留调用责任。
func (m *Merger) observe(result *MergedDocument, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "merge_exited", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := m.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration merge rejected", "owner_id", m.id, "operation", "merge_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range m.faults {
		if decision := m.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration merge observed valid", "owner_id", m.id, "operation", "merge_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration documents merged", "owner_id", m.id, "operation", "merge_complete", "sources", result.report.Sources, "input_nodes", result.report.InputNodes, "result_nodes", result.report.ResultNodes)
}
