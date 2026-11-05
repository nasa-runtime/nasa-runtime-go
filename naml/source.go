package naml

import (
	"context"
	"io"
	"log/slog"

	"nasa/nalog"
)

// SourceFormat 由宿主在读取前明确选择，不按正文猜测或在失败后换解码器。
type SourceFormat string

const (
	JSONSource SourceFormat = "json"
	YAMLSource SourceFormat = "yaml"
	TOMLSource SourceFormat = "toml"
)

// SourceInput 借用宿主的有序读取入口，名称不作为文件或远端访问指令。
type SourceInput struct {
	Name   string
	Format SourceFormat
	Reader io.Reader
}

// SourceLoadOptions 区分每份来源预算与一轮总预算，二者都只能由宿主设定。
type SourceLoadOptions struct {
	Decode DecodeOptions
	Merge  MergeOptions
}

// SourceLoader 按固定顺序读取、解码和合并，不持有来源关闭权或应用发布权。
// 可并发用于不同来源列表，使用后不可复制；并发轮次不共用总预算。
type SourceLoader struct {
	json   *JSONDecoder
	yaml   *YAMLDecoder
	toml   *TOMLDecoder
	merger *Merger
	id     uint64
	faults [len(configErrorKinds) + 3]nalog.EventGate
}

// NewSourceLoader 业务作用：准备固定格式解码器与跨来源预算，不在构造阶段接触外部 I/O。
// 参数说明：
// - options：每份来源和一轮合并的受信限额，零值采用各阶段默认值。
// 返回：准备完成的装配器；任一配置无效则拒绝，不创建后台任务或业务资源。
func NewSourceLoader(options SourceLoadOptions) (*SourceLoader, error) {
	json, err := NewJSONDecoder(options.Decode)
	if err != nil {
		return nil, err
	}
	yaml, err := NewYAMLDecoder(options.Decode)
	if err != nil {
		return nil, err
	}
	toml, err := NewTOMLDecoder(options.Decode)
	if err != nil {
		return nil, err
	}
	merger, err := NewMerger(options.Merge)
	if err != nil {
		return nil, err
	}
	result := &SourceLoader{
		json:   json,
		yaml:   yaml,
		toml:   toml,
		merger: merger,
		id:     configSequence.Add(1),
	}
	configLogger.Info("configuration source loader prepared", "owner_id", result.id, "operation", "source_loader_prepare", "json_owner_id", json.id, "yaml_owner_id", yaml.base.id, "toml_owner_id", toml.base.id, "merge_owner_id", merger.id)
	return result, nil
}

// Load 业务作用：每份来源只使用本轮剩余预算，全部成功后才交付有序合并结果。
// 参数说明：
// - ctx：读取前后、解析及合并边界的取消与期限，不能强行打断已经阻塞的 Read。
// - sources：至少一个宿主独占借出的 Reader；调用期间不得修改列表或并发消费这些来源。
// 返回：未求值的完整合并文档；任一失败停止后续读取，不返回部分结果，不回退、重试或关闭来源。
func (l *SourceLoader) Load(ctx context.Context, sources []SourceInput) (result *MergedDocument, err error) {
	if l == nil || l.json == nil || l.yaml == nil || l.toml == nil || l.merger == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		l.observe(result, err)
	}()
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	// 全部名称、格式和入口先通过门禁，不能消费前面的来源后才发现后面的计划无效。
	if err := l.preflight(ctx, sources); err != nil {
		return nil, err
	}
	documents := make([]DocumentSource, 0, len(sources))
	var spent MergeReport
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		options := l.remaining(source.Format, spent)
		// 至少需要一个根节点与有限来源/调用容量；耗尽后不再启动新的外部读取。
		if options.SourceBytes <= 0 || options.ReadCalls <= 0 || options.Limits.Nodes <= 0 || source.Format == YAMLSource && options.Limits.Tokens <= 0 {
			return nil, &ConfigError{kind: Limit}
		}
		document, err := l.loadDocument(ctx, source, options)
		if err != nil {
			return nil, err
		}
		if !chargeDocument(&spent, document.report, l.merger.options) {
			return nil, &ConfigError{kind: Limit}
		}
		documents = append(documents, DocumentSource{
			Name:     source.Name,
			Document: document,
		})
	}
	// 只将全部成功的来源交给合并；单条失败不能悄悄改变本轮优先级或发布不完整树。
	return l.merger.Merge(ctx, documents)
}

// preflight 业务作用：在外部读取前裁决整批来源计划的有限性与格式权限。
// 参数说明：
// - ctx：逐来源检查的取消与期限。
// - sources：宿主声明的读取顺序，不展开导入或猜测文件类型。
// 返回：完整计划通过；缺失入口、名称或未知格式均拒绝，不调用 Read。
func (l *SourceLoader) preflight(ctx context.Context, sources []SourceInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(sources) == 0 {
		return &ConfigError{kind: Invalid}
	}
	if len(sources) > l.merger.options.Sources {
		return &ConfigError{kind: Limit}
	}
	nameBytes := 0
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		if source.Reader == nil || nilReader(source.Reader) {
			return &ConfigError{kind: Invalid}
		}
		if source.Format != JSONSource && source.Format != YAMLSource && source.Format != TOMLSource {
			return &ConfigError{kind: Unsupported}
		}
		if err := checkSourceName(source.Name, &nameBytes, l.merger.options.NameBytes); err != nil {
			return err
		}
	}
	return nil
}

// remaining 业务作用：在下一次读取和候选分配前收紧预算，不因覆盖而退还已消费成本。
// 参数说明：
// - format：预检通过的固定格式，JSON 不消耗 YAML/TOML 语法额度。
// - spent：此前成功来源的累计真实消耗。
// 返回：单份上限与本轮剩余总量的较小值，不修改共享解码器。
func (l *SourceLoader) remaining(format SourceFormat, spent MergeReport) DecodeOptions {
	return remainingDecodeOptions(l.json.options, l.merger.options, format, spent)
}

// remainingDecodeOptions 业务作用：让 Reader 与文件装配在获取下一来源前使用同一剩余容量规则。
// 参数说明：
// - options：单份文档的冻结限额。
// - limits：本轮来源与合并的累计限额。
// - format：已经校验的文档格式。
// - spent：此前完整来源消耗，不因覆盖退还。
// 返回：每项为单份与剩余总量的较小值；调用者必须在 I/O 前拒绝必要额度耗尽。
func remainingDecodeOptions(options DecodeOptions, limits MergeOptions, format SourceFormat, spent MergeReport) DecodeOptions {
	options.SourceBytes = min(options.SourceBytes, limits.SourceBytes-spent.SourceBytes)
	options.ReadCalls = min(options.ReadCalls, limits.ReadCalls-spent.SourceReads)
	options.Limits.Nodes = min(options.Limits.Nodes, limits.Nodes-spent.InputNodes)
	options.Limits.TextBytes = min(options.Limits.TextBytes, limits.TextBytes-spent.InputTextBytes)
	options.Limits.PathBytes = min(options.Limits.PathBytes, limits.PathBytes-spent.InputPathBytes)
	if format == YAMLSource || format == TOMLSource {
		options.Limits.Tokens = min(options.Limits.Tokens, limits.SyntaxNodes-spent.SyntaxNodes)
	}
	return options
}

// loadDocument 业务作用：将同一份剩余预算用于实际读取和严格解码，保持各阶段的独立日志责任。
// 参数说明：
// - ctx：本次来源的取消与期限，正在执行的 Read 仍必须真实返回。
// - source：已通过预检的固定格式和借用入口。
// - options：已通过最小容量门禁的剩余限额。
// 返回：一次完整读取与解码的文档，真实调用次数进入累计成本；失败不重试或关闭来源。
func (l *SourceLoader) loadDocument(ctx context.Context, source SourceInput, options DecodeOptions) (*ParsedDocument, error) {
	base := l.json
	if source.Format == YAMLSource {
		base = l.yaml.base
	} else if source.Format == TOMLSource {
		base = l.toml.base
	}
	body, calls, err := base.readSource(ctx, source.Reader, options)
	if err != nil {
		return nil, err
	}
	var document *ParsedDocument
	if source.Format == YAMLSource {
		document, err = l.yaml.decode(ctx, body, options)
	} else if source.Format == TOMLSource {
		document, err = l.toml.decode(ctx, body, options)
	} else {
		document, err = l.json.decode(ctx, body, options)
	}
	if document != nil {
		document.report.SourceReads = calls
	}
	return document, err
}

// observe 业务作用：区分整轮装配完成与单份读取成功，失败或异常退出不冒充完整候选。
// 参数说明：
// - result：全部来源成功后得到的合并候选。
// - err：正常返回错误，原始 panic/Goexit 保持其控制流语义。
// 返回：固定来源的完成/取消 INFO、容量/期限 WARN、其它失败 ERROR，不展开来源材料。
func (l *SourceLoader) observe(result *MergedDocument, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "source_load_exited", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := l.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration source load rejected", "owner_id", l.id, "operation", "source_load_reject", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range l.faults {
		if decision := l.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration source load observed complete", "owner_id", l.id, "operation", "source_load_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration sources loaded", "owner_id", l.id, "operation", "source_load_complete", "sources", result.report.Sources, "source_bytes", result.report.SourceBytes, "read_calls", result.report.SourceReads)
}

// String 业务作用：阻止来源计划的普通格式化展开名称、Reader 或尚未校验的格式值。
// 参数说明: 无。
// 返回：固定类型标识，不含输入材料。
func (s SourceInput) String() string {
	return "naml.SourceInput{}"
}

// GoString 业务作用：让详细格式化保持来源计划脱敏。
// 参数说明: 无。
// 返回：固定类型标识。
func (s SourceInput) GoString() string {
	return s.String()
}

// LogValue 业务作用：避免结构化输出自动展开借用来源与原名。
// 参数说明: 无。
// 返回：固定类型标识，不调用 Reader 的格式化方法。
func (s SourceInput) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
