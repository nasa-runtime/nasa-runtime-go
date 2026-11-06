package naml

import (
	"context"
	"io/fs"
	"log/slog"
	"path"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// ImportKind 是配置可以声明的有限来源类型，不代表宿主已经取得读取权限。
type ImportKind string

const (
	FileImport  ImportKind = "file"
	NacosImport ImportKind = "nacos"
)

// ImportPolicy 只能由宿主提供，零值拒绝任何非空导入，不从配置正文读取权限。
type ImportPolicy struct {
	AllowFiles bool
	AllowNacos bool
}

// ImportOptions 固定声明解析容量，各零值独立采用默认；不包含文件内容或网络预算。
type ImportOptions struct {
	// Declarations 默认128，包含可选项和重复声明。
	Declarations int
	// Patterns 默认64，仅计算含通配符的文件声明。
	Patterns int
	// TextBytes 默认512KiB，累计声明原始字符串值，包含前缀和裁剪前的空白。
	TextBytes int
	// PathBytes 默认512KiB，累计与基目录拼接后的文件模式字节。
	PathBytes int
	// Pattern 在所有文件模式中冻结；每次实际匹配独立计费。
	Pattern PatternOptions
}

// ImportPlanner 固定基目录、来源类型权限与容量，可并发解释独立引导树，使用后不可复制。
type ImportPlanner struct {
	base    string
	policy  ImportPolicy
	options ImportOptions
	id      uint64
	faults  [len(configErrorKinds) + 3]nalog.EventGate
}

// ImportReport 仅统计声明与保留路径的有限规模，不包含远端或本地材料。
type ImportReport struct {
	Declarations int
	Patterns     int
	TextBytes    int
	PathBytes    int
}

// ImportEntry 是已验证的单项声明；全部材料只能显式读取，缺失策略不能扩大来源权限。
type ImportEntry struct {
	kind      ImportKind
	optional  bool
	pattern   *FilePattern
	format    SourceFormat
	dataID    string
	group     string
	extension string
}

// ImportPlan 保留声明顺序和独立材料，不持有文件、连接、监听或配置发布权。
type ImportPlan struct {
	entries []ImportEntry
	report  ImportReport
}

var importConfigFault nalog.EventGate

// NewImportPlanner 业务作用：在引导配置求值之前固定导入语法、来源类型权限和预算。
// 参数说明：
// - base：主文档在受信根内的规范斜杠目录，根目录使用点号，最多4096字节。
// - policy：允许出现的来源类型；不授予文件系统或远端服务访问权。
// - options：声明和模式容量，零值采用默认，负值拒绝。
// 返回：不可由配置正文扩大权限的解析器；非法基目录或预算拒绝，不执行 I/O。
func NewImportPlanner(base string, policy ImportPolicy, options ImportOptions) (result *ImportPlanner, err error) {
	defer func() {
		if err != nil {
			if decision := importConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration imports rejected", "operation", "imports_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if options.Declarations < 0 || options.Patterns < 0 || options.TextBytes < 0 || options.PathBytes < 0 || !preparePatternOptions(&options.Pattern) {
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Declarations == 0 {
		options.Declarations = 128
	}
	if options.Patterns == 0 {
		options.Patterns = 64
	}
	if options.TextBytes == 0 {
		options.TextBytes = 512 << 10
	}
	if options.PathBytes == 0 {
		options.PathBytes = 512 << 10
	}
	if len(base) > 4096 {
		return nil, &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(base) {
		return nil, &ConfigError{kind: Encoding}
	}
	if !fs.ValidPath(base) || strings.ContainsAny(base, "*?[]{}\\:") || strings.ContainsFunc(base, unicode.IsControl) {
		return nil, &ConfigError{kind: Invalid}
	}
	result = &ImportPlanner{
		base:    strings.Clone(base),
		policy:  policy,
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := importConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration imports observed valid", "operation", "imports_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration import planner prepared", "operation", "imports_prepare", "owner_id", result.id)
	return result, nil
}

// Parse 业务作用：严格解释已求值的 yml.imports，只有整个清单合法才交付冻结计划。
// 参数说明：
// - ctx：逐声明与最终交付边界的取消和期限。
// - tree：引导树，调用期间不得修改；只读取 yml.imports，不遍历无关业务树或执行表达式。
// 返回：声明顺序不变的完整计划；缺少 yml 或 imports 为合法空计划，类型、权限和预算失败不交付部分结果。
func (p *ImportPlanner) Parse(ctx context.Context, tree map[string]any) (result *ImportPlan, err error) {
	if p == nil || p.id == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		p.observeImports(result, err)
	}()
	if ctx == nil || tree == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var list []any
	if value, exists := tree["yml"]; exists {
		yml, ok := value.(map[string]any)
		if !ok || yml == nil {
			return nil, &ConfigError{
				kind: Declaration,
				path: "yml",
			}
		}
		if value, exists := yml["imports"]; exists {
			list, ok = value.([]any)
			if !ok || list == nil {
				return nil, &ConfigError{
					kind: Declaration,
					path: "yml.imports",
				}
			}
		}
	}
	// 声明数在任何候选分配前裁决，可选来源也占据清单容量。
	if len(list) > p.options.Declarations {
		return nil, &ConfigError{
			kind: Limit,
			path: "yml.imports",
		}
	}
	candidate := &ImportPlan{
		entries: make([]ImportEntry, 0, len(list)),
		report:  ImportReport{Declarations: len(list)},
	}
	for index, value := range list {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry, err := p.parseImport(value, &candidate.report)
		if err != nil {
			// 只保留固定声明索引，不把来源名或底层错误写入错误正文。
			if failure, ok := err.(*ConfigError); ok {
				return nil, &ConfigError{
					kind: failure.kind,
					path: "yml.imports[" + strconv.Itoa(index) + "]",
				}
			}
			return nil, err
		}
		candidate.entries = append(candidate.entries, entry)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return candidate, nil
}

// importText 业务作用：在裁剪与复制前累计原始声明材料，避免空白或前缀绕过容量。
// 参数说明：
// - value：必须是字符串的声明值。
// - report：本轮累计材料成本。
// - limit：本轮受信总字节上限。
// 返回：非空裁剪文本；单项超过4096、编码非法或内部控制字符拒绝。
func importText(value any, report *ImportReport, limit int) (string, error) {
	text, ok := value.(string)
	if !ok {
		return "", &ConfigError{kind: Declaration}
	}
	if len(text) > 4096 || !mergeCharge(&report.TextBytes, len(text), limit) {
		return "", &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(text) {
		return "", &ConfigError{kind: Encoding}
	}
	text = strings.TrimSpace(text)
	if text == "" || strings.ContainsFunc(text, unicode.IsControl) {
		return "", &ConfigError{kind: Declaration}
	}
	return text, nil
}

// parseImport 业务作用：统一字符串与严格映射声明，拒绝含糊来源和未知控制字段。
// 参数说明：
// - value：单项原始声明，不接受嵌套列表或任意自定义类型。
// - report：累计材料、路径和通配声明成本。
// 返回：唯一来源描述；映射必须显式给出布尔 optional，任何失败不产生可用条目。
func (p *ImportPlanner) parseImport(value any, report *ImportReport) (ImportEntry, error) {
	entry := ImportEntry{}
	var name string
	if _, ok := value.(string); ok {
		text, err := importText(value, report, p.options.TextBytes)
		if err != nil {
			return entry, err
		}
		if strings.HasPrefix(text, "optional:") {
			entry.optional = true
			text = strings.TrimSpace(strings.TrimPrefix(text, "optional:"))
		}
		if strings.HasPrefix(text, "nacos:") {
			entry.kind = NacosImport
			name = strings.TrimSpace(strings.TrimPrefix(text, "nacos:"))
		} else {
			entry.kind = FileImport
			name = strings.TrimSpace(strings.TrimPrefix(text, "file:"))
		}
	} else {
		fields, ok := value.(map[string]any)
		if !ok || len(fields) > 4 {
			return entry, &ConfigError{kind: Declaration}
		}
		optional, valid := fields["optional"].(bool)
		file, hasFile := fields["file"]
		remote, hasRemote := fields["nacos"]
		if !valid || hasFile == hasRemote {
			return entry, &ConfigError{kind: Declaration}
		}
		entry.optional = optional
		entry.kind = NacosImport
		for key := range fields {
			if key != "optional" && key != "file" && key != "nacos" && (hasFile || key != "group" && key != "file_extension") {
				return entry, &ConfigError{kind: Declaration}
			}
		}
		var err error
		if hasFile {
			entry.kind = FileImport
			name, err = importText(file, report, p.options.TextBytes)
		} else {
			name, err = importText(remote, report, p.options.TextBytes)
		}
		if err != nil {
			return entry, err
		}
		if group, exists := fields["group"]; exists {
			entry.group, err = importText(group, report, p.options.TextBytes)
			if err != nil {
				return entry, err
			}
		}
		if extension, exists := fields["file_extension"]; exists {
			entry.extension, err = importText(extension, report, p.options.TextBytes)
			if err != nil {
				return entry, err
			}
		}
	}
	// 权限仅来自宿主冻结策略，optional、空命中或正文内的同名字段都不能授予来源类型。
	if entry.kind == FileImport && !p.policy.AllowFiles || entry.kind == NacosImport && !p.policy.AllowNacos {
		return entry, &ConfigError{kind: Denied}
	}
	if name == "" {
		return entry, &ConfigError{kind: Declaration}
	}
	if entry.kind == FileImport {
		return p.fileImport(name, entry, report)
	}
	if entry.extension != "" {
		// 格式只接受单个扩展名，不能由路径截断或最后一个点隐藏不支持的声明。
		switch strings.ToLower(entry.extension) {
		case "yaml", "yml":
			entry.format = YAMLSource
		case "json":
			entry.format = JSONSource
		case "toml":
			entry.format = TOMLSource
		default:
			return entry, &ConfigError{kind: Unsupported}
		}
	}
	entry.dataID = strings.Clone(name)
	entry.group = strings.Clone(entry.group)
	entry.extension = strings.Clone(entry.extension)
	return entry, nil
}

// fileImport 业务作用：在访问文件前确定格式和规范根内模式，阻止路径清理掩盖越界或歧义。
// 参数说明：
// - name：裁剪后的文件声明。
// - entry：已确定的类型和缺失策略。
// - report：累计逻辑路径和通配声明成本。
// 返回：包含不可变 FilePattern 的描述；非法协议、格式或容量拒绝，未检查实际文件存在性。
func (p *ImportPlanner) fileImport(name string, entry ImportEntry, report *ImportReport) (ImportEntry, error) {
	if strings.Contains(name, ":") {
		return entry, &ConfigError{kind: Unsupported}
	}
	if !fs.ValidPath(name) || name == "." {
		return entry, &ConfigError{kind: Declaration}
	}
	format, err := importFileFormat(name)
	if err != nil {
		return entry, err
	}
	length := len(name)
	if p.base != "." {
		length += len(p.base) + 1
	}
	if length > 4096 || !mergeCharge(&report.PathBytes, length, p.options.PathBytes) {
		return entry, &ConfigError{kind: Limit}
	}
	if strings.ContainsAny(name, "*?") && !mergeCharge(&report.Patterns, 1, p.options.Patterns) {
		return entry, &ConfigError{kind: Limit}
	}
	pattern, err := NewFilePattern(path.Join(p.base, name), p.options.Pattern)
	if err != nil {
		return entry, err
	}
	entry.pattern, entry.format = pattern, format
	return entry, nil
}

// observeImports 业务作用：对完整声明候选记录有限终态，不让单项准备成功替代整批裁决。
// 参数说明：
// - result：完整成功计划；nil 表示未交付候选。
// - err：正常返回的错误；无结果且无错误表示异常退出。
// 返回：输出脱敏的完成、失败与恢复事件，日志返回前当前调用仍承担责任。
func (p *ImportPlanner) observeImports(result *ImportPlan, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := p.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration imports rejected", "operation", "imports_reject", "owner_id", p.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range p.faults {
		if decision := p.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration imports observed valid", "operation", "imports_recovered", "owner_id", p.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration imports completed", "operation", "imports_complete", "owner_id", p.id, "declarations", result.report.Declarations, "patterns", result.report.Patterns)
}

// importFileFormat 业务作用：根据完整逻辑文件名选择显式格式，不把隐藏文件的单独前导点当作后缀。
// 参数说明：
// - name：已经规范化的声明或实际命中路径。
// 返回：支持的后缀对应格式，无后缀为 YAML；其它后缀拒绝，不读取内容。
func importFileFormat(name string) (SourceFormat, error) {
	if path.Base(name) == path.Ext(name) {
		return YAMLSource, nil
	}
	return profileFormat(name)
}
