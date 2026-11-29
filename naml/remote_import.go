package naml

import (
	"context"
	"crypto/sha256"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// RemoteImportSource 由宿主按已授权计划取得一组远端原文，成功时省略服务端明确缺席的可选来源。
// 调用支持并发，整组读取失败时返回错误，读取额度和真实资源退出由实现负责。
type RemoteImportSource func(context.Context, *ImportPlan) ([]RemoteImportDocument, error)

// RemoteImportDeclaration 声明宿主从可信引导段取得的远端导入，可在文件导入前补入既有计划。
type RemoteImportDeclaration struct {
	DataID        string
	Group         string
	FileExtension string
	Optional      bool
}

// PrependRemoteImports 业务作用：为同次引导证据追加优先排列的远端声明，统一应用已冻结的宿主权限和总预算。
// 参数说明：
// - ctx：逐声明校验及交付前的取消和期限。
// - declarations：按原顺序提供的远端声明，调用期间保持稳定，空分组及格式沿用适配器默认值。
// 返回：独立准备句柄，原来的导入整体后移。权限、语法或总预算不满足时拒绝，不读取来源。
func (p *PreparedFileConfig) PrependRemoteImports(ctx context.Context, declarations []RemoteImportDeclaration) (*PreparedFileConfig, error) {
	if ctx == nil || p == nil || p.loader == nil || p.files == nil || p.imports == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(declarations) == 0 {
		return p, nil
	}
	l := p.loader
	planner := l.planner
	// 前置来源占用同一声明和文本预算，不能绕过已经应用到 yml.imports 的宿主权限。
	if !planner.policy.AllowNacos {
		return nil, &ConfigError{kind: Denied}
	}
	report := p.imports.report
	if len(declarations) > planner.options.Declarations-report.Declarations {
		return nil, &ConfigError{kind: Limit}
	}
	report.Declarations += len(declarations)
	entries := make([]ImportEntry, 0, report.Declarations)
	for _, declaration := range declarations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		fields := map[string]any{
			"nacos":    declaration.DataID,
			"optional": declaration.Optional,
		}
		if declaration.Group != "" {
			fields["group"] = declaration.Group
		}
		if declaration.FileExtension != "" {
			fields["file_extension"] = declaration.FileExtension
		}
		entry, err := planner.parseImport(fields, &report)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	imports := &ImportPlan{
		entries: append(entries, p.imports.entries...),
		report:  report,
	}
	files, err := newFileImportLoader(l.profile.batch.files.root, l.profile.batch.plan, imports, l.options, true)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prepared := *p
	prepared.imports = imports
	prepared.files = files
	return &prepared, nil
}

// RemoteImportDocument 携带远端读取的原位置、身份、宿主声明格式和同次原始正文。
type RemoteImportDocument struct {
	ImportIndex int
	DataID      string
	Group       string
	Format      SourceFormat
	Content     string
	Version     string
}

type remoteImportObservation struct {
	index    int
	dataID   string
	group    string
	format   SourceFormat
	version  string
	optional bool
	present  bool
	digest   [32]byte
}

type remoteBatchInput struct {
	before      int
	observation int
	document    RemoteImportDocument
}

type mixedFileBatch struct {
	positions    []FileImportSource
	remote       []remoteBatchInput
	observations []remoteImportObservation
}

// remoteImportName 业务作用：为合并来源提供稳定的远端标签，避免在来源记录中展开文档标识。
// 参数说明：
// - index：完整导入计划中的声明位置。
// 返回：保留在远端来源空间的固定位置标签。
func remoteImportName(index int) string {
	return "nacos:" + strconv.Itoa(index)
}

// bindRemoteDocuments 业务作用：在混合装配前复核实际材料的原声明位置，计算插入完整文件清单的顺序。
// 参数说明：
// - ctx：当前候选的取消或期限。
// - positions：文件展开后的完整位置，含基线和实际缺失槽位。
// - supplied：按声明顺序提供的真实远端文档，明显未命中的可选项可以省略。
// 返回：完整的混合计划和已确认缺席观察。身份、顺序、格式或完整性不符时拒绝整组。
func (l *FileImportLoader) bindRemoteDocuments(ctx context.Context, positions []FileImportSource, supplied []RemoteImportDocument) (*mixedFileBatch, error) {
	batch := &mixedFileBatch{
		positions:    positions,
		remote:       make([]remoteBatchInput, 0, min(l.remoteCount, len(supplied))),
		observations: make([]remoteImportObservation, 0, l.remoteCount),
	}
	cursor, nextFile := 0, 0
	for index, entry := range l.entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.kind != NacosImport {
			continue
		}
		observation := remoteImportObservation{
			index:    index,
			dataID:   entry.dataID,
			group:    entry.group,
			format:   entry.format,
			optional: entry.optional,
		}
		if cursor < len(supplied) && supplied[cursor].ImportIndex < index {
			return nil, &ConfigError{kind: Denied}
		}
		if cursor == len(supplied) || supplied[cursor].ImportIndex != index {
			if !entry.optional {
				return nil, &ConfigError{kind: Missing}
			}
			batch.observations = append(batch.observations, observation)
			continue
		}
		document := supplied[cursor]
		// 远端正文不能换掉本地授权的原身份、分组和格式，必需材料也不能移交给别的位置。
		if document.DataID != entry.dataID || !validRemoteEvidenceText(document.Group, 128) ||
			entry.group != "" && document.Group != entry.group ||
			document.Format != JSONSource && document.Format != YAMLSource && document.Format != TOMLSource ||
			entry.format != "" && document.Format != entry.format ||
			!validRemoteEvidenceText(document.Version, 256) {
			return nil, &ConfigError{kind: Denied}
		}
		for nextFile < len(positions) && positions[nextFile].ImportIndex < index {
			nextFile++
		}
		observation.group = document.Group
		observation.format = document.Format
		observation.version = document.Version
		observation.present = true
		batch.remote = append(batch.remote, remoteBatchInput{
			before:      nextFile,
			observation: len(batch.observations),
			document:    document,
		})
		batch.observations = append(batch.observations, observation)
		cursor++
	}
	if cursor != len(supplied) {
		return nil, &ConfigError{kind: Denied}
	}
	return batch, nil
}

// validRemoteEvidenceText 业务作用：限定随同远端正文交付的身份和版本观察材料。
// 参数说明：
// - value：宿主适配器交付的原字段。
// - maximum：当前字段允许的字节数上限。
// 返回：非空 UTF-8、无首尾空白及控制字符时为 true。
func validRemoteEvidenceText(value string, maximum int) bool {
	return len(value) > 0 && len(value) <= maximum && utf8.ValidString(value) &&
		strings.TrimSpace(value) == value && strings.IndexFunc(value, unicode.IsControl) < 0
}

// decodeRemoteDocument 业务作用：在统一剩余额度内按本地选择的解码器读取完整远端原文，生成原字节观察。
// 参数说明：
// - ctx：本次解码及应用控制段复验的取消和期限。
// - document：已匹配原声明的远端正文和格式。
// - options：单份及本次候选累计预算的剩余值。
// 返回：通过相同控制段门禁的解析文档和实际字节摘要。任何失败不交付部分材料。
func (l *FileLoader) decodeRemoteDocument(ctx context.Context, document RemoteImportDocument, options DecodeOptions) (*ParsedDocument, [32]byte, error) {
	if options.SourceBytes <= 0 || len(document.Content) > options.SourceBytes || options.Limits.Nodes <= 0 ||
		document.Format != JSONSource && options.Limits.Tokens <= 0 {
		return nil, [32]byte{}, &ConfigError{kind: Limit}
	}
	if err := ctx.Err(); err != nil {
		return nil, [32]byte{}, err
	}
	body := []byte(document.Content)
	var parsed *ParsedDocument
	var err error
	switch document.Format {
	case YAMLSource:
		parsed, err = l.yaml.decode(ctx, body, options)
	case TOMLSource:
		parsed, err = l.toml.decode(ctx, body, options)
	default:
		parsed, err = l.json.decode(ctx, body, options)
	}
	if err != nil {
		return nil, [32]byte{}, err
	}
	if err := validateImportedDocument(parsed); err != nil {
		return nil, [32]byte{}, err
	}
	return parsed, sha256.Sum256(body), nil
}
