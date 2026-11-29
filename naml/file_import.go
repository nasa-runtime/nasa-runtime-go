package naml

import (
	"context"
	"log/slog"
	"os"

	"nasa/nalog"
)

// FileImportOptions 固定本地导入的来源预算，目录枚举和文件内容读取分别计费。
type FileImportOptions struct {
	// Load 的 Merge 容量覆盖基线及全部导入；Sources/NameBytes 还包含可选缺失的精确路径。
	Load SourceLoadOptions
	// DirectoryReadCalls 是每个通配组每轮枚举的限额，零值65536；其它目录限额来自冻结的 FilePattern。
	DirectoryReadCalls int
}

// FileImportLoader 固定显式基线与本地导入声明，可并发创建独立候选，不拥有宿主根或应用发布权。
// 每轮先完整展开，再读取、合并并复验；使用后不可复制。
type FileImportLoader struct {
	batch       *FileBatchLoader
	entries     []ImportEntry
	directories []*DirectorySource
	remoteCount int
	reserved    int
	nameBytes   int
	id          uint64
	faults      [2][len(configErrorKinds) + 3]nalog.EventGate
}

// FileImportSource 将实际合并来源关联到声明位置，不暴露路径材料。
type FileImportSource struct {
	SourceID int
	// ImportIndex 对应导入声明的零起始索引；显式基线为-1。
	ImportIndex int
	// MatchIndex 是本组自然顺序的零起始索引，精确导入为0，基线为-1。
	MatchIndex int
	// Remote 标记由宿主远端适配器交付的文档。文件及基线使用零值。
	Remote bool
}

// ImportedFiles 保存完整本地候选及对应的目录、文件和缺失观察，不代表配置已应用。
type ImportedFiles struct {
	owner       uint64
	files       *FileBatch
	plan        []FileInput
	directories []*DirectorySnapshot
	sources     []FileImportSource
	baseCount   int
	groups      []fileImportGroup
	remote      []remoteImportObservation
}

type fileImportGroup struct {
	path     string
	format   SourceFormat
	optional bool
	glob     bool
}

var fileImportConfigFault nalog.EventGate

// NewFileImportLoader 业务作用：冻结显式基线、本地导入和实际根能力，拒绝未提供适配器的远端来源。
// 参数说明：
// - root：宿主已经打开的受信根，全部使用结束后仍由宿主关闭。
// - base：至少一份显式基线声明，顺序先于全部导入，不自动解释其正文中的 imports。
// - imports：ImportPlanner 交付的完整计划，只允许文件条目；声明来自正文时宿主须保证对应的引导证据有效。
// - options：单份和累计文件预算，以及每组目录枚举调用额度。
// 返回：不执行文件 I/O 的固定加载器；远端声明即使 optional 也返回 Unsupported，非法计划或预算整体拒绝。
func NewFileImportLoader(root *os.Root, base []FileInput, imports *ImportPlan, options FileImportOptions) (result *FileImportLoader, err error) {
	return newFileImportLoader(root, base, imports, options, false)
}

// newFileImportLoader 业务作用：为已配置宿主来源的引导过程冻结本地读取计划和远端声明容量。
// 参数说明：
// - root：宿主已打开的根能力。
// - base：固定主文件和 profile 基线。
// - imports：已用宿主来源策略验证的原导入声明。
// - options：共同合并及文件读取预算。
// - allowRemote：当前引导加载器是否持有宿主远端适配器。
// 返回：无 I/O 的完整计划。远端条目只有宿主已交付外部来源能力并计入预算后才允许。
func newFileImportLoader(root *os.Root, base []FileInput, imports *ImportPlan, options FileImportOptions, allowRemote bool) (result *FileImportLoader, err error) {
	defer func() {
		if err != nil {
			if decision := fileImportConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration file imports rejected", "operation", "file_import_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if imports == nil || imports.entries == nil || options.DirectoryReadCalls < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	// 类型权限不能被 optional 变成静默跳过，整个计划必须在任何读取前具备受支持的执行路径。
	remoteCount := 0
	for _, entry := range imports.entries {
		if entry.kind == NacosImport && allowRemote {
			remoteCount++
			continue
		}
		if entry.kind != FileImport {
			return nil, &ConfigError{kind: Unsupported}
		}
	}
	batch, err := NewFileBatchLoader(root, base, options.Load)
	if err != nil {
		return nil, err
	}
	reserved, names := len(batch.plan), 0
	for _, source := range batch.plan {
		if !mergeCharge(&names, len(source.Path), batch.merger.options.NameBytes) {
			return nil, &ConfigError{kind: Limit}
		}
	}
	for index, entry := range imports.entries {
		if entry.kind == NacosImport {
			if !mergeCharge(&reserved, 1, batch.merger.options.Sources) ||
				!mergeCharge(&names, len(remoteImportName(index)), batch.merger.options.NameBytes) {
				return nil, &ConfigError{kind: Limit}
			}
			continue
		}
		if !entry.pattern.IsGlob() && (!mergeCharge(&reserved, 1, batch.merger.options.Sources) || !mergeCharge(&names, len(entry.pattern.path), batch.merger.options.NameBytes)) {
			return nil, &ConfigError{kind: Limit}
		}
	}
	directories := make([]*DirectorySource, len(imports.entries))
	for index, entry := range imports.entries {
		if entry.kind == FileImport && entry.pattern.IsGlob() {
			directories[index], err = NewDirectorySource(root, entry.pattern, DirectoryOptions{
				Optional:  entry.optional,
				ReadCalls: options.DirectoryReadCalls,
			})
			if err != nil {
				return nil, err
			}
		}
	}
	result = &FileImportLoader{
		batch:       batch,
		entries:     imports.Entries(),
		directories: directories,
		remoteCount: remoteCount,
		reserved:    reserved,
		nameBytes:   names,
		id:          configSequence.Add(1),
	}
	if decision := fileImportConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration file imports observed valid", "operation", "file_import_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration file imports prepared", "operation", "file_import_prepare", "owner_id", result.id, "declarations", len(result.entries))
	return result, nil
}

// Load 业务作用：按声明位置展开全部本地来源，在有限预算内读取并复验完整候选后交付。
// 参数说明：
// - ctx：目录枚举、文件读取、解析合并与最终证据复验的取消和期限。
// 返回：基线加导入的完整候选；任一来源失败、控制段、重复文件或已知观察变化均拒绝，不返回部分结果。
func (l *FileImportLoader) Load(ctx context.Context) (result *ImportedFiles, err error) {
	return l.load(ctx, nil)
}

// load 业务作用：组合实际文件证据与宿主取得的远端文档，按原声明顺序交付混合候选。
// 参数说明：
// - ctx：来源展开、共同解码和本地证据复验的取消及期限。
// - remote：经原请求取得的实际远端文档，空位由原可选声明裁决。
// 返回：完整装配候选和文件、远端来源观察，错误不交付部分结果。
func (l *FileImportLoader) load(ctx context.Context, remote []RemoteImportDocument) (result *ImportedFiles, err error) {
	if l == nil || l.batch == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		l.observeFileImports(0, result != nil, err)
	}()
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	candidate, positions, err := l.expandImports(ctx)
	if err != nil {
		return nil, err
	}
	mixed, err := l.bindRemoteDocuments(ctx, positions, remote)
	if err != nil {
		return nil, err
	}
	files, err := l.batch.loadPlan(ctx, candidate.plan, func(index int, document *ParsedDocument) error {
		if index < len(l.batch.plan) {
			return nil
		}
		return validateImportedDocument(document)
	}, mixed)
	if err != nil {
		return nil, err
	}
	candidate.files = files
	candidate.sources = files.sources
	candidate.remote = mixed.observations
	// 候选合并后再复验实际文件、精确缺失和目录集合，不能只验证最初展开时的选择。
	if err := l.revalidate(ctx, candidate); err != nil {
		return nil, err
	}
	return candidate, nil
}

// expandImports 业务作用：在打开任何文件前完整确定有序清单，累计数量与名称额度覆盖所有通配组。
// 参数说明：
// - ctx：逐组目录扫描和路径准备的取消与期限。
// 返回：包含独立清单和目录观察的未读取候选及逐槽位置；任何展开或总容量失败不开始文件读取。
func (l *FileImportLoader) expandImports(ctx context.Context) (*ImportedFiles, []FileImportSource, error) {
	candidate := &ImportedFiles{
		owner:       l.id,
		plan:        append([]FileInput(nil), l.batch.plan...),
		directories: make([]*DirectorySnapshot, len(l.entries)),
		baseCount:   len(l.batch.plan),
		groups:      make([]fileImportGroup, len(l.entries)),
	}
	positions := make([]FileImportSource, len(candidate.plan))
	for index := range positions {
		positions[index] = FileImportSource{
			ImportIndex: -1,
			MatchIndex:  -1,
		}
	}
	count, names := l.reserved, l.nameBytes
	for index, entry := range l.entries {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if entry.kind == NacosImport {
			continue
		}
		candidate.groups[index] = fileImportGroup{
			path:     entry.pattern.path,
			format:   entry.format,
			optional: entry.optional,
			glob:     entry.pattern.glob,
		}
		paths := []string{entry.pattern.path}
		optional := entry.optional
		if directory := l.directories[index]; directory != nil {
			snapshot, err := directory.Scan(ctx)
			if err != nil {
				return nil, nil, err
			}
			candidate.directories[index] = snapshot
			paths = snapshot.expansion.paths
			if !mergeCharge(&count, len(paths), l.batch.merger.options.Sources) {
				return nil, nil, &ConfigError{kind: Limit}
			}
			for _, name := range paths {
				if !mergeCharge(&names, len(name), l.batch.merger.options.NameBytes) {
					return nil, nil, &ConfigError{kind: Limit}
				}
			}
			// optional 仅允许通配组零命中；已经选中的文件消失不能缩小本轮来源集合。
			optional = false
		}
		for match, name := range paths {
			format, err := importFileFormat(name)
			if err != nil {
				return nil, nil, err
			}
			candidate.plan = append(candidate.plan, FileInput{
				Path:     name,
				Format:   format,
				Optional: optional,
			})
			positions = append(positions, FileImportSource{
				ImportIndex: index,
				MatchIndex:  match,
			})
		}
	}
	return candidate, positions, nil
}

// validateImportedDocument 业务作用：阻止导入源改写决定其读取权限的引导控制段。
// 参数说明：
// - document：本地导入或远端来源的解析结果。
// 返回：不包含控制段时成功，任何出现均拒绝，后续覆盖不能恢复权限。
func validateImportedDocument(document *ParsedDocument) error {
	for _, key := range []string{"yml", "nacos", "secret_providers"} {
		if _, exists := document.tree[key]; exists {
			return &ConfigError{kind: Denied}
		}
	}
	return nil
}

// Revalidate 业务作用：复核同一加载器的完整文件和目录观察，阻止把来源变化当作旧候选仍有效。
// 参数说明：
// - ctx：完整复验的取消和期限。
// - candidate：本加载器成功交付的不可变候选。
// 返回：所有观察一致时成功；本轮文件读取共用独立的累计预算，不重解析、不合并或发布配置。
func (l *FileImportLoader) Revalidate(ctx context.Context, candidate *ImportedFiles) (err error) {
	if l == nil || l.batch == nil {
		return &ConfigError{kind: Invalid}
	}
	complete := false
	defer func() {
		l.observeFileImports(1, complete, err)
	}()
	err = l.revalidate(ctx, candidate)
	complete = err == nil
	return err
}

// revalidate 业务作用：为交付前门禁与显式复验统一实际文件、缺失路径及目录集合的观察顺序。
// 参数说明：
// - ctx：本轮复核边界的取消和期限。
// - candidate：同一 owner 的不可变文件清单和目录观察。
// 返回：先完成文件复核，再核对目录集合；任一失败停止，不保证返回后的文件系统不变。
func (l *FileImportLoader) revalidate(ctx context.Context, candidate *ImportedFiles) error {
	if ctx == nil || candidate == nil || candidate.owner != l.id || candidate.files == nil || len(candidate.directories) != len(l.entries) {
		return &ConfigError{kind: Invalid}
	}
	if err := l.batch.revalidatePlan(ctx, candidate.files, candidate.plan); err != nil {
		return err
	}
	for index, directory := range l.directories {
		if directory != nil {
			if err := directory.Revalidate(ctx, candidate.directories[index]); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// observeFileImports 业务作用：区分本地导入完整交付与后续复验，防止阶段成功替代整体完成。
// 参数说明：
// - phase：0为加载及交付前复验，1为显式复验。
// - complete：当前阶段实际成功完成。
// - err：正常返回的脱敏错误；未完成且无错误表示异常退出。
// 返回：输出固定有限的拒绝、恢复与完成事件，终态日志返回前调用仍承担责任。
func (l *FileImportLoader) observeFileImports(phase int, complete bool, err error) {
	operation := "file_import_load"
	if phase == 1 {
		operation = "file_import_revalidate"
	}
	if !complete {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := l.faults[phase][index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration file imports rejected", "operation", operation+"_reject", "owner_id", l.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range l.faults[phase] {
		if decision := l.faults[phase][index].Recovery(); decision.Emit {
			configLogger.Info("configuration file imports observed valid", "operation", operation+"_recovered", "owner_id", l.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration file imports completed", "operation", operation+"_complete", "owner_id", l.id, "declarations", len(l.entries))
}
