package naml

import (
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// FileInput 是宿主声明的单份文件来源，不按扩展名或正文推测格式。
type FileInput struct {
	Path   string
	Format SourceFormat
	// Optional 只允许打开时明确不存在；权限、文件类型、内容和关闭错误仍拒绝。
	Optional bool
}

// FileLoader 借用固定目录能力并负责每次打开的文件；不关闭 root，不持有长期文件句柄或发布权。
// 可并发加载独立来源，使用后不可复制；每次调用独立使用单份预算。
type FileLoader struct {
	root       *os.Root
	json       *JSONDecoder
	yaml       *YAMLDecoder
	toml       *TOMLDecoder
	id         uint64
	faults     [2][len(configErrorKinds) + 3]nalog.EventGate
	closeFault nalog.EventGate
}

// FileDocument 保存同次完整读取的文档与证据，关闭成功后才交付。
type FileDocument struct {
	document *ParsedDocument
	evidence *FileEvidence
}

// FileEvidence 保存同次读取的文件身份和原文摘要，默认诊断不展开路径或内容指纹。
// 元数据与摘要仅是已观察事实，不能阻止后续写入或证明文件系统快照一致性。
type FileEvidence struct {
	owner  uint64
	path   string
	info   os.FileInfo
	digest [32]byte
}

var fileConfigFault nalog.EventGate

// NewFileLoader 业务作用：冻结单份预算并借用宿主已打开的目录权限，防止配置内容扩大来源范围。
// 参数说明：
// - root：宿主通过 os.OpenRoot 取得的能力，所有使用结束后由宿主关闭；不得传入未初始化的 Root。
// - options：读取和解码预算，零值使用默认。
// 返回：固定目录的加载器；nil root、不支持平台或非法预算拒绝，不打开来源或创建后台任务。
func NewFileLoader(root *os.Root, options DecodeOptions) (*FileLoader, error) {
	if root == nil || !fileAccessSupported {
		kind := Invalid
		if !fileAccessSupported {
			kind = Unsupported
		}
		if decision := fileConfigFault.Failure(); decision.Emit {
			configLogger.Error("configuration file loader rejected", "operation", "file_config", "reason", string(kind), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: kind}
	}
	json, err := NewJSONDecoder(options)
	if err != nil {
		return nil, err
	}
	yaml, err := NewYAMLDecoder(options)
	if err != nil {
		return nil, err
	}
	toml, err := NewTOMLDecoder(options)
	if err != nil {
		return nil, err
	}
	l := &FileLoader{
		root: root,
		json: json,
		yaml: yaml,
		toml: toml,
		id:   configSequence.Add(1),
	}
	if decision := fileConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration file loader observed valid", "operation", "file_config", "owner_id", l.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration file loader prepared", "operation", "file_prepare", "owner_id", l.id, "json_owner_id", json.id, "yaml_owner_id", yaml.base.id, "toml_owner_id", toml.base.id)
	return l, nil
}

// Load 业务作用：在固定根内读取稳定普通文件，实际关闭后严格解码并交付完整候选。
// 参数说明：
// - ctx：文件操作、读取和解析边界的取消与期限，不能强行终止已经进入的内核 I/O。
// - source：受信相对路径、显式格式与可选策略；路径不超过4096字节且必须为规范相对形式。
// 返回：完整文档与证据；仅可选来源打开时不存在返回 nil,nil，任何其它失败均不交付候选。
func (l *FileLoader) Load(ctx context.Context, source FileInput) (result *FileDocument, err error) {
	if l == nil || l.root == nil || l.json == nil || l.yaml == nil || l.toml == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return l.load(ctx, source, l.json.options)
}

// load 业务作用：将调用方收紧后的预算用于同次文件读取与解析，不改变共享加载器策略。
// 参数说明：
// - ctx：文件操作与解析边界的取消和期限。
// - source：显式路径、格式和可选策略。
// - options：已通过必要正容量门禁的本次单份限额。
// 返回：实际关闭后得到的完整文档或可选缺失；异常与日志责任由当前调用承担。
func (l *FileLoader) load(ctx context.Context, source FileInput, options DecodeOptions) (result *FileDocument, err error) {
	returned := false
	defer func() {
		l.observeFile(0, err, returned, result == nil)
	}()
	if ctx == nil {
		returned = true
		return nil, &ConfigError{kind: Invalid}
	}
	if err = checkFileInput(source); err != nil {
		returned = true
		return nil, err
	}
	body, evidence, calls, err := l.readFile(ctx, source.Path, options)
	if err != nil {
		returned = true
		var configured *ConfigError
		if source.Optional && errors.As(err, &configured) && configured.kind == Missing {
			return nil, nil
		}
		return nil, err
	}
	var document *ParsedDocument
	switch source.Format {
	case JSONSource:
		document, err = l.json.decode(ctx, body, options)
	case YAMLSource:
		document, err = l.yaml.decode(ctx, body, options)
	case TOMLSource:
		document, err = l.toml.decode(ctx, body, options)
	}
	returned = true
	if err != nil {
		return nil, err
	}
	document.report.SourceReads = calls
	return &FileDocument{
		document: document,
		evidence: evidence,
	}, nil
}

// checkFileInput 业务作用：在任何来源访问前拒绝未知格式、无界名称和非规范路径。
// 参数说明：
// - source：宿主给出的完整来源声明。
// 返回：声明可交给根能力裁决；不执行路径存在性或符号链接的竞态预检查。
func checkFileInput(source FileInput) error {
	if source.Format != JSONSource && source.Format != YAMLSource && source.Format != TOMLSource {
		return &ConfigError{kind: Unsupported}
	}
	if len(source.Path) > 4096 {
		return &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(source.Path) {
		return &ConfigError{kind: Encoding}
	}
	if !filepath.IsLocal(source.Path) || source.Path == "." || filepath.Clean(source.Path) != source.Path {
		return &ConfigError{kind: Denied}
	}
	if strings.ContainsFunc(source.Path, unicode.IsControl) {
		return &ConfigError{kind: Invalid}
	}
	return nil
}

// readFile 业务作用：以同一真实句柄读取有限正文，拒绝已观察到的内容身份变化并完成关闭。
// 参数说明：
// - ctx：每次来源操作前后检查的取消与期限。
// - path：已校验的根内路径，由 os.Root 在实际打开和复验时约束符号链接。
// - options：本次正来源字节与调用次数限额。
// 返回：完整正文、身份及调用数；所有退出路径关闭真实句柄，关闭失败丢弃结果并保留首要错误。
func (l *FileLoader) readFile(ctx context.Context, path string, options DecodeOptions) (body []byte, evidence *FileEvidence, calls int, err error) {
	if err = ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	file, openErr := openConfigFile(l.root, path)
	if openErr != nil {
		if err = ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		if errors.Is(openErr, fs.ErrNotExist) {
			return nil, nil, 0, l.missingFile(ctx, path)
		}
		return nil, nil, 0, fileIOError(openErr)
	}
	defer func() {
		// 关闭先于终态观察和候选交付；取消或解析失败不撤销已经取得的句柄责任。
		closeErr := file.Close()
		if closeErr != nil {
			body, evidence = nil, nil
			err = errors.Join(err, &ConfigError{kind: CloseFailed})
			if decision := l.closeFault.Failure(); decision.Emit {
				configLogger.Error("configuration file close failed", "operation", "file_close_reject", "owner_id", l.id, "reason", "close_failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		} else if decision := l.closeFault.Recovery(); decision.Emit {
			configLogger.Info("configuration file close observed complete", "operation", "file_close_recovered", "owner_id", l.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}()
	if err = ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	before, statErr := file.Stat()
	if statErr != nil {
		return nil, nil, 0, &ConfigError{kind: Unreadable}
	}
	// 只允许实际打开的普通文件，不能把路径预检结果当作句柄类型证明。
	if !before.Mode().IsRegular() {
		return nil, nil, 0, &ConfigError{kind: FileType}
	}
	if before.Size() < 0 || before.Size() > int64(options.SourceBytes) {
		return nil, nil, 0, &ConfigError{kind: Limit}
	}
	body, err = readBoundedSource(ctx, file, options, &calls)
	if err != nil {
		return nil, nil, calls, err
	}
	after, statErr := file.Stat()
	if statErr != nil {
		return nil, nil, calls, &ConfigError{kind: Unreadable}
	}
	if err = ctx.Err(); err != nil {
		return nil, nil, calls, err
	}
	current, statErr := l.root.Stat(path)
	// 路径已替换、撤走或不可复验时不能交付旧句柄的候选。
	if statErr != nil || !sameFileObservation(before, after) || !sameFileObservation(before, current) || int64(len(body)) != before.Size() {
		return nil, nil, calls, &ConfigError{kind: SourceChanged}
	}
	if err = ctx.Err(); err != nil {
		return nil, nil, calls, err
	}
	return body, &FileEvidence{
		owner:  l.id,
		path:   strings.Clone(path),
		info:   before,
		digest: sha256.Sum256(body),
	}, calls, nil
}

// missingFile 业务作用：在打开报告不存在后核对路径前缀，避免将已观察到的损坏链接当作可选缺失。
// 参数说明：
// - ctx：每段路径观察前的取消与期限。
// - path：已校验的有限规范路径。
// 返回：明确缺失为 Missing，损坏或越界链接为 Unreadable，路径已重新出现为 SourceChanged。
func (l *FileLoader) missingFile(ctx context.Context, path string) error {
	return missingPath(ctx, l.root, path)
}

// missingPath 业务作用：让文件与目录获取共用根内缺失裁决，拒绝把损坏链接当作可选缺失。
// 参数说明：
// - ctx：每段路径观察前的取消与期限。
// - root：固定目录能力，不通过全局路径重新访问。
// - path：已校验的有限规范路径。
// 返回：明确缺失为 Missing，损坏或越界链接为 Unreadable，路径已重新出现为 SourceChanged。
func missingPath(ctx context.Context, root *os.Root, path string) error {
	for end := 0; end <= len(path); end++ {
		if end < len(path) && path[end] != filepath.Separator {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		prefix := path[:end]
		info, err := root.Lstat(prefix)
		if err != nil {
			return fileIOError(err)
		}
		// 链接本身存在但目标无法读取不是允许忽略的缺失，不能改变来源优先级。
		if info.Mode()&os.ModeSymlink != 0 {
			if _, err := root.Stat(prefix); err != nil {
				return &ConfigError{kind: Unreadable}
			}
		}
	}
	return &ConfigError{kind: SourceChanged}
}

// sameFileObservation 业务作用：核对同一普通文件的身份、长度、模式和修改时刻。
// 参数说明：
// - before：读取前取得的不可变元数据。
// - after：后续句柄或路径观察。
// 返回：所有已保存证据一致；不证明没有恢复元数据的并发写入。
func sameFileObservation(before, after os.FileInfo) bool {
	return before != nil && after != nil && after.Mode().IsRegular() && os.SameFile(before, after) && before.Size() == after.Size() && before.Mode() == after.Mode() && before.ModTime().Equal(after.ModTime())
}

// fileIOError 业务作用：将文件系统错误裁决为固定类别，避免路径或操作系统正文泄漏。
// 参数说明：
// - err：打开或元数据访问产生的底层错误。
// 返回：不存在为 Missing，权限为 Denied，其余为 Unreadable，不保留原始错误链。
func fileIOError(err error) error {
	kind := Unreadable
	if errors.Is(err, fs.ErrNotExist) {
		kind = Missing
	} else if errors.Is(err, fs.ErrPermission) {
		kind = Denied
	}
	return &ConfigError{kind: kind}
}

// Revalidate 业务作用：重新读取并实际关闭原来源，拒绝已知身份、元数据或原文内容变化。
// 参数说明：
// - ctx：复验的取消和期限；已经进入的文件 I/O 仍由本次调用负责。
// - evidence：本加载器先前成功交付的证据，不接受其它加载器或零值证据。
// 返回：同次完整复验一致时成功；错误保持固定类别，不承诺复验返回后文件仍不变。
func (l *FileLoader) Revalidate(ctx context.Context, evidence *FileEvidence) (err error) {
	if l == nil || l.root == nil || l.json == nil {
		return &ConfigError{kind: Invalid}
	}
	_, err = l.revalidate(ctx, evidence, l.json.options)
	return err
}

// revalidate 业务作用：按本轮剩余读取额度复核证据，并向上层返回实际完整读取成本。
// 参数说明：
// - ctx：当前复验取消与期限。
// - evidence：同一加载器交付的有效证据。
// - options：已检查正来源与调用容量的本次限额。
// 返回：一致时给出原文字节和 Read 次数；失败报告为零，不重新解析或发布配置。
func (l *FileLoader) revalidate(ctx context.Context, evidence *FileEvidence, options DecodeOptions) (report DocumentReport, err error) {
	returned := false
	defer func() {
		l.observeFile(1, err, returned, false)
	}()
	if ctx == nil || evidence == nil || evidence.owner != l.id || evidence.info == nil {
		returned = true
		return DocumentReport{}, &ConfigError{kind: Invalid}
	}
	body, next, calls, err := l.readFile(ctx, evidence.path, options)
	returned = true
	if err != nil {
		return DocumentReport{}, err
	}
	// 摘要也参与裁决，长度和修改时刻相同不足以证明原文仍一致。
	if !sameFileObservation(evidence.info, next.info) || evidence.digest != next.digest {
		return DocumentReport{}, &ConfigError{kind: SourceChanged}
	}
	return DocumentReport{
		SourceBytes: len(body),
		SourceReads: calls,
	}, nil
}

// observeFile 业务作用：独立观察加载与复验，保留异常退出和终态日志的真实调用责任。
// 参数说明：
// - phase：固定阶段，0为加载、1为复验。
// - err：正常返回的脱敏错误。
// - returned：正文正常返回，false 表示 panic 或 Goexit。
// - missing：加载没有文档，只有正常成功时表示可选缺失。
// 返回：完成、可选缺失、取消及恢复 INFO，容量/期限/来源变化 WARN，其它拒绝 ERROR；无来源原文。
func (l *FileLoader) observeFile(phase int, err error, returned, missing bool) {
	operation := "file_load"
	if phase == 1 {
		operation = "file_revalidate"
	}
	if err != nil || !returned {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if returned {
			index, reason, level = classifyFailure(err)
		}
		if decision := l.faults[phase][index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration file rejected", "operation", operation+"_reject", "owner_id", l.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	// 缺失只证明本次可选跳过，不清除此前读取或复验失败的观察。
	if !missing {
		for index := range l.faults[phase] {
			if decision := l.faults[phase][index].Recovery(); decision.Emit {
				configLogger.Info("configuration file observed valid", "operation", operation+"_recovered", "owner_id", l.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}
	configLogger.Info("configuration file completed", "operation", operation+"_complete", "owner_id", l.id, "missing", missing)
}
