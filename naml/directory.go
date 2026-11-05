package naml

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// DirectoryOptions 固定缺失策略和真实名称读取调用额度，其它规模限额来自 FilePattern。
type DirectoryOptions struct {
	// Optional 只允许目录明确缺失或零命中；损坏链接、类型、读取、关闭或预算失败仍拒绝。
	Optional bool
	// ReadCalls 默认65536，包括最终 EOF 探测，负值拒绝。
	ReadCalls int
}

// DirectorySource 借用固定根和不可变模式，负责每次取得的目录句柄，不打开命中文件或创建监听任务。
// 可并发扫描独立快照，使用后不可复制；每轮独立使用模式及读取预算。
type DirectorySource struct {
	root       *os.Root
	pattern    *FilePattern
	options    DirectoryOptions
	id         uint64
	faults     [2][len(configErrorKinds) + 3]nalog.EventGate
	closeFault nalog.EventGate
}

// DirectoryReport 描述目录名称获取和纯匹配成本，不含目录或文件名。
type DirectoryReport struct {
	Pattern          PatternReport
	ReadCalls        int
	MissingDirectory bool
}

// DirectorySnapshot 是同次完整枚举的目录身份和命中集合，不能替代命中文件的内容证据。
type DirectorySnapshot struct {
	owner     uint64
	info      os.FileInfo
	expansion *PatternExpansion
	report    DirectoryReport
}

var directoryConfigFault nalog.EventGate

// NewDirectorySource 业务作用：固定根内目录模式、读取预算与缺失策略，不在准备阶段枚举来源。
// 参数说明：
// - root：宿主借出的已打开目录能力，全部使用结束后仍由宿主关闭。
// - pattern：NewFilePattern 产生的不可变规则，不接受 nil 或未初始化的值。
// - options：目录缺失及零命中策略、名称读取调用限额。
// 返回：独立扫描器；无效能力、模式、限额或不支持平台拒绝，不启动目录监听。
func NewDirectorySource(root *os.Root, pattern *FilePattern, options DirectoryOptions) (*DirectorySource, error) {
	kind := ErrorKind("")
	if root == nil || pattern == nil || pattern.filename == "" || pattern.options.Entries <= 0 || options.ReadCalls < 0 {
		kind = Invalid
	} else if !fileAccessSupported {
		kind = Unsupported
	}
	if kind != "" {
		if decision := directoryConfigFault.Failure(); decision.Emit {
			configLogger.Error("configuration directory source rejected", "operation", "directory_config", "reason", string(kind), "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, &ConfigError{kind: kind}
	}
	if options.ReadCalls == 0 {
		options.ReadCalls = 65536
	}
	result := &DirectorySource{
		root:    root,
		pattern: pattern,
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := directoryConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration directory source observed valid", "operation", "directory_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration directory source prepared", "operation", "directory_prepare", "owner_id", result.id, "pattern_owner_id", pattern.id)
	return result, nil
}

// Scan 业务作用：在固定根内完整枚举单个目录，真实关闭后交付有序匹配快照。
// 参数说明：
// - ctx：打开、名称读取、元数据复验和匹配边界的取消与期限，不能强行中断内核 I/O。
// 返回：完整快照；任何读取、类型、关闭或预算失败不返回部分结果，可选缺失保留明确观察。
func (s *DirectorySource) Scan(ctx context.Context) (result *DirectorySnapshot, err error) {
	if s == nil || s.root == nil || s.pattern == nil || s.options.ReadCalls <= 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		s.observeDirectory(0, result != nil, err)
	}()
	return s.scan(ctx)
}

// scan 业务作用：让初次扫描与集合复验共享同一读取、关闭和匹配规则。
// 参数说明：
// - ctx：本次完整获取的取消与期限。
// 返回：同次目录身份与有序命中，缺失目录不冒充存在的空目录；不打开任何命中文件。
func (s *DirectorySource) scan(ctx context.Context) (*DirectorySnapshot, error) {
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	names, info, calls, err := s.readDirectory(ctx)
	missing := false
	if err != nil {
		var configured *ConfigError
		if !s.options.Optional || !errors.As(err, &configured) || configured.kind != Missing {
			return nil, err
		}
		missing = true
	}
	expansion, err := s.pattern.ExpandNames(ctx, names)
	if err != nil {
		return nil, err
	}
	// 必需模式没有实际命中时拒绝，不能以有效空目录绕过完整来源要求。
	if len(expansion.paths) == 0 && !s.options.Optional {
		return nil, &ConfigError{kind: Missing}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &DirectorySnapshot{
		owner:     s.id,
		info:      info,
		expansion: expansion,
		report: DirectoryReport{
			Pattern:          expansion.report,
			ReadCalls:        calls,
			MissingDirectory: missing,
		},
	}, nil
}

// readDirectory 业务作用：以同一真实目录句柄逐项取得完整名称，在身份和元数据稳定时交付并完成关闭。
// 参数说明：
// - ctx：每次文件系统操作和名称读取前后检查的取消与期限。
// 返回：完整名称、目录元数据和真实读取次数；所有退出路径关闭句柄，关闭失败丢弃材料并保留首要错误。
func (s *DirectorySource) readDirectory(ctx context.Context) (names []string, info os.FileInfo, calls int, err error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	file, openErr := openConfigFile(s.root, s.pattern.directory)
	if openErr != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		if errors.Is(openErr, fs.ErrNotExist) {
			return nil, nil, 0, missingPath(ctx, s.root, s.pattern.directory)
		}
		return nil, nil, 0, fileIOError(openErr)
	}
	defer func() {
		// 目录句柄必须先关闭，再交给匹配和日志阶段；失败或撤销不解除已经取得的资源责任。
		if closeErr := file.Close(); closeErr != nil {
			names, info = nil, nil
			err = errors.Join(err, &ConfigError{kind: CloseFailed})
			if decision := s.closeFault.Failure(); decision.Emit {
				configLogger.Error("configuration directory close failed", "operation", "directory_close_reject", "owner_id", s.id, "reason", "close_failed", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		} else if decision := s.closeFault.Recovery(); decision.Emit {
			configLogger.Info("configuration directory close observed complete", "operation", "directory_close_recovered", "owner_id", s.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	before, statErr := file.Stat()
	if statErr != nil {
		return nil, nil, 0, &ConfigError{kind: Unreadable}
	}
	// 按实际打开的句柄确认目录，非阻塞打开只避免 FIFO 等待，不构成类型证明。
	if !before.IsDir() {
		return nil, nil, 0, &ConfigError{kind: FileType}
	}
	nameBytes := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, calls, err
		}
		if calls >= s.options.ReadCalls {
			return nil, nil, calls, &ConfigError{kind: Limit}
		}
		calls++
		// 只读取名称，避免条目元数据失败时被底层跳过；单项读取使超限判定最多多取得一个名称。
		next, readErr := file.Readdirnames(1)
		if err := ctx.Err(); err != nil {
			return nil, nil, calls, err
		}
		if len(next) > 1 || readErr != nil && readErr != io.EOF || len(next) == 0 && readErr == nil {
			return nil, nil, calls, &ConfigError{kind: Unreadable}
		}
		for _, name := range next {
			if len(names) >= s.pattern.options.Entries || len(name) > 4096 || !mergeCharge(&nameBytes, len(name), s.pattern.options.NameBytes) {
				return nil, nil, calls, &ConfigError{kind: Limit}
			}
			if !utf8.ValidString(name) {
				return nil, nil, calls, &ConfigError{kind: Encoding}
			}
			if name == "" || name == "." || name == ".." || strings.Contains(name, "/") || strings.ContainsFunc(name, unicode.IsControl) {
				return nil, nil, calls, &ConfigError{kind: Invalid}
			}
			names = append(names, strings.Clone(name))
		}
		if readErr == io.EOF {
			break
		}
	}
	after, statErr := file.Stat()
	if statErr != nil {
		return nil, nil, calls, &ConfigError{kind: Unreadable}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, calls, err
	}
	current, statErr := s.root.Stat(s.pattern.directory)
	// 已观察到目录换名、替换或枚举期间改变时，旧句柄的名称不能作为完整来源集合交付。
	if statErr != nil || !sameDirectoryObservation(before, after) || !sameDirectoryObservation(before, current) {
		return nil, nil, calls, &ConfigError{kind: SourceChanged}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, calls, err
	}
	return names, before, calls, nil
}

// sameDirectoryIdentity 业务作用：确认两个观察来自相同真实目录及权限模式，不以路径文本替代身份。
// 参数说明：
// - before：原完整枚举的目录元数据。
// - after：后续目录观察。
// 返回：两个有效目录的实际身份及模式一致时为 true，不判断文件名或正文。
func sameDirectoryIdentity(before, after os.FileInfo) bool {
	return before != nil && after != nil && before.IsDir() && after.IsDir() && os.SameFile(before, after) && before.Mode() == after.Mode()
}

// sameDirectoryObservation 业务作用：在一次枚举内部拒绝已知目录变化，避免交付明显跨越多个状态的名称列表。
// 参数说明：
// - before：枚举前的目录元数据。
// - after：枚举后句柄或声明路径的元数据。
// 返回：身份、模式、大小与修改时刻均一致；不证明没有恢复元数据的并发修改。
func sameDirectoryObservation(before, after os.FileInfo) bool {
	return sameDirectoryIdentity(before, after) && before.Size() == after.Size() && before.ModTime().Equal(after.ModTime())
}

// Revalidate 业务作用：重新完整枚举同一固定目录，拒绝目录身份或逻辑命中集合已知变化。
// 参数说明：
// - ctx：枚举、匹配及集合比较的取消与期限。
// - previous：本扫描器先前交付的有效快照。
// 返回：目录存在性、身份、模式和命中路径一致时成功；非命中项变化允许，不复验命中文件内容。
func (s *DirectorySource) Revalidate(ctx context.Context, previous *DirectorySnapshot) (err error) {
	if s == nil || s.root == nil || s.pattern == nil || s.options.ReadCalls <= 0 {
		return &ConfigError{kind: Invalid}
	}
	complete := false
	defer func() {
		s.observeDirectory(1, complete, err)
	}()
	if ctx == nil || previous == nil || previous.owner != s.id || previous.expansion == nil {
		return &ConfigError{kind: Invalid}
	}
	next, err := s.scan(ctx)
	if err != nil {
		return err
	}
	if previous.report.MissingDirectory != next.report.MissingDirectory || !next.report.MissingDirectory && !sameDirectoryIdentity(previous.info, next.info) {
		return &ConfigError{kind: SourceChanged}
	}
	if len(previous.expansion.paths) != len(next.expansion.paths) {
		return &ConfigError{kind: SourceChanged}
	}
	for index, name := range previous.expansion.paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name != next.expansion.paths[index] {
			return &ConfigError{kind: SourceChanged}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	complete = true
	return nil
}

// observeDirectory 业务作用：独立记录完整目录扫描与集合复验，异常退出不能冒充成功快照。
// 参数说明：
// - phase：固定阶段，0为扫描、1为复验。
// - complete：本阶段真实完成。
// - err：正常返回的脱敏错误，无错误且未完成表示异常退出。
// 返回：固定完成、拒绝和恢复事件，不输出目录或命中名；日志结束前调用保留责任。
func (s *DirectorySource) observeDirectory(phase int, complete bool, err error) {
	operation := "directory_scan"
	if phase == 1 {
		operation = "directory_revalidate"
	}
	if !complete {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := s.faults[phase][index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration directory rejected", "operation", operation+"_reject", "owner_id", s.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range s.faults[phase] {
		if decision := s.faults[phase][index].Recovery(); decision.Emit {
			configLogger.Info("configuration directory observed valid", "operation", operation+"_recovered", "owner_id", s.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration directory completed", "operation", operation+"_complete", "owner_id", s.id)
}
