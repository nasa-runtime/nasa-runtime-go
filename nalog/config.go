package nalog

// 应用配置先解析环境及属性占位符，再将 log 节点解码为 LogConfig。
// 本组件负责默认值、单位、路径策略与输出交接，不读取外部配置中心。

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"gopkg.in/yaml.v3"
)

// ────────────────────────────────────────────────────────────────────────────
// ByteSize 支持容量单位和纯字节数，单位按 1024 进制换算。
// ────────────────────────────────────────────────────────────────────────────

// ByteSize 表示字节容量，YAML 支持单位字符串或非负整数。
type ByteSize struct {
	Bytes int64
}

// ── ByteSize 解析错误（对照 Rust LogConfigError 的 InvalidSize/SizeOverflow）──
var (
	// ErrInvalidSize 非法 size 字符串（空、含小数、未知单位等）。
	ErrInvalidSize = errors.New("invalid size")
	// ErrSizeOverflow size 单位换算溢出。
	ErrSizeOverflow = errors.New("size overflow")
)

// ParseByteSize 业务作用：将配置容量转换为字节，拒绝小数和未知单位以避免隐式舍入。
// 参数说明：
// - input：整数或 B/KB/KiB/MB/MiB/GB/GiB 字符串，单位不区分大小写。
// 返回：成功给出字节数；非法格式或换算溢出返回错误。
func ParseByteSize(input string) (ByteSize, error) {
	s := strings.TrimSpace(input)
	// 找第一个非 ASCII 数字字符的位置，前面是数字、后面是单位（对照 Rust split_at）。
	split := len(s)
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			split = i
			break
		}
	}
	num := s[:split]
	unit := s[split:]
	if num == "" {
		return ByteSize{}, fmt.Errorf("%w: %q", ErrInvalidSize, input)
	}
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return ByteSize{}, fmt.Errorf("%w: %q", ErrSizeOverflow, input)
		}
		return ByteSize{}, fmt.Errorf("%w: %q", ErrInvalidSize, input)
	}
	var mult int64
	switch strings.ToUpper(strings.TrimSpace(unit)) {
	case "", "B":
		mult = 1
	case "KB", "KIB":
		mult = 1024
	case "MB", "MIB":
		mult = 1024 * 1024
	case "GB", "GIB":
		mult = 1024 * 1024 * 1024
	default:
		return ByteSize{}, fmt.Errorf("%w: %q", ErrInvalidSize, input)
	}
	// 溢出检查（对照 Rust checked_mul）。
	if n != 0 && mult != 0 {
		if n > (1<<63-1)/mult {
			return ByteSize{}, fmt.Errorf("%w: %q", ErrSizeOverflow, input)
		}
	}
	return ByteSize{Bytes: n * mult}, nil
}

// UnmarshalYAML 业务作用：只接受整数或容量字符串，避免浮点截断和字符串整数的隐式进制转换。
// 参数说明：
// - value：当前配置节点。
// 返回：成功更新接收者，类型或容量不合法时返回错误。
func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	node, err := resolveLogYAMLNode(value)
	if b == nil || err != nil || node.Kind != yaml.ScalarNode {
		return ErrInvalidSize
	}
	var candidate ByteSize
	switch node.Tag {
	case "!!int":
		var number uint64
		if err := node.Decode(&number); err != nil {
			return ErrInvalidSize
		}
		if number > 1<<63-1 {
			return ErrSizeOverflow
		}
		candidate.Bytes = int64(number)
	case "!!str":
		candidate, err = ParseByteSize(node.Value)
	default:
		return ErrInvalidSize
	}
	if err != nil {
		return err
	}
	*b = candidate
	return nil
}

// ────────────────────────────────────────────────────────────────────────────
// LogConfigError / LogApplyError（对照 Rust 同名枚举）
// ────────────────────────────────────────────────────────────────────────────

// 日志配置解析/转换错误哨兵（对照 Rust LogConfigError 各变体）。
var (
	ErrLogConfig    = errors.New("log configuration or path context missing")
	ErrInvalidLevel = errors.New("invalid log level filter")
	// ErrInvalidPathPolicy 表示上下文不是组件支持的缺失路径策略，不能据此静默禁用文件。
	ErrInvalidPathPolicy = errors.New("invalid missing log path policy")
	// ErrZeroMaxFileSize max_file_size == 0（会导致几乎每条日志都滚动）。
	ErrZeroMaxFileSize = errors.New("max_file_size must be > 0")
	// ErrZeroTotalSizeCap total_size_cap == 0（必须拒绝）。
	ErrZeroTotalSizeCap = errors.New("total_size_cap must be > 0")
	// ErrNegativeMaxHistoryDays max_history_days < 0（必须拒绝）。
	ErrNegativeMaxHistoryDays = errors.New("max_history_days must be >= 0")
	// ErrMissingAppName JavaDefault 路径策略但未提供 app_name。
	ErrMissingAppName = errors.New("JavaDefault path policy requires app_name")
	// ErrInvalidPattern pattern 解析失败（不静默退回默认）。
	ErrInvalidPattern = errors.New("invalid log pattern")
)

// ────────────────────────────────────────────────────────────────────────────
// LogConfig 与 nasa-runtime-rust 的 log 节点共享字段与容量单位。
// ────────────────────────────────────────────────────────────────────────────

// LogConfig 应用侧日志配置。直接把 YAML/Nacos 的 log: 段反序列化进来；nil 字段在 Resolve 时取组件默认值。
// 指针字段区分"未配（走默认）"与"明确配值"（对照 Rust 的 Option<...>）。
//
// YAML 字段名同时支持 snake_case 与 camelCase 别名（对照 Rust serde alias）：通过 UnmarshalYAML 手动处理，
// 因为 yaml.v3 的 tag 不支持多别名。
type LogConfig struct {
	// Format 选择 nasa 或 json；空值使用 nasa，属于 Go 的格式扩展。
	Format Format
	// Level 日志级别表达式。默认 "info"，可使用命名目标覆盖。
	Level string
	// Path 日志目录。非空 → 接 info.log/error.log；nil/空 → 按 MissingPathPolicy 处理。
	Path *string
	// MaxFileSizeMB 兼容旧 YAML：单文件上限，单位 MB。
	MaxFileSizeMB *int64
	// MaxFileSize 带单位的单文件上限 "500MB"/字节整数。与 MaxFileSizeMB 并存时本字段优先。
	MaxFileSize *ByteSize
	// TotalSizeCapMB 兼容旧 YAML：归档总量上限，单位 MB。
	TotalSizeCapMB *int64
	// TotalSizeCap 带单位的归档总量上限 "30GB"。与 TotalSizeCapMB 并存时本字段优先。
	TotalSizeCap *ByteSize
	// MaxHistoryDays 归档保留天数。nil → 30。
	MaxHistoryDays *int64
	// CleanHistoryOnStart 启动时清理历史。nil → true。
	CleanHistoryOnStart *bool
	// SplitErrorFile 是否写独立 error.log。nil → true。
	SplitErrorFile *bool
	// Color 文件是否带 ANSI 颜色。nil → false。
	Color *bool
	// Pattern 文本输出 pattern。nil → DefaultLogPattern。
	// 非法 pattern 在 Resolve 时返 ErrInvalidPattern，不静默退回默认。
	Pattern *string
}

// DefaultLogConfig 业务作用：建立 INFO 级别与默认文件策略的应用配置。
// 参数说明: 无。
// 返回：尚未解析的配置，未显式设置的字段在 Resolve 时采用默认值。
func DefaultLogConfig() LogConfig {
	return LogConfig{Level: "info"}
}

// ────────────────────────────────────────────────────────────────────────────
// 路径策略 / 解析结果（对照 Rust MissingPathPolicy / LogContext / ResolvedLogConfig）
// ────────────────────────────────────────────────────────────────────────────

// MissingPathPolicy 缺失 Path 时的策略。
type MissingPathPolicy int

const (
	// PolicyConsoleOnly 缺 path = 不接文件，只控制台。
	PolicyConsoleOnly MissingPathPolicy = iota
	// PolicyJavaDefault 缺 path 且有 app_name = {default_log_root}/{app_name}。
	PolicyJavaDefault
)

// LogContext 解析路径所需的运行上下文（应用名 / 默认根 / 缺失策略）。对照 Rust LogContext。
type LogContext struct {
	// AppName 应用名，PolicyJavaDefault 缺 path 时用于生成默认目录。
	AppName string
	// DefaultLogRoot 默认日志根，缺省为 /usr/local/logs。
	DefaultLogRoot string
	// MissingPathPolicy 缺失 path 的处理策略。
	MissingPathPolicy MissingPathPolicy
}

// ConsoleOnlyContext 业务作用：选择缺少路径时只输出控制台的应用策略。
// 参数说明: 无。
// 返回：独立上下文，不创建目录或文件。
func ConsoleOnlyContext() LogContext {
	return LogContext{
		DefaultLogRoot:    "/usr/local/logs",
		MissingPathPolicy: PolicyConsoleOnly,
	}
}

// JavaDefaultContext 业务作用：选择缺少路径时使用应用名生成目录的兼容策略。
// 参数说明：
// - appName：应用名称，实际解析时不得为空白。
// 返回：默认根为 /usr/local/logs 的上下文，尚未验证路径。
func JavaDefaultContext(appName string) LogContext {
	return LogContext{
		AppName:           appName,
		DefaultLogRoot:    "/usr/local/logs",
		MissingPathPolicy: PolicyJavaDefault,
	}
}

// WithAppNameContext 业务作用：提供应用名同时保留缺少路径只输出控制台的策略。
// 参数说明：
// - appName：宿主应用名称。
// 返回：独立上下文，不隐式启用文件。
func WithAppNameContext(appName string) LogContext {
	return LogContext{
		AppName:           appName,
		DefaultLogRoot:    "/usr/local/logs",
		MissingPathPolicy: PolicyConsoleOnly,
	}
}

// WithDefaultLogRoot 业务作用：设置应用目录策略所用的根路径。
// 参数说明：
// - root：宿主指定的日志根目录。
// 返回：更新后的上下文副本，不改变原值。
func (c LogContext) WithDefaultLogRoot(root string) LogContext {
	c.DefaultLogRoot = root
	return c
}

// WithMissingPathPolicy 业务作用：明确配置未提供目录时的输出策略。
// 参数说明：
// - p：只控制台或按应用名生成目录。
// 返回：更新后的上下文副本。
func (c LogContext) WithMissingPathPolicy(p MissingPathPolicy) LogContext {
	c.MissingPathPolicy = p
	return c
}

// LogPathSource 解析得到的日志目录来源。对照 Rust LogPathSource。
type LogPathSource int

const (
	// PathExplicit 来自 cfg.Path。
	PathExplicit LogPathSource = iota
	// PathJavaDefault 来自 JavaDefault 拼接的默认目录。
	PathJavaDefault
	// PathDisabled 无文件日志（只控制台）。
	PathDisabled
)

// ResolvedLogConfig 是已经解析默认值的独立结果，不得修改其中的编译格式。
type ResolvedLogConfig struct {
	filter *levelFilter
	// Format 冻结的事件编码模式。
	Format Format
	// Level 最终级别表达式。
	Level string
	// File 文件配置；nil = 只控制台。
	File *FileLogConfig
	// PathSource 目录来源。
	PathSource LogPathSource
	// Pattern 编译后的输出 pattern（nil pattern 字段时为 DefaultLogPattern 编译结果）。
	Pattern *CompiledLogPattern
}

// BootstrapLevel 业务作用：确定应用启动时的默认日志级别表达式。
// 参数说明: 无。
// 返回：非空配置去除首尾空白；空接收者或未配置时返回 info，合法性由配置解析检查。
func (c *LogConfig) BootstrapLevel() string {
	if c == nil {
		return "info"
	}
	l := strings.TrimSpace(c.Level)
	if l == "" {
		return "info"
	}
	return l
}

// resolvePath 业务作用：按显式目录和缺失路径策略确定文件输出位置。
// 参数说明：
// - ctx：应用名、默认根与缺失路径策略。
// 返回：目录及来源；只控制台时目录为空，空配置/上下文、未知策略或缺少必要应用名时返回错误。
func (c *LogConfig) resolvePath(ctx *LogContext) (string, LogPathSource, error) {
	if c == nil || ctx == nil {
		return "", PathDisabled, ErrLogConfig
	}
	if ctx.MissingPathPolicy != PolicyConsoleOnly && ctx.MissingPathPolicy != PolicyJavaDefault {
		// 未知策略不能被显式目录暂时掩盖，否则后续移除路径时会无声丢失文件输出。
		return "", PathDisabled, ErrInvalidPathPolicy
	}
	if c.Path != nil {
		p := strings.TrimSpace(*c.Path)
		if p != "" {
			return p, PathExplicit, nil
		}
	}
	switch ctx.MissingPathPolicy {
	case PolicyConsoleOnly:
		return "", PathDisabled, nil
	case PolicyJavaDefault:
		// app_name 缺失或空白都视为缺失（空服务名不应悄悄落到根目录）。
		name := strings.TrimSpace(ctx.AppName)
		if name == "" {
			return "", PathDisabled, ErrMissingAppName
		}
		dir := strings.TrimRight(ctx.DefaultLogRoot, "/") + "/" + name
		return dir, PathJavaDefault, nil
	default:
		return "", PathDisabled, ErrInvalidPathPolicy
	}
}

// resolvedMaxFileSize 业务作用：按字节字段、兼容 MiB 字段和默认值确定单文件阈值。
// 参数说明: 无。
// 返回：1..MaxInt64 的有效字节容量；负值、零或换算溢出返回错误。
func (c *LogConfig) resolvedMaxFileSize() (int64, error) {
	var bytes int64
	switch {
	case c.MaxFileSize != nil:
		bytes = c.MaxFileSize.Bytes
	case c.MaxFileSizeMB != nil:
		mb := *c.MaxFileSizeMB
		if mb < 0 {
			return 0, ErrInvalidSize
		}
		if mb != 0 && mb > (1<<63-1)/(1024*1024) {
			return 0, fmt.Errorf("%w: %dMB", ErrSizeOverflow, mb)
		}
		bytes = mb * 1024 * 1024
	default:
		bytes = defaultMaxFileSize
	}
	if bytes < 0 {
		return 0, ErrInvalidSize
	}
	if bytes == 0 {
		return 0, ErrZeroMaxFileSize
	}
	return bytes, nil
}

// resolvedTotalSizeCap 业务作用：确定每类历史归档的字节预算。
// 参数说明: 无。
// 返回：1..MaxInt64 的有效字节容量；负值、零或换算溢出返回错误，活动文件不计入此值。
func (c *LogConfig) resolvedTotalSizeCap() (int64, error) {
	var bytes int64
	switch {
	case c.TotalSizeCap != nil:
		bytes = c.TotalSizeCap.Bytes
	case c.TotalSizeCapMB != nil:
		mb := *c.TotalSizeCapMB
		if mb < 0 {
			return 0, ErrInvalidSize
		}
		if mb != 0 && mb > (1<<63-1)/(1024*1024) {
			return 0, fmt.Errorf("%w: %dMB", ErrSizeOverflow, mb)
		}
		bytes = mb * 1024 * 1024
	default:
		bytes = defaultTotalSizeCap
	}
	if bytes < 0 {
		return 0, ErrInvalidSize
	}
	if bytes == 0 {
		return 0, ErrZeroTotalSizeCap
	}
	return bytes, nil
}

// buildFileCfg 业务作用：合并缺省值并验证文件保留策略。
// 参数说明：
// - dir：已经确定的日志目录。
// 返回：独立文件配置；容量或保留天数不合法时返回错误，不打开文件。
func (c *LogConfig) buildFileCfg(dir string) (*FileLogConfig, error) {
	maxHistoryDays := defaultMaxHistoryDays
	if c.MaxHistoryDays != nil {
		maxHistoryDays = *c.MaxHistoryDays
	}
	if maxHistoryDays < 0 {
		return nil, fmt.Errorf("%w: got %d", ErrNegativeMaxHistoryDays, maxHistoryDays)
	}
	mfs, err := c.resolvedMaxFileSize()
	if err != nil {
		return nil, err
	}
	tsc, err := c.resolvedTotalSizeCap()
	if err != nil {
		return nil, err
	}
	clean := true
	if c.CleanHistoryOnStart != nil {
		clean = *c.CleanHistoryOnStart
	}
	split := true
	if c.SplitErrorFile != nil {
		split = *c.SplitErrorFile
	}
	color := false
	if c.Color != nil {
		color = *c.Color
	}
	return &FileLogConfig{
		Dir:                 dir,
		MaxFileSize:         mfs,
		MaxHistoryDays:      maxHistoryDays,
		TotalSizeCap:        tsc,
		CleanHistoryOnStart: clean,
		SplitErrorFile:      split,
		Color:               color,
	}, nil
}

// ResolveFile 业务作用：为只需要文件设置的宿主解析目录与保留策略。
// 参数说明：
// - ctx：应用名称与路径策略。
// 返回：文件配置；只控制台时为 nil，空接收者或上下文返回 ErrLogConfig，不创建资源。
func (c *LogConfig) ResolveFile(ctx *LogContext) (*FileLogConfig, error) {
	dir, _, err := c.resolvePath(ctx)
	if err != nil {
		return nil, err
	}
	if dir == "" {
		return nil, nil
	}
	return c.buildFileCfg(dir)
}

// resolvePattern 业务作用：编译候选文本格式，避免非法格式进入生效配置。
// 参数说明: 无。
// 返回：只读格式对象；非法 pattern 返回 ErrInvalidPattern，不回退掩盖错误。
func (c *LogConfig) resolvePattern() (*CompiledLogPattern, error) {
	s := DefaultLogPattern
	if c.Pattern != nil {
		s = *c.Pattern
	}
	p, err := Parse(s)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPattern, err)
	}
	return p, nil
}

// Resolve 业务作用：在创建文件前验证应用日志配置并冻结默认值与格式。
// 参数说明：
// - ctx：路径来源与应用名，不得为空。
// 返回：独立配置值或参数错误；不打开文件、不改变运行输出。
func (c *LogConfig) Resolve(ctx *LogContext) (*ResolvedLogConfig, error) {
	if c == nil || ctx == nil {
		return nil, ErrLogConfig
	}
	filter, err := compileFilter(c.BootstrapLevel())
	if err != nil {
		return nil, err
	}
	format, err := resolveFormat(c.Format)
	if err != nil {
		return nil, err
	}
	dir, source, err := c.resolvePath(ctx)
	if err != nil {
		return nil, err
	}
	var file *FileLogConfig
	if dir != "" {
		file, err = c.buildFileCfg(dir)
		if err != nil {
			return nil, err
		}
	}
	pattern, err := c.resolvePattern()
	if err != nil {
		return nil, err
	}
	return &ResolvedLogConfig{
		filter:     filter,
		Format:     format,
		Level:      c.BootstrapLevel(),
		File:       file,
		PathSource: source,
		Pattern:    pattern,
	}, nil
}

// LogManager 持有本次安装的文件责任；复制句柄共享管理状态，关闭旧 manager 不影响新 owner。
type LogManager struct {
	state *logManagerState
}

type logManagerState struct {
	mu     sync.Mutex
	guard  atomic.Pointer[Guard]
	closed bool
	// pending 保留尚未完成Release的唯一候选；关闭不能越过其文件或日志责任。
	pending *PreparedLogConfig
}

// TryBootstrap 业务作用：验证启动格式和默认级别，再按环境覆盖裁决控制台规则。
// 参数说明：
// - cfg：启动配置；nil 使用默认值，此阶段不打开文件。
// 返回：可应用完整配置的 manager；非法启动参数或不支持的环境过滤模型不改变现有输出，普通环境语法错误回退并告警。
func TryBootstrap(cfg *LogConfig) (*LogManager, error) {
	if cfg == nil {
		value := DefaultLogConfig()
		cfg = &value
	}
	pattern, err := cfg.resolvePattern()
	if err != nil {
		return nil, err
	}
	format, err := resolveFormat(cfg.Format)
	if err != nil {
		return nil, err
	}
	filter, err := compileFilter(cfg.BootstrapLevel())
	if err != nil {
		return nil, err
	}
	filter, envErr := bootstrapEnvironmentFilter(filter)
	if errors.Is(envErr, ErrUnsupportedFilter) {
		// 无对应事件模型时严格启动不能声称环境过滤已经生效，也不能部分安装其它启动字段。
		reportLogCondition(&bootstrapEnvironmentFault, "bootstrap_environment", "global", LevelWarn, envErr)
		return nil, envErr
	}
	installDefaultHandler(filter)
	outputs.Lock()
	outputs.current.pattern = pattern
	outputs.current.format = format
	outputs.current.level = filter.root.slogLevel()
	outputs.current.filter = filter
	outputs.Unlock()
	reportLogCondition(&bootstrapDefaultFault, "bootstrap_default", "global", LevelWarn, nil)
	reportLogCondition(&bootstrapEnvironmentFault, "bootstrap_environment", "global", LevelWarn, envErr)
	return &LogManager{state: &logManagerState{}}, nil
}

// Bootstrap 业务作用：为要求无效启动配置立即终止的宿主创建日志 manager。
// 参数说明：
// - cfg：启动配置；nil 使用默认值。
// 返回：可用 manager；非法配置 panic，需显式处理失败时使用 TryBootstrap。
func Bootstrap(cfg *LogConfig) *LogManager {
	m, err := TryBootstrap(cfg)
	if err != nil {
		panic("invalid bootstrap log config: " + err.Error())
	}
	return m
}

// Apply 业务作用：完整准备配置后串行排干旧文件，再发布格式、级别和全部输出目标。
// 参数说明：
// - cfg：完整候选配置，调用期间保持稳定。
// - ctx：路径缺失策略与应用名称，调用期间保持稳定。
// 返回：生效配置；准备失败保留旧配置，关闭失败保留控制台，忙或已关闭时拒绝更新。
func (m *LogManager) Apply(cfg *LogConfig, ctx *LogContext) (*ResolvedLogConfig, error) {
	if m == nil || m.state == nil {
		return nil, ErrLogClosed
	}
	if !m.state.mu.TryLock() {
		return nil, ErrLogBusy
	}
	defer m.state.mu.Unlock()
	if m.state.closed {
		return nil, ErrLogClosed
	}
	// 尚未释放的候选拥有文件准备或回收责任，不能从兼容入口绕过该名额。
	if m.state.pending != nil {
		return nil, ErrLogBusy
	}
	resolved, err := cfg.Resolve(ctx)
	if err != nil {
		reportLogCondition(&fileConfigFault, "config_apply", "global", LevelWarn, err)
		return nil, err
	}
	guard, err := replaceOutput(resolved.File, resolved)
	if err != nil {
		return nil, err
	}
	m.state.guard.Store(guard)
	if resolved.File != nil {
		emitFileLoggingEnabled(resolved.File)
	}
	return resolved, nil
}

// DisableFile 业务作用：停止本 manager 持有的文件并等待排干，保持控制台与再次应用能力。
// 参数说明: 无。
// 返回：无返回值；已知关闭失败保留在 Snapshot 中，不撤下其它 manager 的新输出。
func (m *LogManager) DisableFile() {
	if m == nil || m.state == nil {
		return
	}
	m.lockAfterCandidate()
	defer m.state.mu.Unlock()
	m.state.guard.Load().Close()
}

// CloseContext 业务作用：永久停止本 manager 的更新与文件准入，并限时观察真实关闭。
// 参数说明：
// - ctx：本次等待预算，超时后可以重复调用；不允许从自身写入循环内等待。
// 返回：真实关闭结果；忙时未受理关闭，超时仍由原 guard 持有排干责任。
func (m *LogManager) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return ErrLogContext
	}
	if m == nil || m.state == nil {
		return nil
	}
	if !m.state.mu.TryLock() {
		return ErrLogBusy
	}
	defer m.state.mu.Unlock()
	// 候选仍负责旧文件及结果日志；忙时不受理关闭，须先由原持有者完成Release。
	if m.state.pending != nil {
		return ErrLogBusy
	}
	// 先禁止新配置再停止文件准入，等待超时不能重新开放已经关闭的 manager。
	m.state.closed = true
	return m.state.guard.Load().CloseContext(ctx)
}

// Close 业务作用：为进程退出提供持续等待文件收尾的兼容入口。
// 参数说明: 无。
// 返回：无返回值；并发更新结束后停止本 manager，失败可通过 Snapshot 观察。
func (m *LogManager) Close() {
	if m == nil || m.state == nil {
		return
	}
	m.lockAfterCandidate()
	defer m.state.mu.Unlock()
	m.state.closed = true
	m.state.guard.Load().Close()
}

// lockAfterCandidate 业务作用：让无期限兼容关闭入口等待当前候选真实释放，不在manager锁内阻止Release。
// 参数说明: 无。
// 返回：持有manager锁且没有待释放候选；调用者负责解锁，候选必须由其原持有者继续Release。
func (m *LogManager) lockAfterCandidate() {
	for {
		m.state.mu.Lock()
		if m.state.pending == nil {
			return
		}
		done := m.state.pending.done
		m.state.mu.Unlock()
		<-done
	}
}

// Snapshot 业务作用：观察本 manager 最近一次成功安装的文件责任。
// 参数说明: 无。
// 返回：各目标的独立快照；可观察关闭失败，不代表其它 manager 的输出状态。
func (m *LogManager) Snapshot() FileLogSnapshot {
	if m == nil || m.state == nil {
		return (*Guard)(nil).Snapshot()
	}
	return m.state.guard.Load().Snapshot()
}

// ApplyConfig 业务作用：无需 manager 时完整准备并串行交接进程输出。
// 参数说明：
// - cfg：完整候选配置，调用期间保持稳定。
// - ctx：路径解析上下文。
// 返回：新文件 guard，控制台配置返回 nil；失败不表示旧文件已经全部成功关闭。
func ApplyConfig(cfg *LogConfig, ctx *LogContext) (*Guard, error) {
	resolved, err := cfg.Resolve(ctx)
	if err != nil {
		reportLogCondition(&fileConfigFault, "config_apply", "global", LevelWarn, err)
		return nil, err
	}
	guard, err := replaceOutput(resolved.File, resolved)
	if err == nil && resolved.File != nil {
		emitFileLoggingEnabled(resolved.File)
	}
	return guard, err
}
