package nalog

// 日志配置抽象：把应用侧 LogConfig → FileLogConfig 映射 + 默认值 + 单位解析 + 路径策略 + 启停/重配置
// 收敛到 nlog，业务只需声明 `Log nalog.LogConfig` 并用 yaml.v3 反序列化。nlog 不读 YAML/Nacos/env，
// 只消费已反序列化的 LogConfig。对照 Rust config.rs。

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// ────────────────────────────────────────────────────────────────────────────
// ByteSize：支持 "500MB"/"30GB"/纯字节数，1024 进制（对照 logback maxFileSize/totalSizeCap 写法 / Rust ByteSize）
// ────────────────────────────────────────────────────────────────────────────

// ByteSize 字节大小，支持 logback 风格单位字符串或纯字节整数反序列化（yaml.v3）。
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

// ParseByteSize 解析 "500MB"/"30GB"/"1048576"：纯数字=字节；单位大小写不敏感（B/KB/KIB/MB/MIB/GB/GIB，1024 进制）；
// 不支持小数（"1.5GB" → ErrInvalidSize，避免隐式舍入，对齐 Rust）；乘法溢出 → ErrSizeOverflow。
// 对照 Rust ByteSize::parse。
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

// UnmarshalYAML 自定义反序列化：接受字符串（"500MB"）或整数（字节数）。对照 Rust Deserialize for ByteSize。
func (b *ByteSize) UnmarshalYAML(value *yaml.Node) error {
	// 先尝试整数（纯字节）。
	var i int64
	if err := value.Decode(&i); err == nil {
		if i < 0 {
			return fmt.Errorf("%w: negative byte size: %d", ErrInvalidSize, i)
		}
		b.Bytes = i
		return nil
	}
	// 再尝试字符串单位。
	var s string
	if err := value.Decode(&s); err != nil {
		return fmt.Errorf("%w: not a byte-size string or integer", ErrInvalidSize)
	}
	bs, err := ParseByteSize(s)
	if err != nil {
		return err
	}
	*b = bs
	return nil
}

// ────────────────────────────────────────────────────────────────────────────
// LogConfigError / LogApplyError（对照 Rust 同名枚举）
// ────────────────────────────────────────────────────────────────────────────

// 日志配置解析/转换错误哨兵（对照 Rust LogConfigError 各变体）。
var (
	// ErrZeroMaxFileSize max_file_size == 0（会导致几乎每条日志都滚动）。
	ErrZeroMaxFileSize = errors.New("max_file_size must be > 0")
	// ErrZeroTotalSizeCap total_size_cap == 0（按 logback 拒绝）。
	ErrZeroTotalSizeCap = errors.New("total_size_cap must be > 0")
	// ErrNegativeMaxHistoryDays max_history_days < 0（按 logback 拒绝）。
	ErrNegativeMaxHistoryDays = errors.New("max_history_days must be >= 0")
	// ErrMissingAppName JavaDefault 路径策略但未提供 app_name。
	ErrMissingAppName = errors.New("JavaDefault path policy requires app_name")
	// ErrInvalidPattern pattern 解析失败（不静默退回默认）。
	ErrInvalidPattern = errors.New("invalid log pattern")
)

// ────────────────────────────────────────────────────────────────────────────
// LogConfig：应用侧可反序列化配置（对照 Java logging.* + nasa-utils logback property / Rust LogConfig）
// ────────────────────────────────────────────────────────────────────────────

// LogConfig 应用侧日志配置。直接把 YAML/Nacos 的 log: 段反序列化进来；nil 字段在 Resolve 时取 logback 默认值。
// 指针字段区分"未配（走默认）"与"明确配值"（对照 Rust 的 Option<...>）。
//
// YAML 字段名同时支持 snake_case 与 camelCase 别名（对照 Rust serde alias）：通过 UnmarshalYAML 手动处理，
// 因为 yaml.v3 的 tag 不支持多别名。
type LogConfig struct {
	// Level EnvFilter 表达式（等价 Java root level + per-package override）。默认 "info"，例 "info,my_app=debug"。
	Level string
	// Path 日志目录。非空 → 接 info.log/error.log；nil/空 → 按 MissingPathPolicy 处理。
	Path *string
	// MaxFileSizeMB 兼容旧 YAML：单文件上限，单位 MB。
	MaxFileSizeMB *int64
	// MaxFileSize logback 风格单文件上限 "500MB"/字节整数。与 MaxFileSizeMB 并存时本字段优先。
	MaxFileSize *ByteSize
	// TotalSizeCapMB 兼容旧 YAML：归档总量上限，单位 MB。
	TotalSizeCapMB *int64
	// TotalSizeCap logback 风格归档总量上限 "30GB"。与 TotalSizeCapMB 并存时本字段优先。
	TotalSizeCap *ByteSize
	// MaxHistoryDays 归档保留天数。nil → 30。
	MaxHistoryDays *int64
	// CleanHistoryOnStart 启动时清理历史。nil → true。
	CleanHistoryOnStart *bool
	// SplitErrorFile 是否写独立 error.log。nil → true。
	SplitErrorFile *bool
	// Color 文件是否带 ANSI 颜色。nil → false。
	Color *bool
	// Pattern logback 风格输出 pattern（对照 LOG_PATTERN）。nil → DefaultLogPattern。
	// 非法 pattern 在 Resolve 时返 ErrInvalidPattern，不静默退回默认。
	Pattern *string
}

// rawLogConfig 是 LogConfig 的 YAML 反序列化中间体：所有别名展开成独立字段，
// 再在 UnmarshalYAML 里收敛（yaml.v3 不支持单字段多别名，故手动桥接，对照 Rust serde alias）。
type rawLogConfig struct {
	Level string  `yaml:"level"`
	Path  *string `yaml:"path"`

	MaxFileSizeMB *int64 `yaml:"max_file_size_mb"`

	MaxFileSize   *ByteSize `yaml:"max_file_size"`
	MaxFileSizeCC *ByteSize `yaml:"maxFileSize"`

	TotalSizeCapMB *int64 `yaml:"total_size_cap_mb"`

	TotalSizeCap   *ByteSize `yaml:"total_size_cap"`
	TotalSizeCapCC *ByteSize `yaml:"totalSizeCap"`

	MaxHistoryDays   *int64 `yaml:"max_history_days"`
	MaxHistoryDaysCC *int64 `yaml:"maxHistory"`

	CleanHistoryOnStart   *bool `yaml:"clean_history_on_start"`
	CleanHistoryOnStartCC *bool `yaml:"cleanHistoryOnStart"`

	SplitErrorFile *bool `yaml:"split_error_file"`

	Color *bool `yaml:"color"`

	Pattern   *string `yaml:"pattern"`
	PatternA1 *string `yaml:"log_pattern"`
	PatternA2 *string `yaml:"logPattern"`
	PatternA3 *string `yaml:"LOG_PATTERN"`
}

// UnmarshalYAML 把 rawLogConfig 的多别名收敛进 LogConfig（snake_case / camelCase / 旧字段）。
// 别名优先级对照 Rust serde alias：snake_case 主字段优先，camelCase 为 alias（两者一般不并存）。
func (c *LogConfig) UnmarshalYAML(value *yaml.Node) error {
	var raw rawLogConfig
	if err := value.Decode(&raw); err != nil {
		return err
	}
	c.Level = raw.Level
	c.Path = raw.Path
	c.MaxFileSizeMB = raw.MaxFileSizeMB
	c.MaxFileSize = firstNonNilByteSize(raw.MaxFileSize, raw.MaxFileSizeCC)
	c.TotalSizeCapMB = raw.TotalSizeCapMB
	c.TotalSizeCap = firstNonNilByteSize(raw.TotalSizeCap, raw.TotalSizeCapCC)
	c.MaxHistoryDays = firstNonNilInt64(raw.MaxHistoryDays, raw.MaxHistoryDaysCC)
	c.CleanHistoryOnStart = firstNonNilBool(raw.CleanHistoryOnStart, raw.CleanHistoryOnStartCC)
	c.SplitErrorFile = raw.SplitErrorFile
	c.Color = raw.Color
	c.Pattern = firstNonNilStr(raw.Pattern, raw.PatternA1, raw.PatternA2, raw.PatternA3)
	return nil
}

func firstNonNilByteSize(vs ...*ByteSize) *ByteSize {
	for _, v := range vs {
		if v != nil {
			return v
		}
	}
	return nil
}
func firstNonNilInt64(vs ...*int64) *int64 {
	for _, v := range vs {
		if v != nil {
			return v
		}
	}
	return nil
}
func firstNonNilBool(vs ...*bool) *bool {
	for _, v := range vs {
		if v != nil {
			return v
		}
	}
	return nil
}
func firstNonNilStr(vs ...*string) *string {
	for _, v := range vs {
		if v != nil {
			return v
		}
	}
	return nil
}

// DefaultLogConfig 返回默认 LogConfig（level=info，其余 nil → Resolve 时取 logback 默认）。对照 Rust LogConfig::default。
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
	// PolicyJavaDefault 缺 path 且有 app_name = {default_log_root}/{app_name}（对齐 Java logback 默认）。
	PolicyJavaDefault
)

// LogContext 解析路径所需的运行上下文（应用名 / 默认根 / 缺失策略）。对照 Rust LogContext。
type LogContext struct {
	// AppName 应用名（对照 spring.application.name），JavaDefault 缺 path 时拼默认目录用。
	AppName string
	// DefaultLogRoot 默认日志根（对照 Java /usr/local/logs）。
	DefaultLogRoot string
	// MissingPathPolicy 缺失 path 的处理策略。
	MissingPathPolicy MissingPathPolicy
}

// ConsoleOnlyContext 缺 path = 只控制台（无 app_name）。对照 Rust LogContext::console_only / default。
func ConsoleOnlyContext() LogContext {
	return LogContext{DefaultLogRoot: "/usr/local/logs", MissingPathPolicy: PolicyConsoleOnly}
}

// JavaDefaultContext 对齐 Java：缺 path 落 {default_log_root}/{app_name}。对照 Rust LogContext::java_default。
func JavaDefaultContext(appName string) LogContext {
	return LogContext{AppName: appName, DefaultLogRoot: "/usr/local/logs", MissingPathPolicy: PolicyJavaDefault}
}

// WithAppNameContext 带 app_name 但保持只控制台缺省策略。对照 Rust LogContext::with_app_name。
func WithAppNameContext(appName string) LogContext {
	return LogContext{AppName: appName, DefaultLogRoot: "/usr/local/logs", MissingPathPolicy: PolicyConsoleOnly}
}

// WithDefaultLogRoot 覆盖默认日志根（测试常用临时目录）。对照 Rust with_default_log_root。
func (c LogContext) WithDefaultLogRoot(root string) LogContext {
	c.DefaultLogRoot = root
	return c
}

// WithMissingPathPolicy 覆盖缺失 path 策略。对照 Rust with_missing_path_policy。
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

// ResolvedLogConfig LogConfig 解析后的只读结果（便于打印/测试）。对照 Rust ResolvedLogConfig。
type ResolvedLogConfig struct {
	// Level 最终级别表达式。
	Level string
	// File 文件配置；nil = 只控制台。
	File *FileLogConfig
	// PathSource 目录来源。
	PathSource LogPathSource
	// Pattern 编译后的输出 pattern（nil pattern 字段时为 DefaultLogPattern 编译结果）。
	Pattern *CompiledLogPattern
}

// BootstrapLevel 启动期级别（Level 空 → "info"；返回 trim 后的值）。对照 Rust bootstrap_level。
func (c *LogConfig) BootstrapLevel() string {
	l := strings.TrimSpace(c.Level)
	if l == "" {
		return "info"
	}
	return l
}

// resolvePath 解析路径：(目录, 来源)；Disabled 时目录为 ""。对照 Rust resolve_path。
func (c *LogConfig) resolvePath(ctx *LogContext) (string, LogPathSource, error) {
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
		return "", PathDisabled, nil
	}
}

// resolvedMaxFileSize 解析单文件上限：MaxFileSize 优先于 MaxFileSizeMB，都无则默认；0 → 拒绝。对照 Rust resolved_max_file_size。
func (c *LogConfig) resolvedMaxFileSize() (int64, error) {
	var bytes int64
	switch {
	case c.MaxFileSize != nil:
		bytes = c.MaxFileSize.Bytes
	case c.MaxFileSizeMB != nil:
		mb := *c.MaxFileSizeMB
		if mb != 0 && mb > (1<<63-1)/(1024*1024) {
			return 0, fmt.Errorf("%w: %dMB", ErrSizeOverflow, mb)
		}
		bytes = mb * 1024 * 1024
	default:
		bytes = defaultMaxFileSize
	}
	if bytes == 0 {
		return 0, ErrZeroMaxFileSize
	}
	return bytes, nil
}

// resolvedTotalSizeCap 同上但针对总量上限。对照 Rust resolved_total_size_cap。
func (c *LogConfig) resolvedTotalSizeCap() (int64, error) {
	var bytes int64
	switch {
	case c.TotalSizeCap != nil:
		bytes = c.TotalSizeCap.Bytes
	case c.TotalSizeCapMB != nil:
		mb := *c.TotalSizeCapMB
		if mb != 0 && mb > (1<<63-1)/(1024*1024) {
			return 0, fmt.Errorf("%w: %dMB", ErrSizeOverflow, mb)
		}
		bytes = mb * 1024 * 1024
	default:
		bytes = defaultTotalSizeCap
	}
	if bytes == 0 {
		return 0, ErrZeroTotalSizeCap
	}
	return bytes, nil
}

// buildFileCfg 组装 FileLogConfig（含默认值 + 校验）。对照 Rust build_file_cfg。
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

// ResolveFile 解析为 *FileLogConfig（nil = 只控制台）。对照 Rust resolve_file。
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

// resolvePattern 编译输出 pattern（nil → DefaultLogPattern）；非法 → ErrInvalidPattern，不静默退回默认。
// 对照 Rust resolve_pattern。
func (c *LogConfig) resolvePattern() (*CompiledLogPattern, error) {
	s := DefaultLogPattern
	if c.Pattern != nil {
		s = *c.Pattern
	}
	p, err := Parse(s)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
	}
	return p, nil
}

// Resolve 解析为完整 ResolvedLogConfig（级别 + 文件配置 + 路径来源 + 编译 pattern）。对照 Rust resolve。
func (c *LogConfig) Resolve(ctx *LogContext) (*ResolvedLogConfig, error) {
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
		Level:      c.BootstrapLevel(),
		File:       file,
		PathSource: source,
		Pattern:    pattern,
	}, nil
}

// ────────────────────────────────────────────────────────────────────────────
// 运行期管理：LogManager（推荐）+ ApplyConfig（轻量）。对照 Rust LogManager / apply_config。
// ────────────────────────────────────────────────────────────────────────────

// LogManager 推荐的日志生命周期管理器：持有 Guard，封装 bootstrap / apply / disable（尤其配合 Nacos 热更新）。
// 必须持有到进程结束（并在退出时 Close），否则文件日志后台刷盘 worker 停止、缓冲日志丢失。对照 Rust LogManager。
type LogManager struct {
	guard *Guard
}

// TryBootstrap 早期启动（严格版）：先提交 boot 配置的 pattern（审查 #1——否则早期控制台仍用默认 pattern），
// 再仅初始化控制台（文件 writer 槽仍空）。pattern 非法 → error，不静默退默认。对照 Rust try_bootstrap。
func TryBootstrap(cfg *LogConfig) (*LogManager, error) {
	level := "info"
	if cfg != nil {
		p, err := cfg.resolvePattern()
		if err != nil {
			return nil, err
		}
		setLogPattern(p) // 早期控制台即用配置 pattern
		level = cfg.BootstrapLevel()
	}
	InitWithDefault(level)
	return &LogManager{}, nil
}

// Bootstrap 早期启动：仅初始化控制台。便捷 fail-fast 版，boot pattern 非法直接 panic。对照 Rust bootstrap。
func Bootstrap(cfg *LogConfig) *LogManager {
	m, err := TryBootstrap(cfg)
	if err != nil {
		panic("invalid bootstrap log config (pattern): " + err.Error())
	}
	return m
}

// Apply 最终配置生效：接入/关闭文件日志 + SetLevel。重复调用即热更新。对照 Rust LogManager::apply。
//
// 失败语义（审查 #1）：文件打开失败返回 error，不 Close 旧 guard、不改级别——即一次热更新到坏目录
// （权限/挂载/被文件占用）时，旧文件日志保持生效、调用方能看到失败。成功时才装新 writer（内部先全部
// 就绪再原子替换）+ Close 旧 guard + 切级别。
func (m *LogManager) Apply(cfg *LogConfig, ctx *LogContext) (*ResolvedLogConfig, error) {
	resolved, err := cfg.Resolve(ctx) // 含 pattern 编译失败 → err，不改任何状态
	if err != nil {
		return nil, err
	}
	if resolved.File != nil {
		newGuard, err := TryEnableFileLoggingWith(resolved.File) // 失败：旧 guard/级别/pattern 不变
		if err != nil {
			return nil, err
		}
		setLogPattern(resolved.Pattern) // 文件就绪后再提交 pattern
		SetLevel(resolved.Level)
		old := m.guard
		m.guard = newGuard
		emitFileLoggingEnabled(resolved.File) // pattern 提交后写状态行（审查 #2：首行也遵循新 pattern）
		if old != nil {
			old.Close() // 停旧后台 worker（新 worker 已接管 writer 槽）
		}
	} else {
		setLogPattern(resolved.Pattern)
		SetLevel(resolved.Level)
		DisableFileLogging()
		old := m.guard
		m.guard = nil
		if old != nil {
			old.Close()
		}
	}
	return resolved, nil
}

// DisableFile 手动关闭文件日志，回到只控制台。对照 Rust disable_file。
func (m *LogManager) DisableFile() {
	DisableFileLogging()
	old := m.guard
	m.guard = nil
	if old != nil {
		old.Close()
	}
}

// Close 关闭 manager 持有的 guard（进程退出时调用，flush 缓冲）。
func (m *LogManager) Close() {
	if m.guard != nil {
		m.guard.Close()
		m.guard = nil
	}
}

// ApplyConfig 轻量入口（不强制用 LogManager）：接入/关闭文件日志 + SetLevel，返回新 Guard（调用方须持有 + Close）。
// 失败语义同 LogManager.Apply。对照 Rust apply_config。
func ApplyConfig(cfg *LogConfig, ctx *LogContext) (*Guard, error) {
	resolved, err := cfg.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	if resolved.File != nil {
		guard, err := TryEnableFileLoggingWith(resolved.File)
		if err != nil {
			return nil, err
		}
		setLogPattern(resolved.Pattern)
		SetLevel(resolved.Level)
		emitFileLoggingEnabled(resolved.File)
		return guard, nil
	}
	setLogPattern(resolved.Pattern)
	SetLevel(resolved.Level)
	DisableFileLogging()
	return nil, nil
}
