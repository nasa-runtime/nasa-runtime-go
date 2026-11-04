// Package nalog 提供 slog 日志、格式配置、滚动文件与异步输出。
// 文件输出句柄应由使用方关闭；普通日志不承担业务事务审计或可靠消息的持久责任。
package nalog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ────────────────────────────────────────────────────────────────────────────
// 运行期可热插的文件 writer 槽（info 全量 + error 仅 ERROR）
// ────────────────────────────────────────────────────────────────────────────
// Rust 用 tracing 一次性 init 三个 layer（控制台 + info 文件 + error 文件），文件 writer 初始指向
// 空槽（写丢弃），nacos 之后把真实 writer 原子塞进 ArcSwapOption 槽。Go 这里等价：
//   - 用一个 slog.Logger（默认 logger），底层是组合 handler；
//   - info/error 两个文件目标用 atomic.Pointer[asyncWriter] 当原子槽（对照 ArcSwapOption）；
//   - 槽为 nil → 写丢弃（只控制台）；塞入真实 writer → 同时落文件。
//
// 为什么用 atomic.Pointer 而非 mutex：写日志是热路径，原子 load 无锁，热替换也只是原子 store，
// 对齐 Rust 的无锁热替换语义。

var (
	// infoFileWriter info 文件 writer 槽（全量级别）。对照 Rust INFO_FILE_WRITER。
	infoFileWriter atomic.Pointer[asyncWriter]
	// errorFileWriter error 文件 writer 槽（仅 ERROR）。对照 Rust ERROR_FILE_WRITER。
	errorFileWriter atomic.Pointer[asyncWriter]
	// fileColor 文件 layer 是否上色（对照 FileLogConfig.Color / Rust FILE_COLOR）。
	// 控制台另由 stdout 是否 TTY 决定，与此无关。
	fileColor atomic.Bool

	// logPattern 运行期可热替换的输出 pattern 槽（对照 Rust LOG_PATTERN，被控制台/info/error 共用）。
	// nil → 用 defaultCompiledPattern（惰性编译一次）。
	logPattern atomic.Pointer[CompiledLogPattern]

	// levelVar 运行期级别热切（对照 Rust 的 reload handle）。SetLevel 调 levelVar.Set(...)。
	levelVar = new(slog.LevelVar)

	// consoleColor 控制台是否上色，在 Init 时按 stdout 是否 TTY 定（对照 Rust console_ansi）。
	consoleColor bool

	// initOnce 保证全局只初始化一次（对照 Rust tracing 全局 subscriber 只能 init 一次）。
	initOnce sync.Once

	defaultPatternOnce sync.Once
	defaultPatternVal  *CompiledLogPattern
)

// defaultCompiledPattern 惰性编译 DefaultLogPattern 一次（对照 Rust default_pattern + OnceLock）。
func defaultCompiledPattern() *CompiledLogPattern {
	defaultPatternOnce.Do(func() {
		p, err := Parse(DefaultLogPattern)
		if err != nil {
			panic("DefaultLogPattern must compile: " + err.Error())
		}
		defaultPatternVal = p
	})
	return defaultPatternVal
}

// currentPattern 取当前生效 pattern（槽空则默认）。
func currentPattern() *CompiledLogPattern {
	if p := logPattern.Load(); p != nil {
		return p
	}
	return defaultCompiledPattern()
}

// setLogPattern 运行期热替换全局输出 pattern（被 LogManager.Apply / applyConfig 提交）。
// 对照 Rust set_log_pattern。
func setLogPattern(p *CompiledLogPattern) {
	logPattern.Store(p)
}

// ── logback 默认值（对照 logback-spring.xml 的 property / Rust 常量）──
const (
	defaultMaxFileSize    int64 = 500 * 1024 * 1024       // maxFileSize=500MB
	defaultMaxHistoryDays int64 = 30                      // maxHistory=30
	defaultTotalSizeCap   int64 = 30 * 1024 * 1024 * 1024 // totalSizeCap=30GB
)

// FileLogConfig 文件日志配置（对照 logback RollingFileAppender + SizeAndTimeBasedRollingPolicy / Rust FileLogConfig）。
//
// Dir 对照 logback LOG_PATH；文件基名固定 info/error（对照两个 appender），业务无需传服务名。
type FileLogConfig struct {
	// Dir 日志目录（对照 logback LOG_PATH）。
	Dir string
	// MaxFileSize 单文件大小上限（字节），超过即滚动（对照 maxFileSize，默认 500MB）。
	MaxFileSize int64
	// MaxHistoryDays 归档保留天数，更早的归档删除（对照 maxHistory，默认 30）。
	MaxHistoryDays int64
	// TotalSizeCap 归档总量上限（字节），超出按最旧优先删除（对照 totalSizeCap，默认 30GB）。
	TotalSizeCap int64
	// CleanHistoryOnStart 启动时立即清理过期/超量历史（对照 cleanHistoryOnStart，默认 true）。
	CleanHistoryOnStart bool
	// SplitErrorFile 额外写一份仅 ERROR 的 error.log（对照 error appender + ThresholdFilter，默认 true）。
	SplitErrorFile bool
	// Color 文件内容是否带 ANSI 颜色（默认 false=纯文本，grep/wc 友好）。
	// 注意：控制台颜色与本项无关——控制台按 stdout 是否 TTY 自动上色。
	Color bool
}

// NewFileLogConfig 用 logback 默认参数构造（对照 Rust FileLogConfig::new）。
func NewFileLogConfig(dir string) *FileLogConfig {
	return &FileLogConfig{
		Dir:                 dir,
		MaxFileSize:         defaultMaxFileSize,
		MaxHistoryDays:      defaultMaxHistoryDays,
		TotalSizeCap:        defaultTotalSizeCap,
		CleanHistoryOnStart: true,
		SplitErrorFile:      true,
		Color:               false,
	}
}

// ── 链式覆盖（对照 Rust 的 with_* 方法；Go 用指针接收者就地改并返回自身以便链式）──

// mbToBytesSat MB→字节的饱和乘（对齐 Rust saturating_mul 与 YAML 解析路径的溢出守卫）：
// 超 int64 上界则饱和到 MaxInt64，不静默回绕成负/小值。
func mbToBytesSat(mb int64) int64 {
	const mul = 1024 * 1024
	const maxI64 = int64(1<<63 - 1)
	const minI64 = int64(-1 << 63)
	if mb > maxI64/mul {
		return maxI64
	}
	if mb < minI64/mul {
		return minI64
	}
	return mb * mul
}

// WithMaxFileSizeMB 单文件上限按 MB 设置。对照 logback maxFileSize / Rust with_max_file_size_mb。
func (c *FileLogConfig) WithMaxFileSizeMB(mb int64) *FileLogConfig {
	c.MaxFileSize = mbToBytesSat(mb)
	return c
}

// WithMaxHistoryDays 归档保留天数。对照 logback maxHistory。
func (c *FileLogConfig) WithMaxHistoryDays(days int64) *FileLogConfig {
	c.MaxHistoryDays = days
	return c
}

// WithTotalSizeCapMB 归档总量上限按 MB 设置。对照 logback totalSizeCap。
func (c *FileLogConfig) WithTotalSizeCapMB(mb int64) *FileLogConfig {
	c.TotalSizeCap = mbToBytesSat(mb)
	return c
}

// WithSplitErrorFile 是否写独立 error.log。
func (c *FileLogConfig) WithSplitErrorFile(b bool) *FileLogConfig {
	c.SplitErrorFile = b
	return c
}

// WithCleanHistoryOnStart 启动时清理历史。
func (c *FileLogConfig) WithCleanHistoryOnStart(b bool) *FileLogConfig {
	c.CleanHistoryOnStart = b
	return c
}

// WithColor 文件是否带 ANSI 颜色。对照 Rust with_color。
func (c *FileLogConfig) WithColor(color bool) *FileLogConfig {
	c.Color = color
	return c
}

// ────────────────────────────────────────────────────────────────────────────
// formatter handler（对照 Rust LogFormatter；委托给可热替换的 logPattern 槽）
// ────────────────────────────────────────────────────────────────────────────

// colorize 颜色来源：控制台固定（Always/Never，按 TTY 在 Init 时定）；文件读运行期 fileColor 槽。
// 对照 Rust enum Colorize。
type colorize int

const (
	colorAlways colorize = iota
	colorNever
	colorFileSlot
)

func (cz colorize) ansi() bool {
	switch cz {
	case colorAlways:
		return true
	case colorNever:
		return false
	default: // colorFileSlot
		return fileColor.Load()
	}
}

// patternHandler 是把 slog.Record 用当前 pattern 渲染成一行的 slog.Handler（对照 Rust LogFormatter + 一个 fmt::layer）。
// target 决定输出去向：控制台 / info 文件槽 / error 文件槽。
type handlerTarget int

const (
	targetConsole handlerTarget = iota
	targetInfoFile
	targetErrorFile
)

type patternHandler struct {
	target handlerTarget
	color  colorize
	// attrs/groups：slog 的 WithAttrs/WithGroup 链。本 formatter 不渲染结构化字段（对照 Rust
	// 只渲染 %msg，不把 span fields 拼进默认 pattern），故仅用 group 名拼成 logger 名。
	loggerName string
}

// Enabled 决定是否处理该级别。对照 Rust 的 EnvFilter（全局级别）+ error layer 的 filter_fn(ERROR)。
func (h *patternHandler) Enabled(_ context.Context, level slog.Level) bool {
	// 全局级别门槛（对照 root level / EnvFilter）。
	if level < levelVar.Level() {
		return false
	}
	// 当文件日志未开启/未配置（writer 槽为 nil）时，提前拦截以避免多余的渲染与拼接开销
	if h.target == targetInfoFile && infoFileWriter.Load() == nil {
		return false
	}
	// error 文件 layer 只放行 >= ERROR（对照 Rust error layer 的 ThresholdFilter ERROR）。
	if h.target == targetErrorFile && level < slog.LevelError {
		return false
	}
	if h.target == targetErrorFile && errorFileWriter.Load() == nil {
		return false
	}
	return true
}

// Handle 渲染并写出一条日志。对照 Rust format_event + 各 layer 的 writer。
func (h *patternHandler) Handle(_ context.Context, r slog.Record) error {
	rc := renderCtx{
		now:    r.Time,
		level:  Level(r.Level),
		logger: h.loggerName,
		msg:    h.buildMessage(r),
	}
	if rc.now.IsZero() {
		rc.now = time.Now()
	}
	// %line：slog.Record 带 PC，可解析源码行号（对照 Rust event.metadata().line()）。
	if r.PC != 0 {
		fs := runtimeCallerLine(r.PC)
		rc.line = fs
	}

	pattern := currentPattern()

	// 从缓存池获取 logBuffer，以 0 堆分配方式渲染日志
	lb := logBufferPool.Get().(*logBuffer)
	lb.buf = lb.buf[:0]
	defer logBufferPool.Put(lb)

	pattern.RenderTo(lb, rc, h.color.ansi())

	switch h.target {
	case targetConsole:
		// 控制台始终输出（对照 Rust STDOUT appender）。写 stdout。
		_, _ = os.Stdout.Write(lb.buf)
	case targetInfoFile:
		if w := infoFileWriter.Load(); w != nil {
			_, _ = w.Write(lb.buf)
		}
		// 槽空 → 丢弃（只控制台），对照 Rust EitherWriter::B(io::sink())。
	case targetErrorFile:
		if w := errorFileWriter.Load(); w != nil {
			_, _ = w.Write(lb.buf)
		}
	}
	return nil
}

// buildMessage 拼出 %msg 内容：消息体 + 结构化字段（key=value），对照 logback 默认把 message + 字段拼出。
func (h *patternHandler) buildMessage(r slog.Record) string {
	if r.NumAttrs() == 0 {
		return r.Message
	}
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		b.WriteByte(' ')
		b.WriteString(a.Key)
		b.WriteByte('=')
		b.WriteString(a.Value.String())
		return true
	})
	return b.String()
}

// WithAttrs：本 formatter 不在 pattern 里渲染持久 attrs（默认 pattern 无字段占位），
// 返回自身副本即可（保持 handler 链接口完整）。
func (h *patternHandler) WithAttrs(_ []slog.Attr) slog.Handler {
	cp := *h
	return &cp
}

// WithGroup：把 group 名拼进 loggerName（对照 %logger）。slog 的 WithGroup 常被用作 logger 命名。
func (h *patternHandler) WithGroup(name string) slog.Handler {
	cp := *h
	if name == "" {
		return &cp
	}
	if cp.loggerName == "" {
		cp.loggerName = name
	} else {
		cp.loggerName = cp.loggerName + "." + name
	}
	return &cp
}

// fanoutHandler 把一条日志同时分发给控制台 + info 文件 + error 文件三个 handler。
// 对照 Rust 把三个 layer 挂在同一 subscriber 上。
type fanoutHandler struct {
	handlers []slog.Handler
}

func (f *fanoutHandler) Enabled(ctx context.Context, level slog.Level) bool {
	// 只要任一子 handler 接收就处理（避免 ERROR-only 文件影响控制台/info 的判定）。
	for _, h := range f.handlers {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (f *fanoutHandler) Handle(ctx context.Context, r slog.Record) error {
	var firstErr error
	for _, h := range f.handlers {
		if h.Enabled(ctx, r.Level) {
			if err := h.Handle(ctx, r); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (f *fanoutHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	cp := &fanoutHandler{handlers: make([]slog.Handler, len(f.handlers))}
	for i, h := range f.handlers {
		cp.handlers[i] = h.WithAttrs(attrs)
	}
	return cp
}

func (f *fanoutHandler) WithGroup(name string) slog.Handler {
	cp := &fanoutHandler{handlers: make([]slog.Handler, len(f.handlers))}
	for i, h := range f.handlers {
		cp.handlers[i] = h.WithGroup(name)
	}
	return cp
}

// ────────────────────────────────────────────────────────────────────────────
// 公开入口
// ────────────────────────────────────────────────────────────────────────────

// Init 初始化全局日志（仅控制台，默认 info 级别）。对照 Rust init。
func Init() {
	InitWithDefault("info")
}

// InitWithDefault 初始化全局日志：Java/logback 风格 formatter + 默认级别过滤。
//
// 在 main 最早期调用（nacos 之前）。此时：
//   - 级别 = defaultFilter（可被 SetLevel 运行期重置）；
//   - info/error 文件 handler 已挂载但 writer 槽空 → 实际只输出控制台。
//
// 待 nacos 配置就绪后，再调用 SetLevel + EnableFileLogging 接入最终配置。
// 对照 Rust init_with_default。全局只生效一次（对照 tracing subscriber 只能 init 一次）。
func InitWithDefault(defaultFilter string) {
	initOnce.Do(func() {
		// 解析默认级别设进 levelVar（对照 Rust EnvFilter 初值）。
		if lv, ok := parseLevel(defaultFilter); ok {
			levelVar.Set(lv.slogLevel())
		} else {
			levelVar.Set(slog.LevelInfo)
		}

		// 控制台是否上色：stdout 是 TTY 才上色（对照 Rust console_ansi——颜色只在终端，
		// 重定向/管道时自动关，不会把转义码写进重定向文件）。
		consoleColor = isTerminal(os.Stdout)
		cz := colorNever
		if consoleColor {
			cz = colorAlways
		}

		handler := &fanoutHandler{
			handlers: []slog.Handler{
				// 控制台 layer（始终生效，对照 STDOUT appender；TTY 时彩色）。
				&patternHandler{target: targetConsole, color: cz},
				// info 文件 layer：全量级别（对照 info appender），writer 初始丢弃；颜色随 fileColor。
				&patternHandler{target: targetInfoFile, color: colorFileSlot},
				// error 文件 layer：仅 ERROR（对照 error appender + ThresholdFilter ERROR）。
				&patternHandler{target: targetErrorFile, color: colorFileSlot},
			},
		}
		slog.SetDefault(slog.New(handler))
	})
}

// SetLevel 把日志级别热切到最终配置（如 "info" 或 "info,my_app=debug"，per-target 部分会被忽略，见 parseLevel）。
// 对照 Rust set_level：调 levelVar.Set。在 Init 之前调用也安全（levelVar 始终存在），但建议 Init 后调。
func SetLevel(level string) {
	if lv, ok := parseLevel(level); ok {
		levelVar.Set(lv.slogLevel())
	} else {
		fmt.Fprintf(os.Stderr, "[log] invalid level '%s'\n", level)
	}
}

// Guard 接入文件日志的守卫。必须持有到进程结束并在退出时 Close()，否则缓冲日志丢失。
// 对照 Rust LogGuard（含若干 WorkerGuard）。
type Guard struct {
	writers []*asyncWriter
	closed  bool
	mu      sync.Mutex
}

// Close 关闭所有后台刷盘 worker，flush 缓冲。对照 Rust LogGuard 的 drop。幂等。
func (g *Guard) Close() {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.closed = true
	for _, w := range g.writers {
		_ = w.Close()
	}
}

// LogOpenError 接入文件日志的运行期打开错误（对照 Rust LogOpenError）。
type LogOpenError struct {
	// Appender 出错的 appender："info" 或 "error"；空表示 EmptyDir。
	Appender string
	// Dir 目标目录。
	Dir string
	// Err 底层 IO 错误；EmptyDir 时为 ErrEmptyDir。
	Err error
}

// ErrEmptyDir 目录为空字符串（对照 Rust LogOpenError::EmptyDir）。
var ErrEmptyDir = errors.New("log dir is empty")

func (e *LogOpenError) Error() string {
	if e.Appender == "" {
		return "log dir is empty"
	}
	return fmt.Sprintf("open %s log under '%s' failed: %v", e.Appender, e.Dir, e.Err)
}

func (e *LogOpenError) Unwrap() error { return e.Err }

// EnableFileLogging 按 logback 默认参数接入文件日志（info.log + error.log）。best-effort 版：
// path 为空 → 不接（返回 nil）；打开失败 → eprintln + 返回 nil。对照 Rust enable_file_logging。
func EnableFileLogging(path string) *Guard {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	return EnableFileLoggingWith(NewFileLogConfig(path))
}

// EnableFileLoggingWith 按完整配置接入文件日志。best-effort 版：失败 → eprintln + 返回 nil（全有或全无）。
// 对照 Rust enable_file_logging_with。
func EnableFileLoggingWith(cfg *FileLogConfig) *Guard {
	g, err := TryEnableFileLoggingWith(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[log] %v\n", err)
		return nil
	}
	emitFileLoggingEnabled(cfg) // 用当前全局 pattern 写状态行
	return g
}

// TryEnableFileLoggingWith 严格版：任一需要的文件打不开 → 返回 error，不改任何 writer 槽（避免半更新）；
// 全部就绪后才原子替换。对照 Rust try_enable_file_logging_with（审查 nlog 审 #1）。
//
// 关键语义复刻：
//   - 先把需要的 roller 全部打开，任一失败即返回 err，此时尚未触碰任何全局 writer 槽（不半更新）；
//   - 提交阶段才原子替换 info/error 槽；
//   - split_error=false 时必须把 ERROR 槽置空（覆盖旧槽），否则上一代 error writer 残留、继续往旧目录写；
//   - 不在此处写 "file logging enabled" 状态行（审查 #2）——交由调用方在 setLogPattern 之后经
//     emitFileLoggingEnabled 写，确保状态行也遵循新 pattern。
func TryEnableFileLoggingWith(cfg *FileLogConfig) (*Guard, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, &LogOpenError{Err: ErrEmptyDir}
	}

	// ── 准备阶段：先把 roller 全部打开，任一失败即返回 err（尚未触碰全局槽）──
	infoRoller, err := openRollingFile(cfg, "info")
	if err != nil {
		return nil, &LogOpenError{Appender: "info", Dir: cfg.Dir, Err: err}
	}
	infoNB := newAsyncWriter(infoRoller)

	var errorNB *asyncWriter
	if cfg.SplitErrorFile {
		errorRoller, err := openRollingFile(cfg, "error")
		if err != nil {
			// 准备阶段失败：把已经起来的 info worker 关掉，避免泄漏 goroutine（Rust 靠 Drop，Go 需显式）。
			_ = infoNB.Close()
			return nil, &LogOpenError{Appender: "error", Dir: cfg.Dir, Err: err}
		}
		errorNB = newAsyncWriter(errorRoller)
	}

	// ── 提交阶段：全部就绪，原子替换 writer 槽 ──
	// 文件是否上色（默认 false=纯文本，对照 Java 文件无转义码）；控制台另由 TTY 决定。
	fileColor.Store(cfg.Color)
	infoFileWriter.Store(infoNB)
	guard := &Guard{writers: []*asyncWriter{infoNB}}
	// 运行期重配置必须覆盖旧槽（审查 #1）：split_error=false 时清空 errorFileWriter，
	// 否则上一代 error writer 残留、继续往旧目录写。
	if errorNB != nil {
		errorFileWriter.Store(errorNB)
		guard.writers = append(guard.writers, errorNB)
	} else {
		errorFileWriter.Store(nil)
	}
	return guard, nil
}

// emitFileLoggingEnabled 写一条 "file logging enabled" 状态行（用当前全局 pattern）。
// 必须在 writer 接入 + pattern 提交之后调用（审查 #2），确保状态行也遵循新 pattern。
// 对照 Rust emit_file_logging_enabled。
func emitFileLoggingEnabled(cfg *FileLogConfig) {
	errPart := ""
	if cfg.SplitErrorFile {
		errPart = " + error.log"
	}
	slog.Info(fmt.Sprintf(
		"file logging enabled (post-nacos): %s/info.log%s (max_file_size=%dB, max_history_days=%d, total_size_cap=%dB, color=%t)",
		cfg.Dir, errPart, cfg.MaxFileSize, cfg.MaxHistoryDays, cfg.TotalSizeCap, cfg.Color,
	))
}

// DisableFileLogging 关闭文件日志，回到只控制台：清空 info/error 两个 writer 槽（此后文件 handler 写丢弃）。
// 对照 Rust disable_file_logging。调用方仍应 Close() 旧 Guard 以停止旧的后台刷盘 worker。
func DisableFileLogging() {
	infoFileWriter.Store(nil)
	errorFileWriter.Store(nil)
}
