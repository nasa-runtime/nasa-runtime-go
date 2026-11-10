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
	"time"
)

var (
	initOnce           sync.Once
	defaultPatternOnce sync.Once
	defaultPatternVal  *CompiledLogPattern
	consoleFault       EventGate
	levelConfigFault   EventGate
)

type fileAdmission struct {
	writer *asyncWriter
	err    error
}

// defaultCompiledPattern 业务作用：复用固定默认格式，避免逐条日志重复解析。
// 参数说明: 无。
// 返回：只读格式对象；内置格式无法解析时拒绝继续初始化。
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

// 文件策略默认值与 nasa-runtime-rust/nalog 保持一致。
const (
	defaultMaxFileSize    int64 = 500 * 1024 * 1024       // maxFileSize=500MB
	defaultMaxHistoryDays int64 = 30                      // maxHistory=30
	defaultTotalSizeCap   int64 = 30 * 1024 * 1024 * 1024 // totalSizeCap=30GB
)

// FileLogConfig 定义文件大小、日期滚动和独立归档预算；活动文件基名固定为 info/error。
type FileLogConfig struct {
	// Dir 宿主独占的日志目录。
	Dir string
	// MaxFileSize 单文件大小上限（字节），超过即滚动（对照 maxFileSize，默认 500MB）。
	MaxFileSize int64
	// MaxHistoryDays 归档保留天数，更早的归档删除（对照 maxHistory，默认 30）。
	MaxHistoryDays int64
	// TotalSizeCap 归档总量上限（字节），超出按最旧优先删除（对照 totalSizeCap，默认 30GB）。
	TotalSizeCap int64
	// CleanHistoryOnStart 首次实际写入时清理过期或超量历史，默认 true。
	CleanHistoryOnStart bool
	// SplitErrorFile 额外写一份仅 ERROR 的 error.log（对照 error appender + ThresholdFilter，默认 true）。
	SplitErrorFile bool
	// Color 文件内容是否带 ANSI 颜色（默认 false=纯文本，grep/wc 友好）。
	// 注意：控制台颜色与本项无关——控制台按 stdout 是否 TTY 自动上色。
	Color bool
}

// NewFileLogConfig 业务作用：建立具有完整默认值的文件配置，供宿主显式调整。
// 参数说明：
// - dir：进程独占的日志目录。
// 返回：可修改的配置指针，尚未打开文件或启动后台循环。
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

// mbToBytesSat 业务作用：把 MiB 转为字节并避免整数回绕破坏容量约束。
// 参数说明：
// - mb：待转换的 MiB 数量。
// 返回：乘积超界时饱和到 int64 边界；调用方仍须验证合法范围。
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

// WithMaxFileSizeMB 业务作用：设置每个活动文件的滚动大小。
// 参数说明：
// - mb：单文件阈值，单位 MiB。
// 返回：修改当前配置并返回相同指针，不影响已启用实例。
func (c *FileLogConfig) WithMaxFileSizeMB(mb int64) *FileLogConfig {
	c.MaxFileSize = mbToBytesSat(mb)
	return c
}

// WithMaxHistoryDays 业务作用：设置历史归档保留天数。
// 参数说明：
// - days：保留天数，零表示按当前日期边界清理。
// 返回：修改当前配置并返回相同指针。
func (c *FileLogConfig) WithMaxHistoryDays(days int64) *FileLogConfig {
	c.MaxHistoryDays = days
	return c
}

// WithTotalSizeCapMB 业务作用：设置每类归档文件的独立字节预算。
// 参数说明：
// - mb：每类归档的总量上限，单位 MiB。
// 返回：修改当前配置并返回相同指针，活动文件不计入归档预算。
func (c *FileLogConfig) WithTotalSizeCapMB(mb int64) *FileLogConfig {
	c.TotalSizeCap = mbToBytesSat(mb)
	return c
}

// WithSplitErrorFile 业务作用：选择是否额外保存 ERROR 事件副本。
// 参数说明：
// - b：为 true 时启用独立 error.log。
// 返回：修改当前配置，info.log 仍接收全部通过过滤的事件。
func (c *FileLogConfig) WithSplitErrorFile(b bool) *FileLogConfig {
	c.SplitErrorFile = b
	return c
}

// WithCleanHistoryOnStart 业务作用：选择首次实际写入时是否清理历史归档。
// 参数说明：
// - b：为 true 时启用首次使用清理。
// 返回：修改当前配置，不会在配置准备阶段触发删除。
func (c *FileLogConfig) WithCleanHistoryOnStart(b bool) *FileLogConfig {
	c.CleanHistoryOnStart = b
	return c
}

// WithColor 业务作用：选择文本文件是否使用 ANSI 颜色。
// 参数说明：
// - color：文件着色开关，与控制台终端判定独立。
// 返回：修改当前配置并返回相同指针。
func (c *FileLogConfig) WithColor(color bool) *FileLogConfig {
	c.Color = color
	return c
}

// patternHandler 在同一次输出裁决中渲染并投递所有目标，派生 logger 共享全局配置。
type patternHandler struct {
	consoleColor bool
	loggerName   string
	groups       []string
	segments     []fieldSegment
}

// Enabled 业务作用：在构造正文前按当前级别预筛选日志。
// 参数说明：
// - ctx：日志调用上下文，此阶段不读取关联字段。
// - level：候选事件级别。
// 返回：当前配置是否接收；Handle 在实际投递前再次裁决，避免热更新穿透过滤。
func (h *patternHandler) Enabled(ctx context.Context, level slog.Level) bool {
	state := outputSnapshot()
	if state.filter == nil || h.loggerName != "" {
		return state.accepts(h.loggerName, level)
	}
	return state.filter.minimum != LevelOff && level >= state.filter.minimum.slogLevel()
}

// Handle 业务作用：用同一份配置渲染控制台与文件正文，并在撤销准入前完成多目标投递。
// 参数说明：
// - ctx：日志上下文，读取显式TaskID，不承担磁盘写入等待责任。
// - r：完整事件，调用期间属性保持稳定。
// 返回：控制台写入或文件受理失败；文件实际结果由 Guard 观察。
func (h *patternHandler) Handle(ctx context.Context, r slog.Record) error {
	taskID, _ := TaskID(ctx)
	// 属性可能执行调用方的格式化方法，必须在配置锁外求值，避免递归日志阻塞配置交接。
	attrs := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(attr slog.Attr) bool {
		attrs = append(attrs, attr)
		return true
	})
	segments := append(append([]fieldSegment(nil), h.segments...), fieldSegment{
		groups: h.groups,
		fields: freezeFields(attrs),
	})
	text, fields := encodeFields(segments)
	rc := renderCtx{
		now:    r.Time,
		level:  Level(r.Level),
		logger: h.loggerName,
		msg:    r.Message + text,
		taskID: taskID,
	}
	if rc.now.IsZero() {
		rc.now = time.Now()
	}
	if r.PC != 0 {
		target, line := runtimeCaller(r.PC)
		rc.line = line
		if rc.logger == "" {
			rc.logger = target
		}
	}
	console, admissions, err := h.route(rc, r.Message, fields, r.Level)
	// 文件准入已经裁决且输出读锁已释放，独立诊断不能递归持锁或推迟撤权。
	for _, admission := range admissions {
		if admission.writer != nil {
			reportLogCondition(&admission.writer.admission, "file_admission", admission.writer.source, LevelWarn, admission.err)
		}
	}
	if console != nil {
		_, consoleErr := os.Stdout.Write(console)
		err = errors.Join(err, consoleErr)
		reportLogCondition(&consoleFault, "console_write", "stdout", LevelError, consoleErr)
	}
	return err
}

// route 业务作用：在一个配置读锁内冻结全部目标正文并完成文件受理。
// 参数说明：
// - rc：已求值的格式上下文，不含调用方回调。
// - message：原始消息，JSON 不把属性拼入此字段。
// - fields：冻结的 JSON 属性对象。
// - level：事件级别，按最新配置复验。
// 返回：独立控制台正文与文件受理错误；不在配置锁内等待控制台设备。
func (h *patternHandler) route(rc renderCtx, message string, fields []byte, level slog.Level) ([]byte, [2]fileAdmission, error) {
	var admissions [2]fileAdmission
	outputs.RLock()
	defer outputs.RUnlock()
	state := outputs.current
	if !state.accepts(rc.logger, level) {
		return nil, admissions, nil
	}
	pattern := state.pattern
	if pattern == nil {
		pattern = defaultCompiledPattern()
	}
	console, err := renderEvent(rc, message, fields, pattern, state.format, h.consoleColor)
	if err != nil {
		return nil, admissions, err
	}
	if state.guard == nil {
		return console, admissions, nil
	}
	body := console
	if state.format != FormatJSON {
		body, err = renderEvent(rc, message, fields, pattern, state.format, state.color)
		if err != nil {
			return console, admissions, err
		}
	}
	var result error
	for i, writer := range state.guard.state.writers {
		if i > 0 && level < slog.LevelError {
			continue
		}
		_, err := writer.Write(body)
		admissions[i] = fileAdmission{
			writer: writer,
			err:    err,
		}
		result = errors.Join(result, err)
	}
	return console, admissions, result
}

// WithAttrs 业务作用：冻结持久属性并派生独立 logger，后续修改调用方对象不改变日志字段。
// 参数说明：
// - attrs：当前分组下的属性，LogValuer 和 JSON 编码在本次调用中求值。
// 返回：共享输出配置的独立 handler，属性字段在两种模式中均保留。
func (h *patternHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	cp := *h
	fields := freezeFields(attrs)
	if len(fields) != 0 {
		cp.segments = append(append([]fieldSegment(nil), h.segments...), fieldSegment{
			groups: h.groups,
			fields: fields,
		})
	}
	return &cp
}

// WithGroup 业务作用：为后续附加属性建立独立嵌套作用域，不改变 logger 来源。
// 参数说明：
// - name：分组名称，空值保持当前作用域。
// 返回：独立 handler，先前附加字段保留原作用域，原 logger 不受影响。
func (h *patternHandler) WithGroup(name string) slog.Handler {
	cp := *h
	if name != "" {
		cp.groups = append(append([]string(nil), h.groups...), name)
	}
	return &cp
}

// Init 业务作用：以 INFO 为启动默认值建立共享控制台入口，有效 RUST_LOG 可覆盖该默认值。
// 参数说明: 无。
// 返回：无返回值，多次调用仅首次安装全局 handler。
func Init() {
	InitWithDefault("info")
}

// InitWithDefault 业务作用：在应用启动早期安装控制台入口和可热更新的文件路由。
// 参数说明：
// - defaultFilter：没有有效 RUST_LOG 时使用的启动级别，非法值使用 INFO；严格配置使用 TryBootstrap。
// 返回：首次设置全局 slog；无效环境回退并记录分类告警，后续调用保持原实例和规则。
func InitWithDefault(defaultFilter string) {
	fallback, configErr := compileFilter(defaultFilter)
	if configErr != nil {
		fallback, _ = compileFilter("info")
	}
	filter, envErr := bootstrapEnvironmentFilter(fallback)
	if installDefaultHandler(filter) {
		// 完整规则先发布，诊断不持输出锁，也不把原始环境表达式写入旁路。
		reportLogCondition(&bootstrapDefaultFault, "bootstrap_default", "global", LevelWarn, configErr)
		reportLogCondition(&bootstrapEnvironmentFault, "bootstrap_environment", "global", LevelWarn, envErr)
	}
}

// SetLevel 业务作用：调整后续事件的日志级别，保留文件和格式配置。
// 参数说明：
// - level：级别表达式。
// 返回：无返回值；非法值保留旧配置并通过独立诊断报告。
func SetLevel(level string) {
	_ = TrySetLevel(level)
}

// TrySetLevel 业务作用：完整验证过滤表达式后原子替换运行规则。
// 参数说明：
// - expression：全局级别与目标前缀覆盖，最长匹配优先，相同目标最后一次定义生效。
// 返回：生效时为 nil；非法或不支持的表达式保留原规则，不输出表达式内容。
func TrySetLevel(expression string) error {
	filter, err := compileFilter(expression)
	if err != nil {
		reportLogCondition(&levelConfigFault, "level_update", "global", LevelWarn, err)
		return err
	}
	outputs.Lock()
	outputs.current.level = filter.root.slogLevel()
	outputs.current.filter = filter
	outputs.Unlock()
	reportLogCondition(&levelConfigFault, "level_update", "global", LevelWarn, nil)
	return nil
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

// Error 业务作用：描述文件目标准备失败的上下文。
// 参数说明: 无。
// 返回：包含目标、目录及底层原因的错误字符串，不表示旧输出已停止。
func (e *LogOpenError) Error() string {
	if e.Appender == "" {
		return "log dir is empty"
	}
	return fmt.Sprintf("open %s log under '%s' failed: %v", e.Appender, e.Dir, e.Err)
}

// Unwrap 业务作用：允许宿主识别文件准备失败的底层错误。
// 参数说明: 无。
// 返回：原始错误，供 errors.Is/As 分类。
func (e *LogOpenError) Unwrap() error {
	return e.Err
}

// EnableFileLogging 业务作用：使用默认配置接入文件输出并报告准备失败。
// 参数说明：
// - path：日志目录，空白表示不启用。
// 返回：成功返回关闭责任；空目录或失败返回 nil，失败另写独立诊断。
func EnableFileLogging(path string) *Guard {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	return EnableFileLoggingWith(NewFileLogConfig(path))
}

// EnableFileLoggingWith 业务作用：使用完整配置交接文件输出，并记录启用结果。
// 参数说明：
// - cfg：文件目录、滚动与分流配置。
// 返回：成功返回 guard；失败报告诊断并返回 nil。
func EnableFileLoggingWith(cfg *FileLogConfig) *Guard {
	g, err := TryEnableFileLoggingWith(cfg)
	if err != nil {
		return nil
	}
	emitFileLoggingEnabled(cfg) // 用当前全局 pattern 写状态行
	return g
}

// TryEnableFileLoggingWith 业务作用：串行交接进程文件输出，避免同目录存在两个实际写入 owner。
// 参数说明：
// - cfg：完整文件配置，调用期间保持稳定。
// 返回：新 guard；准备失败保留旧输出，交接等待旧文件真实退出，并发更新返回 ErrLogBusy。
func TryEnableFileLoggingWith(cfg *FileLogConfig) (*Guard, error) {
	if cfg == nil || strings.TrimSpace(cfg.Dir) == "" {
		reportLogCondition(&fileConfigFault, "config_apply", "global", LevelWarn, ErrEmptyDir)
		return nil, &LogOpenError{Err: ErrEmptyDir}
	}
	copyConfig := *cfg
	return replaceOutput(&copyConfig, nil)
}

// prepareFileLogging 业务作用：准备完整文件候选，不发布输出或提前滚动清理。
// 参数说明：
// - cfg：调用期间不变的文件配置。
// 返回：未获得输出权限的 guard；部分准备失败时先关闭已创建资源并保留收尾错误。
func prepareFileLogging(cfg *FileLogConfig) (*Guard, error) {
	return prepareFileLoggingAfter(cfg, nil)
}

// prepareFileLoggingAfter 业务作用：准备完整文件候选并绑定上一代退出证据，不发布输出或提前滚动清理。
// 参数说明：
// - cfg：冻结的文件配置，部分失败先回收已经打开的目标。
// - predecessor：新文件首次写入必须等待的全部旧文件责任，nil表示无前代。
// 返回：未发布的新guard；无记录的候选可独立关闭，不等待仍在服务的上一代。
func prepareFileLoggingAfter(cfg *FileLogConfig, predecessor *Guard) (*Guard, error) {
	infoRoller, err := openRollingFile(cfg, "info")
	if err != nil {
		return nil, &LogOpenError{
			Appender: "info",
			Dir:      cfg.Dir,
			Err:      err,
		}
	}
	info := newAsyncWriterAfter(infoRoller, asyncBufSize, asyncByteLimit, asyncRecordLimit, predecessor)
	writers := []*asyncWriter{info}
	if cfg.SplitErrorFile {
		errorRoller, err := openRollingFile(cfg, "error")
		if err != nil {
			// 候选未发布，先回收已创建目标，再把准备与收尾原因一起交给宿主。
			return nil, &LogOpenError{
				Appender: "error",
				Dir:      cfg.Dir,
				Err:      errors.Join(err, info.Close()),
			}
		}
		writers = append(writers, newAsyncWriterAfter(errorRoller, asyncBufSize, asyncByteLimit, asyncRecordLimit, predecessor))
	}
	return &Guard{state: &fileGuardState{writers: writers}}, nil
}

// emitFileLoggingEnabled 业务作用：在完整配置发布后记录文件输出已生效的重要事实。
// 参数说明：
// - cfg：已发布的文件配置。
// 返回：无返回值；事件沿新配置输出，不包含业务正文或连接凭据。
func emitFileLoggingEnabled(cfg *FileLogConfig) {
	For("nalog").Info("file logging enabled",
		"operation", "apply",
		"split_error_file", cfg.SplitErrorFile,
		"max_file_size", cfg.MaxFileSize,
		"max_history_days", cfg.MaxHistoryDays,
		"total_size_cap", cfg.TotalSizeCap,
		"color", cfg.Color,
	)
}

// DisableFileLogging 业务作用：撤销当前文件输出并开始持续排干，保留控制台日志。
// 参数说明: 无。
// 返回：不等待磁盘；宿主通过原 guard 等待真实结束，下一次文件启用也会等待旧 owner。
func DisableFileLogging() {
	detachOutput(nil)
}
