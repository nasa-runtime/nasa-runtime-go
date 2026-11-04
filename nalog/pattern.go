// Package nalog —— NASA 日志（对照 Rust nlog / Java nasa-utils 的 logback-spring.xml）。
//
// 用 Go 标准库 log/slog 复刻 Rust 的 tracing + tracing-subscriber 模型：
//   - 自定义 slog.Handler = formatter（PatternLayout 风格，对照 Rust LogFormatter）；
//   - slog.LevelVar = 运行期级别热切（对照 Rust 的 reload handle）；
//   - 原子 writer 槽（atomic.Pointer）= Rust 的 ArcSwapOption writer 热替换；
//   - 自建 channel + goroutine 异步刷盘 = Rust tracing-appender non_blocking + WorkerGuard；
//   - RollingFile 纯 os 调用按天 + 按大小滚动 + maxHistory/totalSizeCap 清理 = Rust RollingFile。
//
// 本文件实现 logback LOG_PATTERN 子集的解析（Parse）+ 渲染（Render），照搬 Rust pattern.rs：
//
//	%d{...} %highlight([%-5level]) %magenta([%thread]) %cyan(%logger{30}[%line]) - %msg%n
//
// 仅实现当前 XML 用到的子集（%d{}/%d/%level/%-5level/%thread/%logger{N}/%line/%msg/%n/%%/
// %highlight/%magenta/%cyan）；未知 %xxx 直接报错，不静默忽略。
package nalog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultLogPattern 默认 pattern（逐字对照 Rust DEFAULT_LOG_PATTERN / logback-spring.xml 的 LOG_PATTERN）。
// 当 LogConfig.Pattern 为 nil（未配置）时使用。
const DefaultLogPattern = "%d{yyyy-MM-dd HH:mm:ss.SSS} %highlight([%-5level]) %magenta([%thread]) %cyan(%logger{30}[%line]) - %msg%n"

// defaultDatePattern 默认日期格式（对照 XML；bare %d 用），对照 Rust DEFAULT_DATE_PATTERN。
const defaultDatePattern = "yyyy-MM-dd HH:mm:ss.SSS"

// ── 颜色（对照 logback %highlight/%magenta/%cyan，逐字对照 Rust 的 ANSI 常量）──
const (
	cReset   = "\x1b[0m"
	cMagenta = "\x1b[35m"
	cCyan    = "\x1b[36m"
)

// levelColor：按级别给 %highlight 上色，逐字对照 Rust level_color。
// ERROR 粗红 / WARN 黄 / INFO 蓝 / DEBUG 青 / TRACE 暗。
func levelColor(level Level) string {
	switch level {
	case LevelError:
		return "\x1b[1;31m" // 粗红
	case LevelWarn:
		return "\x1b[33m" // 黄
	case LevelInfo:
		return "\x1b[34m" // 蓝
	case LevelDebug:
		return "\x1b[36m" // 青
	case LevelTrace:
		return "\x1b[2m" // 暗
	default:
		return "\x1b[34m"
	}
}

// ── pattern 解析错误（对照 Rust LogPatternError 各变体）──
// 用哨兵 error + 包装信息表达；调用方可用 errors.Is 判定类型。
var (
	// ErrUnknownConversion 未知转换符 %xxx。
	ErrUnknownConversion = errors.New("unknown conversion")
	// ErrUnclosedDate %d{ 未闭合。
	ErrUnclosedDate = errors.New("unclosed %d{...}")
	// ErrUnclosedWrapper %highlight(/%magenta(/%cyan( 未闭合。
	ErrUnclosedWrapper = errors.New("unclosed wrapper")
	// ErrInvalidLoggerLength %logger{...} 内非数字或未闭合。
	ErrInvalidLoggerLength = errors.New("invalid %logger length")
	// ErrUnsupportedDatePattern 不支持的 Java 日期 token（超出 yyyy/MM/dd/HH/mm/ss/SSS 子集）。
	ErrUnsupportedDatePattern = errors.New("unsupported date token")
	// ErrEmptyWrapper 空 wrapper，如 %highlight()。
	ErrEmptyWrapper = errors.New("empty wrapper")
)

// itemKind 是 pattern token 的种类（对照 Rust PatternItem 枚举）。
type itemKind int

const (
	kindLiteral itemKind = iota
	kindDate             // 已映射为 Go 参考布局串
	kindLevel            // 含左对齐 / 宽度（仅 level 支持）
	kindThread
	kindLogger
	kindLine
	kindMessage
	kindNewline
	kindHighlight
	kindMagenta
	kindCyan
)

type logBuffer struct {
	buf []byte
}

func (lb *logBuffer) WriteString(s string) (int, error) {
	lb.buf = append(lb.buf, s...)
	return len(s), nil
}

func (lb *logBuffer) Write(p []byte) (int, error) {
	lb.buf = append(lb.buf, p...)
	return len(p), nil
}

var logBufferPool = sync.Pool{
	New: func() any {
		return &logBuffer{buf: make([]byte, 0, 512)}
	},
}

type abbrevKey struct {
	target string
	maxLen int
	hasMax bool
}

var (
	abbrevCache   = make(map[abbrevKey]string)
	abbrevCacheMu sync.RWMutex
	spaces        = []byte("                                ") // 32 spaces
)

func writeSpaces(b *logBuffer, n int) {
	if n <= 0 {
		return
	}
	if n <= len(spaces) {
		b.Write(spaces[:n])
	} else {
		for i := 0; i < n; i++ {
			b.Write([]byte{' '})
		}
	}
}

// patternItem 是一个编译后的 token。
// 对照 Rust 的 enum PatternItem：不同种类用不同字段承载参数，
// children 仅用于三个 wrapper（Highlight/Magenta/Cyan）。
type patternItem struct {
	kind      itemKind
	literal   string        // kindLiteral / kindDate（Date 存映射后的 Go 布局）
	leftAlign bool          // kindLevel：%-5level 的左对齐
	width     int           // kindLevel：宽度（0 = 无）
	hasWidth  bool          // kindLevel：是否指定了宽度
	maxLen    int           // kindLogger：%logger{N} 的 N（0 = 无）
	hasMaxLen bool          // kindLogger：是否指定了 N
	children  []patternItem // wrapper 的子序列
}

// CompiledLogPattern 是编译后的 pattern（token 序列），可热替换。
// 对照 Rust CompiledLogPattern / logback 编码后的 encoder。
type CompiledLogPattern struct {
	items []patternItem
}

// renderCtx 携带渲染一条日志所需的全部上下文（对照 Rust render 时从 event/ctx 取的字段）。
// Go 无线程名概念，thread 字段恒为 "unnamed"（见下方 Render 注释）。
type renderCtx struct {
	now    time.Time
	level  Level
	logger string // 对照 Rust target / Java logger 名
	line   int
	msg    string
}

// Parse 解析 pattern 字符串为 CompiledLogPattern；未知/非法 token 返回 error。
// 对照 Rust CompiledLogPattern::parse。
func Parse(s string) (*CompiledLogPattern, error) {
	p := &parser{chars: []rune(s)}
	items, err := p.parseSeq(false)
	if err != nil {
		return nil, err
	}
	return &CompiledLogPattern{items: items}, nil
}

// Render 渲染一条事件到字符串。ansi 决定 %highlight/%magenta/%cyan 是否输出 ANSI 转义。
// 对照 Rust CompiledLogPattern::render（Rust 写入 Writer，这里写入 strings.Builder 再返回）。
func (c *CompiledLogPattern) Render(rc renderCtx, ansi bool) string {
	lb := logBufferPool.Get().(*logBuffer)
	lb.buf = lb.buf[:0]
	defer logBufferPool.Put(lb)
	c.RenderTo(lb, rc, ansi)
	return string(lb.buf)
}

// RenderTo 渲染一条事件到 logBuffer。
func (c *CompiledLogPattern) RenderTo(b *logBuffer, rc renderCtx, ansi bool) {
	renderItems(c.items, b, rc, ansi)
}

// renderItems 渲染一段 token 序列，对照 Rust render_items。
func renderItems(items []patternItem, b *logBuffer, rc renderCtx, ansi bool) {
	for i := range items {
		it := &items[i]
		switch it.kind {
		case kindLiteral:
			b.WriteString(it.literal)
		case kindNewline:
			b.Write([]byte{'\n'})
		case kindMessage:
			b.WriteString(rc.msg)
		case kindDate:
			// it.literal 已是 Go 参考布局；用事件时间渲染，利用 AppendFormat 零分配。
			b.buf = rc.now.AppendFormat(b.buf, it.literal)
		case kindThread:
			// Go 无线程名概念（goroutine 无名）——这是与 Rust %thread（取 OS 线程名）的天然差异，
			// 统一渲染为 "unnamed"，对照 Rust 在无名时的 fallback。
			b.WriteString("unnamed")
		case kindLine:
			b.buf = strconv.AppendInt(b.buf, int64(rc.line), 10)
		case kindLogger:
			if it.hasMaxLen {
				b.WriteString(abbreviateTarget(rc.logger, it.maxLen, true))
			} else {
				b.WriteString(abbreviateTarget(rc.logger, 0, false))
			}
		case kindLevel:
			s := rc.level.String()
			switch {
			case it.hasWidth && it.leftAlign:
				// %-Nlevel：左对齐宽度填充（仅 level 支持），对照 Rust "{s:<w$}"。
				if len(s) < it.width {
					b.WriteString(s)
					writeSpaces(b, it.width-len(s))
				} else {
					b.WriteString(s)
				}
			case it.hasWidth:
				// %Nlevel：右对齐宽度填充，对照 Rust "{s:>w$}"。
				if len(s) < it.width {
					writeSpaces(b, it.width-len(s))
					b.WriteString(s)
				} else {
					b.WriteString(s)
				}
			default:
				b.WriteString(s)
			}
		case kindHighlight:
			renderWrapped(it.children, b, rc, ansi, levelColor(rc.level))
		case kindMagenta:
			renderWrapped(it.children, b, rc, ansi, cMagenta)
		case kindCyan:
			renderWrapped(it.children, b, rc, ansi, cCyan)
		}
	}
}

// renderWrapped 渲染 wrapper：ansi 时前后包 ANSI 转义码，否则裸渲染。对照 Rust render_wrapped。
func renderWrapped(children []patternItem, b *logBuffer, rc renderCtx, ansi bool, color string) {
	if ansi {
		b.WriteString(color)
		renderItems(children, b, rc, ansi)
		b.WriteString(cReset)
	} else {
		renderItems(children, b, rc, ansi)
	}
}

// abbreviateTarget：Java 风格包名缩写（对照 %logger{N} / Rust abbreviate_target）。
// 除末段外只留首字符、"::"→"."；若仍超 maxLen 则硬截断到 maxLen（保证 N 生效）。
// hasMax=false 时不截断。
//
// 注意：Go 的 logger 名通常用 "." 分段（来自 slog 的 WithGroup 或调用方），
// 但为忠实复刻 Rust（以 "::" 分段的 Rust module path），这里同时把 "::" 当分隔符。
func abbreviateTarget(target string, maxLen int, hasMax bool) string {
	key := abbrevKey{target: target, maxLen: maxLen, hasMax: hasMax}
	abbrevCacheMu.RLock()
	if cached, ok := abbrevCache[key]; ok {
		abbrevCacheMu.RUnlock()
		return cached
	}
	abbrevCacheMu.RUnlock()

	abbrevCacheMu.Lock()
	defer abbrevCacheMu.Unlock()
	if cached, ok := abbrevCache[key]; ok {
		return cached
	}

	// Rust 以 "::" 分段；为兼容 Go 习惯的 "." 分段，先统一成 "::" 再走同一逻辑。
	normalized := strings.ReplaceAll(target, ".", "::")
	parts := strings.Split(normalized, "::")
	var out string
	if len(parts) <= 1 {
		out = target
	} else {
		var sb strings.Builder
		sb.Grow(len(target))
		for i, p := range parts {
			if i+1 < len(parts) {
				// 非末段：只留首字符 + "."
				r := []rune(p)
				if len(r) > 0 {
					sb.WriteRune(r[0])
				}
				sb.WriteByte('.')
			} else {
				sb.WriteString(p)
			}
		}
		out = sb.String()
	}
	if hasMax {
		r := []rune(out)
		if len(r) > maxLen {
			out = string(r[:maxLen])
		}
	}
	// 限制缓存容量为 1024, 防止动态/非常量 Logger Target 注入产生内存泄漏
	if len(abbrevCache) >= 1024 {
		abbrevCache = make(map[abbrevKey]string)
	}
	abbrevCache[key] = out
	return out
}

// ── 解析器（对照 Rust Parser）──

type parser struct {
	chars []rune
	pos   int
}

func (p *parser) peek() (rune, bool) {
	if p.pos < len(p.chars) {
		return p.chars[p.pos], true
	}
	return 0, false
}

// readNumber 读取连续 ASCII 数字，返回 (值, 是否读到)。对照 Rust read_number。
func (p *parser) readNumber() (int, bool) {
	start := p.pos
	for {
		c, ok := p.peek()
		if !ok || c < '0' || c > '9' {
			break
		}
		p.pos++
	}
	if p.pos == start {
		return 0, false
	}
	n, err := strconv.Atoi(string(p.chars[start:p.pos]))
	if err != nil {
		return 0, false
	}
	return n, true
}

// readIdent 读取连续 ASCII 字母。对照 Rust read_ident。
func (p *parser) readIdent() string {
	start := p.pos
	for {
		c, ok := p.peek()
		if !ok || !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			break
		}
		p.pos++
	}
	return string(p.chars[start:p.pos])
}

// readBraced 读到 '}' 之前的内容（不含 '}'），消费 '}'。未闭合返回 ("", false)。对照 Rust read_braced。
func (p *parser) readBraced() (string, bool) {
	if c, ok := p.peek(); !ok || c != '{' {
		return "", false
	}
	p.pos++ // 消费 '{'
	start := p.pos
	for {
		c, ok := p.peek()
		if !ok {
			return "", false // 未闭合
		}
		if c == '}' {
			inner := string(p.chars[start:p.pos])
			p.pos++ // 消费 '}'
			return inner, true
		}
		p.pos++
	}
}

// parseSeq 解析一段 token 序列。stopAtParen=true 时遇 ')' 停（留给 wrapper 调用方消费）。
// 对照 Rust parse_seq。
func (p *parser) parseSeq(stopAtParen bool) ([]patternItem, error) {
	var items []patternItem
	var lit strings.Builder
	for {
		c, ok := p.peek()
		if !ok {
			break
		}
		if stopAtParen && c == ')' {
			break
		}
		if c == '%' {
			if lit.Len() > 0 {
				items = append(items, patternItem{kind: kindLiteral, literal: lit.String()})
				lit.Reset()
			}
			p.pos++ // 消费 '%'
			conv, err := p.parseConversion()
			if err != nil {
				return nil, err
			}
			items = append(items, conv)
		} else {
			lit.WriteRune(c)
			p.pos++
		}
	}
	if lit.Len() > 0 {
		items = append(items, patternItem{kind: kindLiteral, literal: lit.String()})
	}
	return items, nil
}

// parseConversion 解析一个 %xxx 转换符（'%' 已被消费）。对照 Rust parse_conversion。
func (p *parser) parseConversion() (patternItem, error) {
	c, ok := p.peek()
	if !ok {
		return patternItem{}, fmt.Errorf("%w: %%", ErrUnknownConversion)
	}
	if c == '%' {
		// %% → 字面量 '%'
		p.pos++
		return patternItem{kind: kindLiteral, literal: "%"}, nil
	}
	// 格式修饰符（仅 level 支持）：'-'? digits?
	leftAlign := c == '-'
	if leftAlign {
		p.pos++
	}
	width, hasWidth := p.readNumber()
	word := p.readIdent()
	if word == "" {
		mods := ""
		if leftAlign {
			mods += "-"
		}
		if hasWidth {
			mods += strconv.Itoa(width)
		}
		return patternItem{}, fmt.Errorf("%w: %%%s", ErrUnknownConversion, mods)
	}
	if word == "level" {
		return patternItem{kind: kindLevel, leftAlign: leftAlign, width: width, hasWidth: hasWidth}, nil
	}
	if leftAlign || hasWidth {
		// 修饰符只对 level 有意义
		return patternItem{}, fmt.Errorf("%w: modifier+%s", ErrUnknownConversion, word)
	}
	switch word {
	case "d":
		var java string
		if c2, ok := p.peek(); ok && c2 == '{' {
			inner, ok := p.readBraced()
			if !ok {
				return patternItem{}, ErrUnclosedDate
			}
			java = inner
		} else {
			java = defaultDatePattern
		}
		layout, err := mapJavaDate(java)
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{kind: kindDate, literal: layout}, nil
	case "thread":
		return patternItem{kind: kindThread}, nil
	case "line":
		return patternItem{kind: kindLine}, nil
	case "msg":
		return patternItem{kind: kindMessage}, nil
	case "n":
		return patternItem{kind: kindNewline}, nil
	case "logger":
		if c2, ok := p.peek(); ok && c2 == '{' {
			inner, ok := p.readBraced()
			if !ok {
				return patternItem{}, fmt.Errorf("%w: %s", ErrInvalidLoggerLength, "")
			}
			n, err := strconv.Atoi(strings.TrimSpace(inner))
			if err != nil {
				return patternItem{}, fmt.Errorf("%w: {%s}", ErrInvalidLoggerLength, inner)
			}
			return patternItem{kind: kindLogger, maxLen: n, hasMaxLen: true}, nil
		}
		return patternItem{kind: kindLogger}, nil
	case "highlight":
		children, err := p.parseWrapper("highlight")
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{kind: kindHighlight, children: children}, nil
	case "magenta":
		children, err := p.parseWrapper("magenta")
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{kind: kindMagenta, children: children}, nil
	case "cyan":
		children, err := p.parseWrapper("cyan")
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{kind: kindCyan, children: children}, nil
	default:
		return patternItem{}, fmt.Errorf("%w: %%%s", ErrUnknownConversion, word)
	}
}

// parseWrapper 解析 %name(...) 的括号体。空体 → ErrEmptyWrapper；未闭合 → ErrUnclosedWrapper。
// 对照 Rust parse_wrapper。
func (p *parser) parseWrapper(name string) ([]patternItem, error) {
	if c, ok := p.peek(); !ok || c != '(' {
		return nil, fmt.Errorf("%w: %%%s", ErrUnclosedWrapper, name)
	}
	p.pos++ // 消费 '('
	children, err := p.parseSeq(true)
	if err != nil {
		return nil, err
	}
	if c, ok := p.peek(); !ok || c != ')' {
		return nil, fmt.Errorf("%w: %%%s", ErrUnclosedWrapper, name)
	}
	p.pos++ // 消费 ')'
	if len(children) == 0 {
		return nil, fmt.Errorf("%w: %%%s", ErrEmptyWrapper, name)
	}
	return children, nil
}

// mapJavaDate 把 Java 日期 pattern → Go 参考布局串（仅 yyyy/MM/dd/HH/mm/ss/SSS 子集；其余字母 token 报错）。
// 对照 Rust map_java_date（Rust 映射到 chrono 串，这里映射到 Go 的 time 参考布局 2006-01-02 15:04:05.000）。
//
// 关键差异点：Java 的 SSS（毫秒）映射为 Go 的 ".000"——**必须带前导点**。Go 的 time 布局里
// 小数秒只能写成 ".000"/".999" 形式（无独立的"毫秒占位符"）。因此 Java "ss.SSS" 里的字面 '.'
// 与 SSS 的 ".000" 会重复成 "..000"。为避免这个问题，mapJavaDate 在映射 SSS 时若紧邻前一个
// 已输出字符是 '.'，则吸收掉那个点（即把 "ss.SSS" 整体渲染成 "05.000"，与 Rust 的 "07.298" 对齐）。
func mapJavaDate(s string) (string, error) {
	chars := []rune(s)
	var out strings.Builder
	i := 0
	for i < len(chars) {
		c := chars[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			start := i
			for i < len(chars) && chars[i] == c {
				i++
			}
			length := i - start
			mapped, ok := mapDateToken(c, length)
			if !ok {
				return "", fmt.Errorf("%w: %s", ErrUnsupportedDatePattern, strings.Repeat(string(c), length))
			}
			// SSS → Go 的小数秒必须带前导点 ".000"。若 Java pattern 在 SSS 前已经写了字面 '.'
			// （如 "ss.SSS"），out 末尾会是 '.'，需吸收掉，避免出现 "..000"。
			if c == 'S' && length == 3 {
				cur := out.String()
				if strings.HasSuffix(cur, ".") {
					// 去掉末尾的字面 '.'，让 mapped 自带的 ".000" 顶上
					trimmed := cur[:len(cur)-1]
					out.Reset()
					out.WriteString(trimmed)
				}
			}
			out.WriteString(mapped)
		} else {
			out.WriteRune(c) // 字面量（空格 / - / : / .）直接透传
			i++
		}
	}
	return out.String(), nil
}

// mapDateToken：Java token → Go 参考布局片段。对照 Rust map_date_token（值改成 Go layout）。
// Go 参考时间：Mon Jan 2 15:04:05 MST 2006。
func mapDateToken(c rune, length int) (string, bool) {
	switch {
	case c == 'y' && length == 4:
		return "2006", true
	case c == 'M' && length == 2:
		return "01", true
	case c == 'd' && length == 2:
		return "02", true
	case c == 'H' && length == 2:
		return "15", true
	case c == 'm' && length == 2:
		return "04", true
	case c == 's' && length == 2:
		return "05", true
	case c == 'S' && length == 3:
		return ".000", true // 毫秒：Go 用带前导点的小数秒（见 mapJavaDate 对前导 '.' 的吸收）
	default:
		return "", false
	}
}
