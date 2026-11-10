// 日志模式支持时间、级别、可选任务标识、logger、行号、正文、换行和颜色包装。
// 解析只接受已支持的占位符，未知表达式返回错误，避免错误配置静默改变日志格式。
package nalog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// DefaultLogPattern在未显式配置Pattern时输出毫秒时间、级别、可选任务栏、logger与行号及正文。
const DefaultLogPattern = "%d{yyyy-MM-dd HH:mm:ss.SSS} %highlight([%-5level]) %task%cyan(%logger{30}[%line]) - %msg%n"

// defaultDatePattern 默认日期格式（对照 XML；bare %d 用），对照 Rust DEFAULT_DATE_PATTERN。
const defaultDatePattern = "yyyy-MM-dd HH:mm:ss.SSS"

// ── 颜色（对照 logback %highlight/%magenta/%cyan，逐字对照 Rust 的 ANSI 常量）──
const (
	cReset   = "\x1b[0m"
	cMagenta = "\x1b[35m"
	cCyan    = "\x1b[36m"
)

// levelColor 业务作用：为颜色包装选择固定级别色，不从消息或配置生成ANSI序列。
// 参数说明：
// - level：当前事件级别。
// 返回：返回对应颜色控制序列，未知级别沿INFO颜色。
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
	// ErrInvalidLoggerLength 表示logger长度带负号、不是整数或声明未闭合。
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
	kindTask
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

// WriteString 业务作用：向当前事件独占的编码缓冲追加文本，不执行输出或共享配置变更。
// 参数说明：
// - s：已经选择的格式片段或消息文本。
// 返回：追加完整字符串并返回其字节数，内存分配由调用方的事件边界承担。
func (lb *logBuffer) WriteString(s string) (int, error) {
	lb.buf = append(lb.buf, s...)
	return len(s), nil
}

// Write 业务作用：向当前事件独占的编码缓冲追加字节，供格式渲染共用。
// 参数说明：
// - p：调用期间保持稳定的格式片段。
// 返回：追加完整字节并返回长度，不执行外部I/O。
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

// writeSpaces 业务作用：输出已通过编译额度检查的级别对齐填充。
// 参数说明：
// - b：当前事件的独占缓冲。
// - n：需要补齐的空格数，非正值不输出。
// 返回：只追加对齐空格，不改变其它格式片段。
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
// 显式格式中的%thread读取同一业务任务标识，不从goroutine推导名称。
type renderCtx struct {
	now    time.Time
	level  Level
	logger string // 对照 Rust target / Java logger 名
	line   int
	msg    string
	taskID string
}

// Parse 业务作用：在运行输出切换之前完整编译并限制格式声明，拒绝部分有效或会放大静态工作量的候选。
// 参数说明：
// - s：UTF8格式原文，受字节、节点、嵌套深度、宽度和累计填充上限约束。
// 返回：成功返回不可变格式；非法语法、编码或容量拒绝返回错误，不修改现有输出。
func Parse(s string) (*CompiledLogPattern, error) {
	// 先限制原文字节，再分配rune和编译节点；非法编码不能在热更新中被替换字符静默改写。
	if len(s) > MaxPatternBytes {
		return nil, ErrPatternLimit
	}
	if !utf8.ValidString(s) {
		return nil, ErrInvalidPattern
	}
	p := &parser{chars: []rune(s)}
	items, err := p.parseSeq(false)
	if err != nil {
		return nil, err
	}
	return &CompiledLogPattern{items: items}, nil
}

// Render 业务作用：用固定编译格式生成一条独立文本事件，复用内部临时缓冲。
// 参数说明：
// - rc：当前事件的时间、级别、可选任务标识、logger和正文。
// - ansi：是否输出已支持的颜色包装。
// 返回：返回独立字符串；格式额度不等于消息及属性总字节上限。
func (c *CompiledLogPattern) Render(rc renderCtx, ansi bool) string {
	lb := logBufferPool.Get().(*logBuffer)
	lb.buf = lb.buf[:0]
	defer logBufferPool.Put(lb)
	c.RenderTo(lb, rc, ansi)
	return string(lb.buf)
}

// RenderTo 业务作用：把固定格式追加到调用方的事件缓冲，避免重复解析配置。
// 参数说明：
// - b：本次渲染独占的目标缓冲。
// - rc：当前事件的固定字段。
// - ansi：是否输出颜色包装。
// 返回：追加完整格式化事件，不执行文件或控制台输出。
func (c *CompiledLogPattern) RenderTo(b *logBuffer, rc renderCtx, ansi bool) {
	renderItems(c.items, b, rc, ansi)
}

// renderItems 业务作用：按已编译顺序渲染字段和包装，保持同一事件的格式一致。
// 参数说明：
// - items：通过编译门禁的不可变片段序列。
// - b：当前事件独占的缓冲。
// - rc：同一事件的固定字段。
// - ansi：是否允许颜色控制序列。
// 返回：顺序追加片段；递归深度和静态填充由编译阶段约束。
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
			// 显式原值字段不生成unnamed；默认%task负责可选栏位的括号、颜色与间隔。
			b.WriteString(rc.taskID)
		case kindTask:
			if rc.taskID != "" {
				if ansi {
					b.WriteString(cMagenta)
				}
				b.WriteString("[")
				b.WriteString(rc.taskID)
				b.WriteString("]")
				if ansi {
					b.WriteString(cReset)
				}
				b.WriteString(" ")
			}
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

// renderWrapped 业务作用：为同一片段组按需添加颜色起止标记，禁色时保留原始正文。
// 参数说明：
// - children：已编译的包装子片段。
// - b：当前事件缓冲。
// - rc：当前固定事件。
// - ansi：是否启用颜色。
// - color：内部固定的颜色起始标记。
// 返回：有色输出结束后追加重置标记，无色输出只保留子片段。
func renderWrapped(children []patternItem, b *logBuffer, rc renderCtx, ansi bool, color string) {
	if ansi {
		b.WriteString(color)
		renderItems(children, b, rc, ansi)
		b.WriteString(cReset)
	} else {
		renderItems(children, b, rc, ansi)
	}
}

// abbreviateTarget 业务作用：按模块段缩写logger并执行已验证的非负长度限制，缓存仅保留有限名称条目。
// 参数说明：
// - target：事件logger名称，点号和双冒号均作为模块分隔。
// - maxLen：声明的最大字符数，必须非负。
// - hasMax：是否明确限制长度；零长度表示输出空名称。
// 返回：返回模块首字符缩写并按需要截断；缓存最多1024条，不承诺外部消息总内存上限。
func abbreviateTarget(target string, maxLen int, hasMax bool) string {
	key := abbrevKey{
		target: target,
		maxLen: maxLen,
		hasMax: hasMax,
	}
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
	chars   []rune
	pos     int
	depth   int
	items   int
	padding int
}

// peek 业务作用：在格式解析边界观察下一个字符，不越过原文或改变游标。
// 参数说明: 无。
// 返回：有字符时返回字符和true，原文耗尽返回false。
func (p *parser) peek() (rune, bool) {
	if p.pos < len(p.chars) {
		return p.chars[p.pos], true
	}
	return 0, false
}

// readNumber 业务作用：读取宽度并在乘加之前实施容量门禁，避免超大数字退化成未声明宽度。
// 参数说明: 无。
// 返回：返回非负宽度及是否存在数字；超过固定宽度上限返回ErrPatternLimit。
func (p *parser) readNumber() (int, bool, error) {
	value, seen := 0, false
	for {
		c, ok := p.peek()
		if !ok || c < '0' || c > '9' {
			break
		}
		digit := int(c - '0')
		// 宽度在乘加前验证，超大数字不能溢出后被解释为未声明宽度。
		if value > (MaxPatternWidth-digit)/10 {
			return 0, false, ErrPatternLimit
		}
		value = value*10 + digit
		seen = true
		p.pos++
	}
	return value, seen, nil
}

// readIdent 业务作用：取得格式转换名的ASCII标识部分，使未知转换能够明确拒绝。
// 参数说明: 无。
// 返回：返回已消费的字母序列，没有字母时为空。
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

// readBraced 业务作用：读取日期或logger参数的完整花括号声明，拒绝使用未闭合参数。
// 参数说明: 无。
// 返回：闭合时返回内部文本并消费右括号，否则返回false。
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

// parseSeq 业务作用：累计编译一层格式片段，并在进入子层前预留共享节点额度。
// 参数说明：
// - stopAtParen：包装子层遇右括号时停止，右括号由所属包装消费。
// 返回：完整语法及额度成立时返回片段序列，否则不交付部分编译结果。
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
				if err := p.reserveItem(); err != nil {
					return nil, err
				}
				items = append(items, patternItem{
					kind:    kindLiteral,
					literal: lit.String(),
				})
				lit.Reset()
			}
			if err := p.reserveItem(); err != nil {
				return nil, err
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
		if err := p.reserveItem(); err != nil {
			return nil, err
		}
		items = append(items, patternItem{
			kind:    kindLiteral,
			literal: lit.String(),
		})
	}
	return items, nil
}

// parseConversion 业务作用：解析已经消费百分号的转换声明，校验宽度和logger长度再生成格式节点。
// 参数说明: 无。
// 返回：返回一个完整节点；未知转换、非法参数或容量超额时拒绝。
func (p *parser) parseConversion() (patternItem, error) {
	c, ok := p.peek()
	if !ok {
		return patternItem{}, fmt.Errorf("%w: %%", ErrUnknownConversion)
	}
	if c == '%' {
		// %% → 字面量 '%'
		p.pos++
		return patternItem{
			kind:    kindLiteral,
			literal: "%",
		}, nil
	}
	// 格式修饰符（仅 level 支持）：'-'? digits?
	leftAlign := c == '-'
	if leftAlign {
		p.pos++
	}
	width, hasWidth, err := p.readNumber()
	if err != nil {
		return patternItem{}, err
	}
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
		// 静态填充按整份格式累计，重复合法宽度不能形成无界单条输出放大。
		if width > MaxPatternPadding-p.padding {
			return patternItem{}, ErrPatternLimit
		}
		p.padding += width
		return patternItem{
			kind:      kindLevel,
			leftAlign: leftAlign,
			width:     width,
			hasWidth:  hasWidth,
		}, nil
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
		return patternItem{
			kind:    kindDate,
			literal: layout,
		}, nil
	case "thread":
		return patternItem{kind: kindThread}, nil
	case "task":
		return patternItem{kind: kindTask}, nil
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
			length := strings.TrimSpace(inner)
			// 截断长度必须非负；负号不能进入后续切片计算，即使数值为零也拒绝该声明。
			if strings.HasPrefix(length, "-") {
				return patternItem{}, fmt.Errorf("%w: {%s}", ErrInvalidLoggerLength, inner)
			}
			n, err := strconv.Atoi(length)
			if errors.Is(err, strconv.ErrRange) {
				return patternItem{}, ErrPatternLimit
			}
			if err != nil {
				return patternItem{}, fmt.Errorf("%w: {%s}", ErrInvalidLoggerLength, inner)
			}
			if n > MaxPatternLoggerLength {
				return patternItem{}, ErrPatternLimit
			}
			return patternItem{
				kind:      kindLogger,
				maxLen:    n,
				hasMaxLen: true,
			}, nil
		}
		return patternItem{kind: kindLogger}, nil
	case "highlight":
		children, err := p.parseWrapper("highlight")
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{
			kind:     kindHighlight,
			children: children,
		}, nil
	case "magenta":
		children, err := p.parseWrapper("magenta")
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{
			kind:     kindMagenta,
			children: children,
		}, nil
	case "cyan":
		children, err := p.parseWrapper("cyan")
		if err != nil {
			return patternItem{}, err
		}
		return patternItem{
			kind:     kindCyan,
			children: children,
		}, nil
	default:
		return patternItem{}, fmt.Errorf("%w: %%%s", ErrUnknownConversion, word)
	}
}

// parseWrapper 业务作用：在递归之前限制颜色包装深度，并要求完整且非空的子序列。
// 参数说明：
// - name：内部已识别的包装名称，用于语法错误分类。
// 返回：闭合且非空时返回子节点；深度、节点额度或语法不成立时拒绝。
func (p *parser) parseWrapper(name string) ([]patternItem, error) {
	if c, ok := p.peek(); !ok || c != '(' {
		return nil, fmt.Errorf("%w: %%%s", ErrUnclosedWrapper, name)
	}
	// 每层wrapper在递归之前取得深度额度，拒绝时不会进入更深调用栈。
	if p.depth == MaxPatternDepth {
		return nil, ErrPatternLimit
	}
	p.depth++
	defer func() {
		p.depth--
	}()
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

// mapJavaDate 业务作用：将支持的Java日期片段转换为Go布局，并拒绝无法保持含义的日期字段。
// 参数说明：
// - s：日期花括号中的声明，已受整份格式字节上限约束。
// 返回：返回可渲染的Go时间布局；未知字母字段返回ErrUnsupportedDatePattern。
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

// mapDateToken 业务作用：为单类重复日期字母选择受支持的Go布局片段。
// 参数说明：
// - c：当前日期字段字母。
// - length：该字母连续出现次数。
// 返回：支持的组合返回布局和true，其余返回false以拒绝格式。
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
