package naml

import (
	"context"
	"io/fs"
	"log/slog"
	"path"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"nasa/nalog"
)

// PatternOptions 固定单次名称快照的规模与匹配/排序工作量，各零值采用默认值。
type PatternOptions struct {
	// Entries 默认4096，包含全部名称，不只包含命中项。
	Entries int
	// Matches 默认64，重复命中也先计入数量预算。
	Matches int
	// NameBytes 默认4MiB，累计全部输入名称字节。
	NameBytes int
	// PathBytes 默认1MiB，累计输出完整逻辑路径字节。
	PathBytes int
	// Work 默认8Mi，累计匹配状态步和排序/重复检测的字符比较跨度，不是耗时或 RSS 上限。
	Work int
}

// FilePattern 是根内单目录的纯文件名规则，不持有目录句柄、文件读取权或监听任务。
// 可并发匹配独立名称快照，使用后不可复制；每次调用独立计费。
type FilePattern struct {
	path      string
	directory string
	filename  string
	runes     []rune
	glob      bool
	options   PatternOptions
	id        uint64
	faults    [len(configErrorKinds) + 3]nalog.EventGate
}

// PatternReport 不含文件名，只描述完整输入与实际匹配、排序的有限成本。
type PatternReport struct {
	Entries   int
	NameBytes int
	Matches   int
	PathBytes int
	Work      int
}

// PatternExpansion 保存单个完整名称快照的有序逻辑路径，不证明文件存在或可读。
type PatternExpansion struct {
	paths  []string
	report PatternReport
}

type patternState struct {
	ctx     context.Context
	pattern *FilePattern
	report  PatternReport
	err     error
}

var patternConfigFault nalog.EventGate

// NewFilePattern 业务作用：冻结根内单目录文件名规则和预算，禁止递归目录或未支持的展开语法。
// 参数说明：
// - value：以斜杠分段的规范相对路径，最多4096字节；文件名可含 * 和 ?。
// - options：名称快照和计算容量，各零值使用默认，负值拒绝。
// 返回：不执行文件 I/O 的规则；绝对/父级路径、目录通配、双星号、字符组、大括号和反斜杠拒绝。
func NewFilePattern(value string, options PatternOptions) (result *FilePattern, err error) {
	defer func() {
		if err != nil {
			if decision := patternConfigFault.Failure(); decision.Emit {
				_, reason, level := classifyFailure(err)
				configLogger.Log(context.Background(), level, "configuration file pattern rejected", "operation", "pattern_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if !preparePatternOptions(&options) {
		return nil, &ConfigError{kind: Invalid}
	}
	if len(value) > 4096 {
		return nil, &ConfigError{kind: Limit}
	}
	if !utf8.ValidString(value) {
		return nil, &ConfigError{kind: Encoding}
	}
	if !fs.ValidPath(value) || value == "." || strings.ContainsFunc(value, unicode.IsControl) {
		return nil, &ConfigError{kind: Invalid}
	}
	directory, filename := path.Dir(value), path.Base(value)
	if strings.ContainsAny(value, "[]{}\\") || strings.ContainsAny(directory, "*?") || strings.Contains(filename, "**") {
		return nil, &ConfigError{kind: Unsupported}
	}
	frozen := strings.Clone(value)
	result = &FilePattern{
		path:      frozen,
		directory: path.Dir(frozen),
		filename:  path.Base(frozen),
		runes:     []rune(filename),
		glob:      strings.ContainsAny(filename, "*?"),
		options:   options,
		id:        configSequence.Add(1),
	}
	if decision := patternConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration file pattern observed valid", "operation", "pattern_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration file pattern prepared", "operation", "pattern_prepare", "owner_id", result.id, "glob", result.glob)
	return result, nil
}

// ExpandNames 业务作用：在有限名称快照上执行单目录匹配和自然排序，完整成功才交付逻辑路径。
// 参数说明：
// - ctx：名称校验、匹配状态和排序比较边界的取消与期限。
// - names：宿主取得的完整单目录文件名列表，调用期间不得修改，不含目录分隔符。
// 返回：按自然数字顺序排列的独立结果，零命中合法；非法名称、命中重复或预算耗尽拒绝，不读取文件系统。
func (p *FilePattern) ExpandNames(ctx context.Context, names []string) (result *PatternExpansion, err error) {
	if p == nil || p.filename == "" || p.options.Entries <= 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		p.observePattern(result, err)
	}()
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(names) > p.options.Entries {
		return nil, &ConfigError{kind: Limit}
	}
	state := patternState{
		ctx:     ctx,
		pattern: p,
		report:  PatternReport{Entries: len(names)},
	}
	// 全部名称先校验，未命中项也不能隐藏编码、名称或快照容量异常。
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(name) > 4096 || !mergeCharge(&state.report.NameBytes, len(name), p.options.NameBytes) {
			return nil, &ConfigError{kind: Limit}
		}
		if !utf8.ValidString(name) {
			return nil, &ConfigError{kind: Encoding}
		}
		if name == "" || name == "." || name == ".." || strings.Contains(name, "/") || strings.ContainsFunc(name, unicode.IsControl) {
			return nil, &ConfigError{kind: Invalid}
		}
	}
	var matched []string
	for _, name := range names {
		if state.matches(name) {
			if len(matched) >= p.options.Matches {
				return nil, &ConfigError{kind: Limit}
			}
			matched = append(matched, strings.Clone(name))
		}
		if state.err != nil {
			return nil, state.err
		}
	}
	sort.Slice(matched, func(left, right int) bool {
		return state.compare(matched[left], matched[right]) < 0
	})
	if state.err != nil {
		return nil, state.err
	}
	paths := make([]string, 0, len(matched))
	for index, name := range matched {
		if index > 0 {
			if !state.take(min(len(name), len(matched[index-1]))) {
				return nil, state.err
			}
			if name == matched[index-1] {
				return nil, &ConfigError{kind: Duplicate}
			}
		}
		length := len(name)
		if p.directory != "." {
			length += len(p.directory) + 1
		}
		// 完整路径先预约再构造，较短模式不能允许目录与长命中名拼接后越界。
		if length > 4096 || !mergeCharge(&state.report.PathBytes, length, p.options.PathBytes) {
			return nil, &ConfigError{kind: Limit}
		}
		paths = append(paths, path.Join(p.directory, name))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state.report.Matches = len(paths)
	return &PatternExpansion{
		paths:  paths,
		report: state.report,
	}, nil
}

// take 业务作用：在匹配和排序继续比较材料前预约工作额度，失败后不再检查后续字符。
// 参数说明：
// - amount：当前状态步或字符比较跨度的保守计费数量。
// 返回：仍有资格继续时为 true；取消或超额保留首个错误，排序的剩余调度只得到相等比较。
func (s *patternState) take(amount int) bool {
	if s.err != nil {
		return false
	}
	if s.err = s.ctx.Err(); s.err != nil {
		return false
	}
	if !mergeCharge(&s.report.Work, amount, s.pattern.options.Work) {
		s.err = &ConfigError{kind: Limit}
		return false
	}
	return true
}

// matches 业务作用：按完整文件名执行有限星号回退，问号匹配一个 Unicode 标量且不跨目录。
// 参数说明：
// - name：已完成编码、名称和累计容量检查的原始文件名。
// 返回：完整匹配为 true；隐藏名称只允许显式点号模式，工作耗尽或取消保留错误并停止。
func (s *patternState) matches(name string) bool {
	if strings.HasPrefix(name, ".") && !strings.HasPrefix(s.pattern.filename, ".") {
		return false
	}
	pattern, text := s.pattern.runes, []rune(name)
	p, t, star, retry := 0, 0, -1, 0
	for t < len(text) {
		if !s.take(1) {
			return false
		}
		// 先识别星号运算符，文件名中的同名字面字符不能撤销通配语义。
		if p < len(pattern) && pattern[p] == '*' {
			star, retry = p, t
			p++
		} else if p < len(pattern) && (pattern[p] == '?' || pattern[p] == text[t]) {
			p++
			t++
		} else if star >= 0 {
			retry++
			t, p = retry, star+1
		} else {
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		if !s.take(1) {
			return false
		}
		p++
	}
	return p == len(pattern)
}

// compare 业务作用：按完整 UTF-8 文件名自然排序，数字段不转换为有限宽度整数。
// 参数说明：
// - left：左侧已校验名称。
// - right：右侧已校验名称。
// 返回：ASCII 数字段按有效长度、数字值和原字段长度排序，其余按原始字节；工作失败后返回相等并保留错误。
func (s *patternState) compare(left, right string) int {
	l, r := 0, 0
	for l < len(left) && r < len(right) {
		if !s.take(1) {
			return 0
		}
		if left[l] >= '0' && left[l] <= '9' && right[r] >= '0' && right[r] <= '9' {
			startL, startR := l, r
			for l < len(left) && left[l] >= '0' && left[l] <= '9' {
				if !s.take(1) {
					return 0
				}
				l++
			}
			for r < len(right) && right[r] >= '0' && right[r] <= '9' {
				if !s.take(1) {
					return 0
				}
				r++
			}
			significantL, significantR := startL, startR
			for significantL < l && left[significantL] == '0' {
				if !s.take(1) {
					return 0
				}
				significantL++
			}
			for significantR < r && right[significantR] == '0' {
				if !s.take(1) {
					return 0
				}
				significantR++
			}
			if difference := (l - significantL) - (r - significantR); difference != 0 {
				return difference
			}
			if !s.take(l - significantL) {
				return 0
			}
			if order := strings.Compare(left[significantL:l], right[significantR:r]); order != 0 {
				return order
			}
			if difference := (l - startL) - (r - startR); difference != 0 {
				return difference
			}
		} else {
			if left[l] != right[r] {
				return int(left[l]) - int(right[r])
			}
			l++
			r++
		}
	}
	return (len(left) - l) - (len(right) - r)
}

// observePattern 业务作用：观察完整名称快照的匹配结果，拒绝将局部命中或异常退出作为成功。
// 参数说明：
// - result：完整有序逻辑路径，不包含真实文件存在性保证。
// - err：本次固定类别或上下文错误。
// 返回：完成/取消/恢复 INFO、容量/期限 WARN、其它拒绝 ERROR，不输出名称或模式，日志结束前调用保留责任。
func (p *FilePattern) observePattern(result *PatternExpansion, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := p.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration file pattern rejected", "operation", "pattern_expand_reject", "owner_id", p.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range p.faults {
		if decision := p.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration file pattern observed valid", "operation", "pattern_expand_recovered", "owner_id", p.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration file pattern completed", "operation", "pattern_expand_complete", "owner_id", p.id, "entries", result.report.Entries, "matches", result.report.Matches, "work", result.report.Work)
}

// preparePatternOptions 业务作用：在任何名称工作开始前统一冻结匹配预算，避免未使用的非法限额延迟生效。
// 参数说明：
// - options：受信容量，各零值使用默认，负值拒绝。
// 返回：合法时填充完整预算；非法时为 false，不执行匹配或 I/O。
func preparePatternOptions(options *PatternOptions) bool {
	if options.Entries < 0 || options.Matches < 0 || options.NameBytes < 0 || options.PathBytes < 0 || options.Work < 0 {
		return false
	}
	if options.Entries == 0 {
		options.Entries = 4096
	}
	if options.Matches == 0 {
		options.Matches = 64
	}
	if options.NameBytes == 0 {
		options.NameBytes = 4 << 20
	}
	if options.PathBytes == 0 {
		options.PathBytes = 1 << 20
	}
	if options.Work == 0 {
		options.Work = 8 << 20
	}
	return true
}
