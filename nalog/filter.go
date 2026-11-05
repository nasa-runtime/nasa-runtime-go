package nalog

import (
	"errors"
	"log/slog"
	"strings"
	"unicode"
)

// ErrUnsupportedFilter 表示配置使用了尚无对应事件模型的 span 或字段匹配表达式。
var ErrUnsupportedFilter = errors.New("span and field log filters are not supported")

type targetRule struct {
	target string
	level  Level
}

// levelFilter 只保留有限配置规则，不按每个实际 logger 动态建立缓存。
type levelFilter struct {
	root    Level
	minimum Level
	rules   []targetRule
}

// compileFilter 业务作用：完整解析全局级别与目标前缀覆盖，禁止静默忽略非法指令。
// 参数说明：
// - expression：最多 16 KiB、128 段的过滤表达式；没有全局规则时其它目标关闭。
// 返回：不可变过滤器；非法或不支持的表达式返回错误，不修改运行配置。
func compileFilter(expression string) (*levelFilter, error) {
	if len(expression) > 16<<10 || strings.Count(expression, ",") >= 128 {
		return nil, ErrInvalidLevel
	}
	if strings.ContainsAny(expression, "[]{}") {
		return nil, errors.Join(ErrInvalidLevel, ErrUnsupportedFilter)
	}
	filter := &levelFilter{
		root:    LevelOff,
		minimum: LevelOff,
	}
	for _, token := range strings.Split(expression, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		target, value, explicit := strings.Cut(token, "=")
		if !explicit {
			if level, ok := parseSeverity(token); ok {
				filter.root = level
				continue
			}
		}
		if !validTarget(target) {
			return nil, ErrInvalidLevel
		}
		level := LevelTrace
		if explicit && value != "" {
			var ok bool
			level, ok = parseSeverity(value)
			if !ok {
				return nil, ErrInvalidLevel
			}
		}
		// 相同 target 后出现的规则覆盖旧规则；不保留重复项或历史配置。
		found := false
		for i := range filter.rules {
			if filter.rules[i].target == target {
				filter.rules[i].level = level
				found = true
				break
			}
		}
		if !found {
			filter.rules = append(filter.rules, targetRule{
				target: target,
				level:  level,
			})
		}
	}
	filter.minimum = filter.root
	for _, rule := range filter.rules {
		if rule.level < filter.minimum {
			filter.minimum = rule.level
		}
	}
	return filter, nil
}

// validTarget 业务作用：限制目标名称为可打印的稳定模块标识，避免控制字符进入来源字段。
// 参数说明：
// - target：最多 256 字节的组件名或包路径。
// 返回：只含字母、数字及常见命名分隔符时为 true，不支持通配符或动态字段条件。
func validTarget(target string) bool {
	if len(target) == 0 || len(target) > 256 {
		return false
	}
	for i, r := range target {
		if unicode.IsLetter(r) || unicode.IsNumber(r) || strings.ContainsRune("-:_", r) {
			continue
		}
		if i > 0 && (r == '.' || r == '/') {
			continue
		}
		return false
	}
	return true
}

// enabled 业务作用：按最长目标前缀选择最终级别，保留显式关闭语义。
// 参数说明：
// - target：事件的组件名或实际调用包。
// - level：事件级别。
// 返回：最终规则允许输出时为 true；OFF 对所有自定义级别也保持关闭。
func (f *levelFilter) enabled(target string, level slog.Level) bool {
	threshold := f.root
	length := 0
	for _, rule := range f.rules {
		if len(rule.target) > length && strings.HasPrefix(target, rule.target) {
			threshold = rule.level
			length = len(rule.target)
		}
	}
	return threshold != LevelOff && level >= threshold.slogLevel()
}

// accepts 业务作用：为一次输出配置执行最终级别裁决，未设置过滤器时保持 INFO 默认。
// 参数说明：
// - target：已知事件来源。
// - level：事件级别。
// 返回：是否可以在当前配置下向控制台及文件投递。
func (s logOutput) accepts(target string, level slog.Level) bool {
	if s.filter == nil {
		return level >= s.level
	}
	return s.filter.enabled(target, level)
}
