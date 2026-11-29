package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"nasa/hystrix"
)

const hystrixConfigPath = "hystrix"

// ErrHystrixPlan 表示受管命令或共享隔离规则无法形成完整启动合同。
var ErrHystrixPlan = errors.New("napp: invalid managed Hystrix plan")

// HystrixPlan 固定应用启用的命令代次、显式命令与相对路由规则。
type HystrixPlan struct {
	declaration any
	options     hystrix.ManagedRuntimeOptions
	commands    []hystrix.Options
	exists      bool
	enabled     bool
}

// WithFallback 业务作用：为启用计划冻结本应用可信的全局终态响应回调。
// 参数说明：
// - handler：同步终态处理程序，只生成响应；运行时关闭后不会向下一代泄漏。
// 返回：可独立使用的原计划副本；停用、重复或空回调时拒绝。
func (p *HystrixPlan) WithFallback(handler hystrix.FallbackHandler) (*HystrixPlan, error) {
	if p == nil || p.commands == nil || !p.enabled || p.options.Fallback != nil || handler == nil {
		return nil, ErrHystrixPlan
	}
	candidate := *p
	candidate.options.Fallback = handler
	return &candidate, nil
}

// WithCommandSlots 业务作用：将宿主显式选择的代码槽纳入应用启动目录，提前核对固定命令额度。
// 参数说明：
// - slots：代码定义的命令声明。其原分组和名称要与同一代的其它声明相容。
// 返回：固定目录副本；停用、重复声明或超出命令容量时拒绝。实际目录同名冲突在准备时中止。
func (p *HystrixPlan) WithCommandSlots(slots ...*hystrix.CommandSlot) (*HystrixPlan, error) {
	if p == nil || !p.enabled || p.options.CommandSlots != nil || len(slots) == 0 ||
		len(slots) > p.options.MaxCommands-len(p.commands) {
		return nil, ErrHystrixPlan
	}
	candidate := *p
	candidate.options.CommandSlots = slices.Clone(slots)
	return &candidate, nil
}

// HystrixPlan 业务作用：从启动配置选择是否安装独占 Hystrix 代次，按明确的字段类型冻结其配置。
// 参数说明：
// - ctx：原配置读取及规则准备的期限。
// 返回：完整声明。仅 enabled 为 true 时启用，启用配置存在非法字段、类型或目录额度时拒绝。
func (s *ConfigSnapshot) HystrixPlan(ctx context.Context) (*HystrixPlan, error) {
	if ctx == nil {
		return nil, ErrHystrixPlan
	}
	node, exists, err := s.Lookup(ctx, hystrixConfigPath)
	if err != nil {
		return nil, err
	}
	fields, _ := node.(map[string]any)
	enabled, _ := fields["enabled"].(bool)
	plan := &HystrixPlan{
		declaration: node,
		exists:      exists,
		enabled:     enabled,
		commands:    make([]hystrix.Options, 0),
	}
	if !enabled {
		return plan, nil
	}
	if err := plan.readHystrixConfiguration(ctx, fields); err != nil {
		return nil, err
	}
	return plan, nil
}

// readHystrixConfiguration 业务作用：在任何进程级副作用前核对固定配置和集合规模。
// 参数说明：
// - ctx：整组规则和显式命令的剩余时间。
// - fields：已经决定启用的原配置根。
// 返回：配置已读入当前未交付计划时成功。拒绝未知字段和缺少业务参数的项。
func (p *HystrixPlan) readHystrixConfiguration(ctx context.Context, fields map[string]any) error {
	p.options.MaxCommands = 256
	var isolation, commands map[string]any
	for key, value := range fields {
		switch key {
		case "enabled":
		case "max_commands":
			if value != nil {
				limit, ok := configUnsigned(value)
				if !ok || limit < 1 || limit > 4096 {
					return ErrHystrixPlan
				}
				p.options.MaxCommands = int(limit)
			}
		case "context_path":
			path, ok := optionalConfigString(value)
			if !ok || path != nil && (*path != "" && (*path)[0] != '/' || len(*path) > 512) {
				return ErrHystrixPlan
			}
			if path != nil {
				p.options.ContextPath = *path
			}
		case "isolation":
			var ok bool
			isolation, ok = value.(map[string]any)
			if !ok {
				return ErrHystrixPlan
			}
		case "commands":
			var ok bool
			commands, ok = value.(map[string]any)
			if !ok {
				return ErrHystrixPlan
			}
		default:
			return ErrHystrixPlan
		}
	}
	if len(isolation) > p.options.MaxCommands || len(commands) > p.options.MaxCommands {
		return ErrHystrixPlan
	}
	for _, pattern := range slices.Sorted(maps.Keys(isolation)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		rule, err := parseHystrixRule(isolation[pattern], false)
		if err != nil || len(pattern) == 0 || len(pattern) > 512 || pattern[0] != '/' {
			return ErrHystrixPlan
		}
		p.options.Isolation = append(p.options.Isolation, hystrix.IsolationRule{
			Pattern:       pattern,
			MaxConcurrent: rule.MaxConcurrent,
			TimeoutMs:     uint64(rule.Timeout.Milliseconds()),
			TpsWeight:     rule.TPS,
		})
	}
	for _, name := range slices.Sorted(maps.Keys(commands)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		command, err := parseHystrixRule(commands[name], true)
		if err != nil || !validNamedStoreName(name) {
			return ErrHystrixPlan
		}
		command.Name = name
		p.commands = append(p.commands, command)
	}
	return ctx.Err()
}

// parseHystrixRule 业务作用：要求明确配置并发和期限，避免拼写或空值静默失去保护。
// 参数说明：
// - node：单个隔离模板或显式命令配置。
// - named：显式命令要求固定分组，普通隔离规则从已匹配端点取得身份。
// 返回：验证后的执行与观测预算，无效或缺失参数时拒绝。
func parseHystrixRule(node any, named bool) (hystrix.Options, error) {
	fields, ok := node.(map[string]any)
	if !ok {
		return hystrix.Options{}, ErrHystrixPlan
	}
	var options hystrix.Options
	capacity, capacityDefined := configUnsigned(fields["max_concurrent"])
	millis, timeoutDefined := configUnsigned(fields["timeout_ms"])
	if !capacityDefined || !timeoutDefined || capacity > 65_536 || millis > 3_600_000 {
		return options, ErrHystrixPlan
	}
	options.MaxConcurrent = int(capacity)
	options.Timeout = time.Duration(millis) * time.Millisecond
	for key, value := range fields {
		switch key {
		case "max_concurrent", "timeout_ms":
		case "group":
			options.Group, ok = value.(string)
			if !named || !ok || !validNamedStoreName(options.Group) {
				return hystrix.Options{}, ErrHystrixPlan
			}
		case "tps_weight":
			if value != nil {
				options.TPS, ok = configUnsigned(value)
				if !ok {
					return hystrix.Options{}, ErrHystrixPlan
				}
			}
		default:
			return hystrix.Options{}, ErrHystrixPlan
		}
	}
	if named && options.Group == "" {
		return hystrix.Options{}, ErrHystrixPlan
	}
	return options, nil
}
