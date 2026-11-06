package napp

import (
	"context"
	"errors"

	"nasa/naml"
)

// ConfigFreezeMode 选择启动后不可变的完整值或显式启用名称集合。
type ConfigFreezeMode uint8

const (
	// ConfigFreezeValue 比较完整类型化子树，缺失与null不同。
	ConfigFreezeValue ConfigFreezeMode = iota
	// ConfigFreezeEnabledNames 只比较对象中enabled恰为布尔true的条目名称，不验证条目结构。
	ConfigFreezeEnabledNames
)

const (
	// MaxConfigFreezeRules 限制每次加载中重复子树读取及比较的次数，重叠路径仍逐项计费。
	MaxConfigFreezeRules = 64
	// MaxConfigFreezePathBytes 限制全部冻结规则的路径文本总量，每条另受naml严格路径额度约束。
	MaxConfigFreezePathBytes = 64 << 10
)

// ErrConfigReloadRestartRequired 表示候选改变启动时冻结的业务合同，整帧拒绝且当前运行态继续有效。
var ErrConfigReloadRestartRequired = errors.New("napp: frozen configuration changed; restart required")

// ConfigFreezeRule 声明一个必须以启动快照为基线的配置约束，不从最近成功版本重新取基线。
type ConfigFreezeRule struct {
	// Path 使用naml严格路径，空串表示全树；重叠路径各自占规则和比较额度。
	Path string
	// Mode 零值为完整值冻结；名称模式只约束显式启用集合，结构校验仍由Validate负责。
	Mode ConfigFreezeMode
}

// freezeConfigRules 业务作用：在构造配置owner时复制并验证全部冻结声明，保证后续不会扩大热更权限。
// 参数说明：
// - ctx：逐规则路径验证与初始子树读取的取消和期限。
// - initial：已实际应用的初始配置快照，不能为nil。
// - rules：宿主声明，最多64项且总路径文本不超过64KiB。
// 返回：私有规则副本；重复字面路径、未知模式、非法路径或容量超界时不交付任何规则。
func freezeConfigRules(ctx context.Context, initial *ConfigSnapshot, rules []ConfigFreezeRule) ([]ConfigFreezeRule, error) {
	if len(rules) > MaxConfigFreezeRules {
		return nil, ErrConfigReloadCapacity
	}
	remaining := MaxConfigFreezePathBytes
	seen := make(map[string]struct{}, len(rules))
	frozen := make([]ConfigFreezeRule, len(rules))
	for index, rule := range rules {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(rule.Path) > remaining {
			return nil, ErrConfigReloadCapacity
		}
		remaining -= len(rule.Path)
		if rule.Mode != ConfigFreezeValue && rule.Mode != ConfigFreezeEnabledNames {
			return nil, ErrConfigReloadInvalid
		}
		if _, exists := seen[rule.Path]; exists {
			return nil, ErrConfigReloadInvalid
		}
		seen[rule.Path] = struct{}{}
		if _, _, err := initial.Lookup(ctx, rule.Path); err != nil {
			return nil, err
		}
		frozen[index] = rule
	}
	return frozen, nil
}

// checkFrozenConfig 业务作用：在资源准备与来源观察接受之前拒绝改变启动合同的完整候选。
// 参数说明：
// - ctx：每个子树读取、节点与名称比较的取消和期限。
// - candidate：本次完整候选值，已受单候选1MiB与来源树额度约束。
// 返回：全部规则仍与启动快照一致时成功；任一差异要求重启并拒绝整帧，不修改版本、目标或观察状态。
func (r *FileConfigReloader) checkFrozenConfig(ctx context.Context, candidate *naml.Resolution) error {
	for _, rule := range r.options.Frozen {
		previous, existed, err := r.initial.Lookup(ctx, rule.Path)
		if err != nil {
			return err
		}
		current, present, err := candidate.Lookup(ctx, rule.Path)
		if err != nil {
			return err
		}
		var same bool
		if rule.Mode == ConfigFreezeEnabledNames {
			same, err = sameEnabledConfigNames(ctx, previous, current)
		} else if existed == present {
			same, err = sameConfigAuthority(ctx, previous, current)
		}
		if err != nil {
			return err
		}
		// 不能把新增连接名或信任配置发布到仍持旧客户端的业务视图，也不接受该帧来源观察。
		if !same {
			return ErrConfigReloadRestartRequired
		}
	}
	return ctx.Err()
}

// sameEnabledConfigNames 业务作用：只核对启动时显式启用的命名目录，不把参数变更误当资源身份增删。
// 参数说明：
// - ctx：逐条目比较的取消和期限。
// - previous：启动子树，缺失、null或非对象视为没有显式启用项。
// - current：当前候选子树，只有对象条目中的enabled布尔true计入集合。
// 返回：启用名称完全相同时为true；不归一化名称，不校验其它字段或执行启停动作。
func sameEnabledConfigNames(ctx context.Context, previous, current any) (bool, error) {
	left, _ := previous.(map[string]any)
	right, _ := current.(map[string]any)
	count := 0
	for name, value := range left {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if configNameEnabled(value) {
			if !configNameEnabled(right[name]) {
				return false, nil
			}
			count++
		}
	}
	for _, value := range right {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if configNameEnabled(value) {
			count--
		}
	}
	return count == 0, ctx.Err()
}

// configNameEnabled 业务作用：以显式布尔开关提取命名计划身份，避免字符串或数字被隐式当成启用。
// 参数说明：
// - value：单个命名条目，只读取对象的enabled字段。
// 返回：仅enabled恰为true时成立，其它类型和缺失均不属于启用集合。
func configNameEnabled(value any) bool {
	plan, _ := value.(map[string]any)
	enabled, _ := plan["enabled"].(bool)
	return enabled
}
