package napp

import (
	"context"
	"strings"

	core "nasa/namapper-core"
	notify "nasa/nanotify-core"
)

type sqlNotificationPatch struct {
	enabled    *bool
	provider   *string
	severity   *notify.Severity
	cooldown   *uint64
	sql        *bool
	characters *int
}

// defaultSQLNotificationRules 业务作用：提供与核心通知相同的完整默认声明，引用默认可选进程路由但不接线。
// 参数说明: 无。
// 返回：两路停用、无SQL、1024字符预算，慢warning60秒及错误error30秒。
func defaultSQLNotificationRules() (slow SQLNotificationRule, execution SQLNotificationRule) {
	slow = SQLNotificationRule{
		ProviderRef:          notify.DefaultProviderID,
		Severity:             notify.SeverityWarning,
		CooldownMilliseconds: 60000,
		MaxSQLCharacters:     1024,
	}
	execution = slow
	execution.Severity, execution.CooldownMilliseconds = notify.SeverityError, 30000
	return slow, execution
}

// sqlNotificationReadLayer 业务作用：完整验证本层通知及慢阈值叶子，方法层不能获得来源取池规则权限。
// 参数说明：
// - parent：父命名空间已经验证的原配置副本。
// - method：是否为方法覆盖。
// 返回：保留省略语义的三份patch，显式null或停用规则的非法叶子仍拒绝。
func sqlNotificationReadLayer(parent map[string]any, method bool) (sqlNotificationLayer, error) {
	var layer sqlNotificationLayer
	if _, err := connectionAcquireAlertChild(parent, method); err != nil {
		return layer, ErrSQLNotificationConfigInvalid
	}
	threshold, err := mapperSlowLogChild(parent)
	if err != nil {
		return layer, ErrSQLNotificationConfigInvalid
	}
	layer.threshold = threshold
	if value, found := parent["alerts"]; found {
		alerts := value.(map[string]any)
		layer.slow, err = sqlNotificationReadPatch(alerts, "slow_sql")
		if err == nil {
			layer.execution, err = sqlNotificationReadPatch(alerts, "execution_error")
		}
	}
	return layer, err
}

// sqlNotificationReadOverrides 业务作用：只允许原来源或方法参与继承，不能用未知名称预留未来通知权限。
// 参数说明：
// - ctx：逐项解析的原预算。
// - settings：同份SQL观测对象。
// - name：固定来源或方法覆盖字段。
// - permitted：原目录的有界名称集合。
// - method：是否为方法层，影响允许的父子树。
// 返回：最多原目录大小的完整patch表，任何非法项整体拒绝。
func sqlNotificationReadOverrides(ctx context.Context, settings map[string]any, name string, permitted map[string]struct{}, method bool) (map[string]sqlNotificationLayer, error) {
	value, found := settings[name]
	if !found {
		return nil, nil
	}
	objects, ok := value.(map[string]any)
	if !ok || len(objects) > len(permitted) {
		return nil, ErrSQLNotificationConfigInvalid
	}
	fields := []string{
		"console",
		"slow_sql",
		"execution_error",
		"acquire_wait",
		"transaction_slot_wait",
		"alerts",
	}
	if method {
		fields = []string{
			"slow_sql",
			"execution_error",
			"alerts",
		}
	}
	patches := make(map[string]sqlNotificationLayer, len(objects))
	for key, value := range objects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, known := permitted[key]; !known {
			// 原目录以外没有输出授权，空覆盖也不能为未来同名资源取得资格。
			return nil, ErrSQLNotificationConfigInvalid
		}
		object, err := connectionAcquireAlertObject(value, fields)
		if err != nil {
			return nil, ErrSQLNotificationConfigInvalid
		}
		patch, err := sqlNotificationReadLayer(object, method)
		if err != nil {
			return nil, err
		}
		patches[key] = patch
	}
	return patches, nil
}

// sqlNotificationReadPatch 业务作用：严格解析单路通知六个叶子，完整验证显式值而不把停用当作类型豁免。
// 参数说明：
// - parent：已经确认对象形状的alerts副本。
// - name：固定slow_sql或execution_error。
// 返回：省略保留继承，布尔、封闭严重度、引用及整数预算非法时整体拒绝，不执行外部方法。
func sqlNotificationReadPatch(parent map[string]any, name string) (sqlNotificationPatch, error) {
	var patch sqlNotificationPatch
	value, found := parent[name]
	if !found {
		return patch, nil
	}
	object, ok := value.(map[string]any)
	if !ok || len(object) > 6 {
		return patch, ErrSQLNotificationConfigInvalid
	}
	for name, value := range object {
		switch name {
		case "enabled", "include_sql":
			flag, ok := value.(bool)
			if !ok {
				return sqlNotificationPatch{}, ErrSQLNotificationConfigInvalid
			}
			if name == "enabled" {
				patch.enabled = &flag
			} else {
				patch.sql = &flag
			}
		case "provider_ref":
			text, ok := value.(string)
			if !ok || !notify.ValidProviderID(text) {
				return sqlNotificationPatch{}, ErrSQLNotificationConfigInvalid
			}
			text = strings.Clone(text)
			patch.provider = &text
		case "severity":
			text, ok := value.(string)
			if !ok {
				return sqlNotificationPatch{}, ErrSQLNotificationConfigInvalid
			}
			severity, valid := map[string]notify.Severity{
				"info":     notify.SeverityInfo,
				"warning":  notify.SeverityWarning,
				"error":    notify.SeverityError,
				"critical": notify.SeverityCritical,
			}[text]
			if !valid {
				return sqlNotificationPatch{}, ErrSQLNotificationConfigInvalid
			}
			patch.severity = &severity
		case "cooldown_ms", "max_sql_chars":
			minimum, maximum := uint64(0), core.MaxMapperLogCooldownMilliseconds
			if name == "max_sql_chars" {
				minimum, maximum = 128, notify.MaxNotificationSQLCharacters
			}
			number, valid := metricsScrapeInteger(value, minimum, maximum)
			if !valid {
				return sqlNotificationPatch{}, ErrSQLNotificationConfigInvalid
			}
			if name == "cooldown_ms" {
				patch.cooldown = &number
			} else {
				characters := int(number)
				patch.characters = &characters
			}
		default:
			return sqlNotificationPatch{}, ErrSQLNotificationConfigInvalid
		}
	}
	return patch, nil
}

// apply 业务作用：仅替换本层显式声明的通知叶子，不重置省略值或改变其它事件。
// 参数说明：
// - rule：本方法独立完整通知规则。
// 返回：规则就地更新，不修改patch、配置树或其它方法，不接线队列。
func (p sqlNotificationPatch) apply(rule *SQLNotificationRule) {
	if p.enabled != nil {
		rule.Enabled = *p.enabled
	}
	if p.provider != nil {
		rule.ProviderRef = *p.provider
	}
	if p.severity != nil {
		rule.Severity = *p.severity
	}
	if p.cooldown != nil {
		rule.CooldownMilliseconds = *p.cooldown
	}
	if p.sql != nil {
		rule.IncludeSQL = *p.sql
	}
	if p.characters != nil {
		rule.MaxSQLCharacters = *p.characters
	}
}
