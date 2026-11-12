package napp

import (
	"strings"

	notify "nasa/nanotify-core"
	"nasa/natx"
)

// connectionAcquireAlertObject 业务作用：复用固定SQL命名空间对象门禁，不把未知或非对象字段交给逐叶继承。
// 参数说明：
// - value：原配置独立节点。
// - allowed：该层允许的固定对象子树名。
// 返回：原对象；错误归为本配置固定类型，不检查任意错误方法或解释其它能力内部叶子。
func connectionAcquireAlertObject(value any, allowed []string) (map[string]any, error) {
	object, err := connectionWaitLogObject(value, allowed)
	if err != nil {
		return nil, ErrConnectionAcquireAlertConfigInvalid
	}
	return object, nil
}

// connectionAcquireAlertChild 业务作用：解析来源层的五个通知叶子，并拒绝方法层取得取池通知权限。
// 参数说明：
// - parent：已经确认父命名空间的对象。
// - method：是否处于方法覆盖，方法只允许慢SQL及执行错误通知对象。
// 返回：完整校验的可选叶子；空对象保持继承，显式null、未知叶子或停用规则中的非法值仍拒绝。
func connectionAcquireAlertChild(parent map[string]any, method bool) (connectionAcquireAlertPatch, error) {
	var patch connectionAcquireAlertPatch
	value, found := parent["alerts"]
	if !found {
		return patch, nil
	}
	allowed := []string{
		"slow_sql",
		"execution_error",
		"acquire_timeout",
	}
	if method {
		// 连接超时属于原来源，不能从方法覆盖扩大固定用途或改变路由。
		allowed = allowed[:2]
	}
	alerts, err := connectionAcquireAlertObject(value, allowed)
	if err != nil {
		return patch, err
	}
	value, found = alerts["acquire_timeout"]
	if !found {
		return patch, nil
	}
	object, ok := value.(map[string]any)
	if !ok || len(object) > 5 {
		return patch, ErrConnectionAcquireAlertConfigInvalid
	}
	for name, value := range object {
		switch name {
		case "enabled":
			flag, ok := value.(bool)
			if !ok {
				return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
			}
			patch.enabled = &flag
		case "provider_ref":
			text, ok := value.(string)
			if !ok || !notify.ValidProviderID(text) {
				return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
			}
			text = strings.Clone(text)
			patch.provider = &text
		case "severity":
			text, ok := value.(string)
			if !ok {
				return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
			}
			severity, ok := map[string]notify.Severity{
				"info":     notify.SeverityInfo,
				"warning":  notify.SeverityWarning,
				"error":    notify.SeverityError,
				"critical": notify.SeverityCritical,
			}[text]
			if !ok {
				return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
			}
			patch.severity = &severity
		case "cooldown_ms":
			number, valid := metricsScrapeInteger(value, 0, 86400000)
			if !valid {
				return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
			}
			patch.cooldown = &number
		case "purposes":
			values, ok := value.([]any)
			if !ok || len(values) == 0 || len(values) > 4 {
				return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
			}
			var seen [4]bool
			patch.purposes = make([]natx.ConnectionPurpose, len(values))
			for index, value := range values {
				text, ok := value.(string)
				if !ok {
					return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
				}
				purpose, ok := map[string]natx.ConnectionPurpose{
					"mapper":    natx.ConnectionPurposeMapper,
					"migration": natx.ConnectionPurposeMigration,
					"probe":     natx.ConnectionPurposeProbe,
					"direct":    natx.ConnectionPurposeDirect,
				}[text]
				if !ok || seen[purpose-1] {
					return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
				}
				seen[purpose-1] = true
				patch.purposes[index] = purpose
			}
		default:
			return connectionAcquireAlertPatch{}, ErrConnectionAcquireAlertConfigInvalid
		}
	}
	return patch, nil
}

// apply 业务作用：只覆盖本层显式叶子，保持全局至来源继承中的其它原值。
// 参数说明：
// - rule：当前来源独立的完整通知规则。
// 返回：更新本规则，不修改patch、队列或共享默认值，不创建发送许可。
func (p connectionAcquireAlertPatch) apply(rule *ConnectionAcquireAlertRule) {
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
	if p.purposes != nil {
		rule.Purposes = append([]natx.ConnectionPurpose(nil), p.purposes...)
	}
}
