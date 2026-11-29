package nametrics_platform

import (
	"fmt"
	"time"
)

// grafanaRuleGroup 业务作用：把已冻结的同 owner 告警表达式转换为 Grafana 可提交的规则组。
// 参数说明：
// - datasource：本轮已确认的 Prometheus 数据源 UID。
// - folder：同 owner 的 Grafana 目录 UID。
// 返回：启用规则组。无启用项时返回空，避免创建无逐规则归属证据的组。
func (p *RulePlan) grafanaRuleGroup(datasource, folder string) map[string]any {
	source := p.rules()
	if len(source) == 0 {
		return nil
	}
	rules := make([]map[string]any, 0, len(source))
	for _, item := range source {
		labels := map[string]string{
			"severity":   "warning",
			"nasa_owner": p.scope.ownerID("owner"),
		}
		if p.settings.NotificationPolicy != "" {
			labels["notification_policy_ref"] = p.settings.NotificationPolicy
		}
		rules = append(rules, map[string]any{
			"uid":          p.scope.ownerID(item.Alert),
			"title":        item.Alert,
			"condition":    "C",
			"for":          item.For,
			"noDataState":  "NoData",
			"execErrState": "Error",
			"labels":       labels,
			"annotations":  item.Annotations,
			"data":         p.grafanaRuleData(item, datasource),
		})
	}
	return map[string]any{
		"name":      p.scope.ownerID("rules"),
		"folderUid": folder,
		"interval":  p.settings.EvaluationInterval / time.Second,
		"rules":     rules,
	}
}

// grafanaRuleData 业务作用：绑定实际 Prometheus 查询及仅判断已存在样本的阈值表达式。
// 参数说明：
// - rule：同部署已经生成的原业务告警。
// - datasource：已确认的数据源 UID。
// 返回：即时查询 A 和 Grafana 阈值 C 的完整模型。
func (p *RulePlan) grafanaRuleData(rule platformAlert, datasource string) []map[string]any {
	return []map[string]any{
		{
			"refId": "A",
			"relativeTimeRange": map[string]any{
				"from": (p.settings.EvaluationInterval / time.Second) * 2,
				"to":   0,
			},
			"datasourceUid": datasource,
			"model": map[string]any{
				"refId":   "A",
				"expr":    p.grafanaCondition(rule),
				"instant": true,
				"range":   false,
			},
		},
		{
			"refId": "C",
			"relativeTimeRange": map[string]int{
				"from": 0,
				"to":   0,
			},
			"datasourceUid": "__expr__",
			"model": map[string]any{
				"refId":      "C",
				"type":       "threshold",
				"expression": "A",
				"conditions": []map[string]any{{
					"evaluator": map[string]any{
						"type":   "gt",
						"params": []int{0},
					},
					"operator": map[string]string{"type": "and"},
					"reducer": map[string]any{
						"type":   "last",
						"params": []int{},
					},
					"type": "query",
				}},
			},
		},
	}
}

// grafanaCondition 业务作用：给真实存在的健康样本补零，同时保留原告警向量及数据完全缺席的事实。
// 参数说明：
// - rule：已经生成的同范围 Prometheus 规则及名称。
// 返回：Grafana 零或一表达式。使用同一实例门禁或期望库存定义健康基线。
func (p *RulePlan) grafanaCondition(rule platformAlert) string {
	selector := p.scope.selector()
	query := platformQuery{
		selector: selector,
		eligible: eligibleInstances(selector),
	}
	metric, group := "namapper_db_client_operations_total", operationGroup
	var baseline string
	switch rule.Alert {
	case "DatasourcePoolSaturation":
		metric, group = "natx_pool_max_connections", poolGroup
	case "DatasourceAcquireTimeout":
		metric, group = "natx_connection_acquires_total", poolGroup
	case "TransactionSlotWaitP99":
		metric = "natx_transaction_slot_waits_total"
	case "MapperStreamCancellation":
		metric = "namapper_streams_total"
	case "NotificationQueueSaturation":
		metric, group = "nanotify_queue_capacity", "deployment_environment,cluster,service_name"
	case "NotificationProviderFailureRate":
		metric, group = "nanotify_deliveries_total", providerGroup
	case "ObservabilityInstanceDown":
		if p.discovery == DiscoveryRemote {
			baseline = p.heartbeat(selector)
		} else {
			baseline = "up{" + selector + "}"
		}
	case "ObservabilityIdentityCollision":
		baseline = fmt.Sprintf("count by (%s) (napp_instance_info{%s})", instanceLabels, selector)
	}
	if baseline == "" {
		baseline = fmt.Sprintf("sum by (%s) (%s)", group, query.vector(metric, ""))
	}
	return fmt.Sprintf("((%s) * 0 + 1) or ((%s) * 0)", rule.Expression, baseline)
}
