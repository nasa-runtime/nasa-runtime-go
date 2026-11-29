package nametrics_platform

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

const (
	instanceLabels = "deployment_environment,cluster,service_name,service_instance_id"
	operationGroup = "deployment_environment,cluster,service_name,driver,datasource,method"
	poolGroup      = "deployment_environment,cluster,service_name,driver,datasource"
	providerGroup  = "deployment_environment,cluster,service_name,provider"
)

// RulePlan 固定同一部署的 Prometheus 规则、推送心跳周期和外部期望实例指标。
type RulePlan struct {
	scope          *scopeState
	discovery      DiscoveryMode
	settings       AlertOptions
	remoteInterval time.Duration
}

type platformAlert struct {
	Alert       string            `json:"alert"`
	Expression  string            `json:"expr"`
	For         string            `json:"for"`
	Labels      map[string]any    `json:"labels"`
	Annotations map[string]string `json:"annotations"`
}

type platformRuleGroup struct {
	Name     string          `json:"name"`
	Interval string          `json:"interval"`
	Rules    []platformAlert `json:"rules"`
}

// NewRulePlan 业务作用：按已经冻结的主发现方式生成同部署告警计划，确保推送与抓取采用各自实际可用证据。
// 参数说明：
// - discovery：本部署的固定发现计划。
// - options：全部规则的稳定配置及外部权威指标名。
// - remoteInterval：推送采样周期，必须能覆盖实例心跳读取窗口。
// 返回：经严格审计的独立规则计划，任何输入非法立即拒绝，不读取业务或远端数据。
func NewRulePlan(discovery *DiscoveryPlan, options AlertOptions, remoteInterval time.Duration) (*RulePlan, error) {
	if discovery == nil || discovery.state == nil || !validMilliseconds(remoteInterval, time.Second, 300*time.Second) {
		return nil, ErrInvalid
	}
	if err := options.validate(); err != nil {
		return nil, err
	}
	return &RulePlan{
		scope:          discovery.state.scope,
		discovery:      discovery.state.options.Mode,
		settings:       options,
		remoteInterval: remoteInterval,
	}, nil
}

// PrometheusRules 业务作用：交付固定部署归属的 Prometheus 规则文件内容，可由平台严格验证后加载。
// 参数说明: 无。
// 返回：独立 JSON，直接符合规则 YAML 结构。停用时保留原组名及空规则列表。
func (p *RulePlan) PrometheusRules() ([]byte, error) {
	if p == nil || p.scope == nil {
		return nil, ErrInvalid
	}
	groups := []platformRuleGroup{{
		Name:     p.scope.ownerID("rules"),
		Interval: milliseconds(p.settings.EvaluationInterval),
		Rules:    p.rules(),
	}}
	return json.Marshal(map[string]any{"groups": groups})
}

// rules 业务作用：生成完整指标规则，并以唯一合格实例保护统计聚合，重复或失败的目标不参与业务比率。
// 参数说明: 无。
// 返回：固定顺序的启用规则，标签和表达式只包含已校验范围与参数。
func (p *RulePlan) rules() []platformAlert {
	rules := make([]platformAlert, 0, 10)
	a := p.settings
	if !a.Enabled {
		return rules
	}
	selector := p.scope.selector()
	query := platformQuery{
		selector: selector,
		eligible: eligibleInstances(selector),
	}
	var policy any
	if a.NotificationPolicy != "" {
		policy = a.NotificationPolicy
	}
	owner := p.scope.ownerID("owner")
	add := func(name string, rule RuleHold, expression string) {
		if !rule.Enabled {
			return
		}
		rules = append(rules, platformAlert{
			Alert:      name,
			Expression: expression,
			For:        milliseconds(rule.Hold),
			Labels: map[string]any{
				"severity":                "warning",
				"nasa_owner":              owner,
				"notification_policy_ref": policy,
			},
			Annotations: map[string]string{"summary": name},
		})
	}
	add("MapperExecutionErrorRate", a.ErrorRate.RuleHold, fmt.Sprintf("(%s / clamp_min(%s,1e-12)) > %s",
		query.sumRate("namapper_db_client_operations_total", `,outcome!~"ok|not_found|cancelled"`, a.ErrorRate.Window),
		query.sumRate("namapper_db_client_operations_total", "", a.ErrorRate.Window), number(a.ErrorRate.Threshold)))
	add("MapperSuccessfulP99", a.SuccessfulP99.RuleHold, fmt.Sprintf("%s > %s",
		query.quantile("namapper_db_client_duration_seconds", a.SuccessfulP99.Window), number(a.SuccessfulP99.Threshold.Seconds())))
	pool := query.vector("natx_pool_connections", `,state="in_use"`)
	capacity := query.vector("natx_pool_max_connections", "")
	saturation := number(a.PoolSaturation.Threshold)
	add("DatasourcePoolSaturation", a.PoolSaturation.RuleHold, fmt.Sprintf(
		"(sum by (%s) (%s) / clamp_min(sum by (%s) (%s),1) > %s) or (max by (%s) (%s / ignoring(state) clamp_min(%s,1)) > %s)",
		poolGroup, pool, poolGroup, capacity, saturation, poolGroup, pool, capacity, saturation))
	add("DatasourceAcquireTimeout", a.AcquireTimeout.RuleHold, fmt.Sprintf("sum by (%s) (%s) >= %d", poolGroup,
		query.increase("natx_connection_acquires_total", `,outcome="timeout"`, a.AcquireTimeout.Window), a.AcquireTimeout.Threshold))
	add("TransactionSlotWaitP99", a.TransactionSlotWait.RuleHold, fmt.Sprintf("%s > %s",
		query.quantile("natx_transaction_slot_wait_duration_seconds", a.TransactionSlotWait.Window), number(a.TransactionSlotWait.Threshold.Seconds())))
	add("MapperStreamCancellation", a.StreamCancellation.RuleHold,
		query.minimumRate(operationGroup, "namapper_streams_total", `,outcome="cancelled"`, `,outcome!="cancelled_before_poll"`, a.StreamCancellation))
	add("NotificationQueueSaturation", a.NotificationQueue.RuleHold, fmt.Sprintf(
		"max by (deployment_environment,cluster,service_name) (%s / clamp_min(%s,1)) > %s",
		query.vector("nanotify_queue_depth", ""), query.vector("nanotify_queue_capacity", ""), number(a.NotificationQueue.Threshold)))
	add("NotificationProviderFailureRate", a.ProviderFailureRate.RuleHold,
		query.minimumRate(providerGroup, "nanotify_deliveries_total", `,outcome!="accepted"`, "", a.ProviderFailureRate))
	availability := fmt.Sprintf("up{%s} == 0", selector)
	if p.discovery == DiscoveryRemote {
		availability = p.remoteAvailability(selector)
	}
	add("ObservabilityInstanceDown", a.InstanceDown.RuleHold, availability)
	add("ObservabilityIdentityCollision", a.IdentityCollision, fmt.Sprintf(
		"(count by (%s) (napp_instance_info{%s}) > 1) or ((scrape_samples_scraped{%s} - scrape_samples_post_metric_relabeling{%s}) > 0)",
		instanceLabels, selector, selector, selector))
	return rules
}

// selector 业务作用：锁定平台规则和看板使用的服务、集群与部署环境。
// 参数说明: 无。
// 返回：按稳定顺序组成的 PromQL 精确标签选择器。
func (s *scopeState) selector() string {
	return fmt.Sprintf("cluster=%q,deployment_environment=%q,service_name=%q", s.cluster, s.environment, s.service)
}

// eligibleInstances 业务作用：为业务聚合统一选择身份唯一且抓取有效的实例。
// 参数说明：
// - selector：同一部署及已允许的面板筛选范围。
// 返回：有原数据且身份唯一的实例向量，远端推送实例可在没有 up 时参与。
func eligibleInstances(selector string) string {
	return fmt.Sprintf("((count by (%s) (napp_instance_info{%s}) == 1) unless on (%s) count by (%s) (napp_instance_info{%s} and on (job,instance) (up == 0)))",
		instanceLabels, selector, instanceLabels, instanceLabels, selector)
}

// expectedInstances 业务作用：从外部持续库存取得按业务实例键去重的期望集合。
// 参数说明：
// - selector：本部署被授权范围。
// 返回：值为一且业务实例名合法的集合，允许外部额外标签而不改变归属。
func (p *RulePlan) expectedInstances(selector string) string {
	return fmt.Sprintf(`max by (%s) (%s{%s,service_instance_id=~"[A-Za-z0-9_.-]{1,128}"} == 1)`,
		instanceLabels, p.settings.InstanceDown.ExpectedMetric, selector)
}

// heartbeat 业务作用：在足以覆盖失联阈值的窗口查询当前期望实例的最新进程心跳。
// 参数说明：
// - selector：查询使用的固定部署范围。
// 返回：按业务实例键保留最新有权心跳，缺少库存约束时保持空向量。
func (p *RulePlan) heartbeat(selector string) string {
	window := max(5*time.Minute, 3*p.remoteInterval+p.settings.EvaluationInterval)
	return fmt.Sprintf("(max by (%s) (last_over_time(napp_observability_heartbeat_unixtime_seconds{%s}[%s]))) and on (%s) (%s)",
		instanceLabels, selector, milliseconds(window), instanceLabels, p.expectedInstances(selector))
}

// remoteAvailability 业务作用：同时识别超过阈值的旧心跳和应在线却完全没有心跳的实例。
// 参数说明：
// - selector：当前服务部署范围。
// 返回：旧心跳年龄或缺席告警。外部库存失效时不凭残留样本推断在线状态。
func (p *RulePlan) remoteAvailability(selector string) string {
	heartbeat := p.heartbeat(selector)
	return fmt.Sprintf("((time() - (%s)) > %s) or ((%s) unless on (%s) (%s))",
		heartbeat, number(3*p.remoteInterval.Seconds()), p.expectedInstances(selector), instanceLabels, heartbeat)
}

type platformQuery struct {
	selector string
	eligible string
}

// scoped 业务作用：在任何聚合之前只保留同一组具备实例资格的原始查询结果。
// 参数说明：
// - expression：保留业务实例主键的查询。
// 返回：通过资格门禁的表达式，缺失数据保持缺失。
func (q platformQuery) scoped(expression string) string {
	return fmt.Sprintf("((%s) and on (%s) %s)", expression, instanceLabels, q.eligible)
}

// vector 业务作用：读取受部署及实例门禁保护的当前值。
// 参数说明：
// - metric：固定业务指标名称。
// - extra：规则内的固定附加标签条件。
// 返回：保留原维度的瞬时向量表达式。
func (q platformQuery) vector(metric, extra string) string {
	return q.scoped(fmt.Sprintf("%s{%s%s}", metric, q.selector, extra))
}

// increase 业务作用：在聚合前按原实例读取定长窗口内的计数增量。
// 参数说明：
// - metric：固定累计业务指标名称。
// - extra：该规则追加的状态限制。
// - window：至少覆盖两个求值周期的窗口。
// 返回：经原实例门禁的增量表达式。
func (q platformQuery) increase(metric, extra string, window time.Duration) string {
	return q.scoped(fmt.Sprintf("increase(%s{%s%s}[%s])", metric, q.selector, extra, milliseconds(window)))
}

// sumRate 业务作用：在应用实例有效后才按业务操作维度聚合各自计数速率。
// 参数说明：
// - metric：固定累计指标。
// - extra：可选固定状态条件。
// - window：原聚合窗口。
// 返回：按固定操作维度求和的速率表达式。
func (q platformQuery) sumRate(metric, extra string, window time.Duration) string {
	value := q.scoped(fmt.Sprintf("rate(%s{%s%s}[%s])", metric, q.selector, extra, milliseconds(window)))
	return fmt.Sprintf("sum by (%s) (%s)", operationGroup, value)
}

// quantile 业务作用：只读取成功状态的累计分桶并在相同业务操作维度构造 P99。
// 参数说明：
// - metric：固定的直方图原族名。
// - window：累积速率窗口。
// 返回：合格实例的成功耗时 P99 表达式。
func (q platformQuery) quantile(metric string, window time.Duration) string {
	value := q.scoped(fmt.Sprintf(`rate(%s_bucket{%s,status="success"}[%s])`, metric, q.selector, milliseconds(window)))
	return fmt.Sprintf("histogram_quantile(0.99,sum by (le,%s) (%s))", operationGroup, value)
}

// minimumRate 业务作用：联合失败比例和最小业务量，防止低样本触发比率规则。
// 参数说明：
// - group：该规则使用的固定分组维度。
// - metric：固定累计族名。
// - bad：纳入分子的业务结果条件。
// - denominator：纳入分母的固定可选条件。
// - rule：完整窗口、阈值和最小量。
// 返回：满足比例且业务量达到下限的查询表达式。
func (q platformQuery) minimumRate(group, metric, bad, denominator string, rule MinimumRateAlert) string {
	total := fmt.Sprintf("sum by (%s) (%s)", group, q.increase(metric, denominator, rule.Window))
	return fmt.Sprintf("(sum by (%s) (%s) / clamp_min(%s,1) > %s) and (%s >= %d)",
		group, q.increase(metric, bad, rule.Window), total, number(rule.Threshold), total, rule.Minimum)
}

// number 业务作用：以精确可重复的十进制表示写入已验证的 PromQL 数值阈值。
// 参数说明：
// - value：有限已经过验证的阈值。
// 返回：适合 PromQL 的稳定十进制文字。
func number(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}
