package nametrics_platform

import (
	"encoding/json"
	"fmt"
	"slices"
)

type DatasourceMode string

const (
	DatasourceManaged  DatasourceMode = "managed"
	DatasourceExisting DatasourceMode = "existing"
)

// DashboardOptions 固定数据源引用与当前部署需要的面板范围。
type DashboardOptions struct {
	DatasourceMode DatasourceMode
	DatasourceUID  string
	Mapper         bool
	Datasource     bool
	Notifications  bool
	Interfaces     bool
}

// DashboardPlan 固定原部署的看板、Grafana 数据源 UID 及只读资源模型。
type DashboardPlan struct {
	scope   *scopeState
	options DashboardOptions
	uid     string
}

type dashboardPanel struct {
	title string
	query string
}

// DefaultDashboardOptions 业务作用：启用默认受管数据源和四类部署看板。
// 参数说明: 无。
// 返回：资源归属派生数据源 UID，并展示 Mapper、数据源、通知与接口指标。
func DefaultDashboardOptions() DashboardOptions {
	return DashboardOptions{
		DatasourceMode: DatasourceManaged,
		Mapper:         true,
		Datasource:     true,
		Notifications:  true,
		Interfaces:     true,
	}
}

// NewDashboardPlan 业务作用：为同一部署冻结所有查询对既有或受管 Prometheus 数据源的统一引用。
// 参数说明：
// - scope：原冻结部署范围。
// - options：同一 Grafana 组织将使用的数据源 UID 和各类面板开关。
// 返回：独立看板计划。既有数据源需要明确 UID，非法模式或资源名拒绝。
func NewDashboardPlan(scope *Scope, options DashboardOptions) (*DashboardPlan, error) {
	if scope == nil || scope.state == nil || options.DatasourceMode != DatasourceManaged && options.DatasourceMode != DatasourceExisting ||
		options.DatasourceUID != "" && !validIdentifier(options.DatasourceUID, 128) || options.DatasourceMode == DatasourceExisting && options.DatasourceUID == "" {
		return nil, ErrInvalid
	}
	uid := options.DatasourceUID
	if uid == "" {
		uid = scope.state.ownerID("datasource")
	}
	return &DashboardPlan{
		scope:   scope.state,
		options: options,
		uid:     uid,
	}, nil
}

// DatasourceUID 业务作用：取得全部看板与 Grafana 规则共享的明确 Prometheus 数据源引用。
// 参数说明: 无。
// 返回：原冻结 UID，零值计划拒绝。
func (p *DashboardPlan) DatasourceUID() (string, error) {
	if p == nil || p.scope == nil {
		return "", ErrInvalid
	}
	return p.uid, nil
}

// Dashboards 业务作用：生成完整 Grafana 模型，保持固定部署标签和可下钻的实例维度。
// 参数说明: 无。
// 返回：各启用看板的独立 JSON 数组，空计划拒绝，禁用的看板不进入结果。
func (p *DashboardPlan) Dashboards() ([]byte, error) {
	if p == nil || p.scope == nil {
		return nil, ErrInvalid
	}
	return json.Marshal(p.models())
}

// models 业务作用：将各启用的查询组绑定稳定 UID、原归属标签和相同数据源。
// 参数说明: 无。
// 返回：可以独立提交给 Grafana 的完整 Dashboard 模型列表。
func (p *DashboardPlan) models() []map[string]any {
	queries := newDashboardQueries()
	models := make([]map[string]any, 0, 4)
	for _, group := range []struct {
		name   string
		active bool
		panels func() []dashboardPanel
	}{
		{
			name:   "mapper",
			active: p.options.Mapper,
			panels: queries.mapperPanels,
		},
		{
			name:   "datasource",
			active: p.options.Datasource,
			panels: queries.datasourcePanels,
		},
		{
			name:   "notifications",
			active: p.options.Notifications,
			panels: queries.notificationPanels,
		},
		{
			name:   "interfaces",
			active: p.options.Interfaces,
			panels: queries.interfacePanels,
		},
	} {
		if group.active {
			models = append(models, p.model(group.name, group.panels()))
		}
	}
	return models
}

// model 业务作用：渲染具有固定归属、范围变量和一致数据源的单个看板。
// 参数说明：
// - name：看板所属固定类别。
// - queries：该类别完整的标题和 PromQL 目标。
// 返回：Grafana JSON 模型，空查询结果显示无数据，资源保留原 owner 标记供未来调和。
func (p *DashboardPlan) model(name string, queries []dashboardPanel) map[string]any {
	datasource := map[string]string{
		"type": "prometheus",
		"uid":  p.uid,
	}
	panels := make([]map[string]any, 0, len(queries))
	for index, item := range queries {
		panels = append(panels, map[string]any{
			"id":         index + 1,
			"title":      item.title,
			"type":       "timeseries",
			"datasource": datasource,
			"gridPos": map[string]int{
				"x": (index % 2) * 12,
				"y": (index / 2) * 8,
				"w": 12,
				"h": 8,
			},
			"targets": []map[string]string{{
				"refId": "A",
				"expr":  item.query,
			}},
			"fieldConfig": map[string]any{"defaults": map[string]string{"noValue": "无数据"}},
		})
	}
	return map[string]any{
		"uid":           p.scope.ownerID(name),
		"title":         "NASA " + name,
		"tags":          []string{"nasa-owner:" + p.scope.ownerID("owner")},
		"schemaVersion": 39,
		"version":       0,
		"editable":      false,
		"timezone":      "browser",
		"refresh":       "30s",
		"time": map[string]string{
			"from": "now-1h",
			"to":   "now",
		},
		"templating": map[string]any{"list": p.variables(datasource)},
		"panels":     panels,
	}
}

// variables 业务作用：默认选择原部署的环境与集群，可沿同一数据源按业务和实例维度下钻。
// 参数说明：
// - datasource：原 Grafana Prometheus 资源引用。
// 返回：固定顺序的环境、集群、业务及操作变量列表。
func (p *DashboardPlan) variables(datasource map[string]string) []map[string]any {
	names := []string{"environment", "cluster", "service", "version", "driver", "datasource", "operation", "method", "instance"}
	labels := []string{"deployment_environment", "cluster", "service_name", "service_version", "driver", "datasource", "operation", "method", "service_instance_id"}
	variables := make([]map[string]any, 0, len(names))
	for index, name := range names {
		value, filter, multiple := "$__all", `deployment_environment=~"$environment",cluster=~"$cluster"`, true
		switch name {
		case "environment":
			value, filter, multiple = p.scope.environment, "", false
		case "cluster":
			value, filter, multiple = p.scope.cluster, `deployment_environment=~"$environment"`, false
		}
		source := "napp_instance_info"
		if slices.Contains([]string{"driver", "datasource", "operation", "method"}, name) {
			source = "namapper_method_calls_total"
		}
		variables = append(variables, map[string]any{
			"name":       name,
			"type":       "query",
			"datasource": datasource,
			"query":      fmt.Sprintf("label_values(%s{%s}, %s)", source, filter, labels[index]),
			"refresh":    1,
			"multi":      multiple,
			"includeAll": multiple,
			"allValue":   ".*",
			"current": map[string]string{
				"text":  value,
				"value": value,
			},
		})
	}
	return variables
}
