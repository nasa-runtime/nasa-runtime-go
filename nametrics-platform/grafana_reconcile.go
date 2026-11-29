package nametrics_platform

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
)

// Reconcile 业务作用：按固定范围调和数据源、目录、看板和告警组；相同运行实例只执行一轮在途操作。
// 参数说明：
// - ctx：完整一轮读取、资格复验、写入与真实返回的预算。
// 返回：本轮确认后成功。资源属于其他 owner、版本冲突、权限丢失或接收失败时停止余下动作。
func (g *GrafanaReconciler) Reconcile(ctx context.Context) error {
	if ctx == nil || g == nil || g.slot == nil {
		return ErrInvalid
	}
	select {
	case g.slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() {
		<-g.slot
	}()
	// 控制面已失权时在读取凭据或访问 Grafana 之前拒绝，后续每次变更再分别复验。
	if err := g.authority.guard(ctx, func(ctx context.Context) error {
		return ctx.Err()
	}); err != nil {
		return err
	}
	scope := g.dashboards.scope
	owner := scope.ownerID("owner")
	if err := g.reconcileDatasource(ctx, owner); err != nil {
		return err
	}
	folder := scope.ownerID("folder")
	if err := g.reconcileFolder(ctx, folder, owner); err != nil {
		return err
	}
	for _, dashboard := range g.dashboards.models() {
		if err := g.reconcileDashboard(ctx, dashboard, folder, owner); err != nil {
			return err
		}
	}
	return g.reconcileAlertGroup(ctx, folder, owner)
}

// reconcileDatasource 业务作用：校验既有 Prometheus 引用，或只管理明确由同部署拥有的数据源。
// 参数说明：
// - ctx：原调和预算。
// - owner：当前部署唯一归属标签。
// 返回：有效原数据源已确认时成功，外部数据源仅查询，陌生或不透明归属拒绝写入。
func (g *GrafanaReconciler) reconcileDatasource(ctx context.Context, owner string) error {
	uid := g.dashboards.uid
	collection := "/api/datasources"
	path := collection + "/uid/" + uid
	found, err := g.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	var data struct {
		Type string `json:"type"`
		JSON struct {
			Owner string `json:"nasa_owner"`
		} `json:"jsonData"`
	}
	if found != nil && json.Unmarshal(found, &data) != nil {
		return ErrGrafanaResponse
	}
	if g.dashboards.options.DatasourceMode == DatasourceExisting {
		if found == nil || data.Type != "prometheus" {
			return ErrGrafanaResponse
		}
		return nil
	}
	method, endpoint := http.MethodPost, collection
	if found != nil {
		// 既有 UID 只能凭原 owner 标签更新，避免同名或同 UID 的外部资源被接管。
		if data.JSON.Owner != owner {
			return ErrResourceOwner
		}
		method, endpoint = http.MethodPut, path
	}
	_, err = g.request(ctx, method, endpoint, map[string]any{
		"uid":       uid,
		"name":      uid,
		"type":      "prometheus",
		"access":    "proxy",
		"url":       g.queries,
		"isDefault": false,
		"jsonData": map[string]string{
			"nasa_owner": owner,
			"httpMethod": "POST",
		},
	})
	return err
}

// reconcileFolder 业务作用：确保原部署资源只归入带确定 owner 标记的固定目录。
// 参数说明：
// - ctx：当前调和预算。
// - folder：根据原部署推导的目录 UID。
// - owner：本部署的唯一归属证据。
// 返回：已确认目录或缺席后成功创建。其它来源目录保持原状。
func (g *GrafanaReconciler) reconcileFolder(ctx context.Context, folder, owner string) error {
	name := g.folder
	if name == "" {
		name = "nasa-runtime/" + g.dashboards.scope.service
	}
	title := name + " [nasa-owner:" + owner + "]"
	collection := "/api/folders"
	data, err := g.request(ctx, http.MethodGet, collection+"/"+folder, nil)
	if err != nil {
		return err
	}
	if data != nil {
		var existing struct {
			Title string `json:"title"`
		}
		if err := json.Unmarshal(data, &existing); err != nil {
			return ErrGrafanaResponse
		}
		if existing.Title != title {
			return ErrResourceOwner
		}
		return nil
	}
	_, err = g.request(ctx, http.MethodPost, collection, map[string]string{
		"uid":   folder,
		"title": title,
	})
	return err
}

// reconcileDashboard 业务作用：使用真实回读的原版本修改同 owner 看板，拒绝无证据覆盖或乐观并发冲突。
// 参数说明：
// - ctx：当前调和预算。
// - desired：由当前部署冻结目录生成的完整看板。
// - folder：本部署原 Grafana 目录。
// - owner：已冻结的资源归属。
// 返回：已创建或更新的原看板，外部归属或原版本无证据时拒绝提交。
func (g *GrafanaReconciler) reconcileDashboard(ctx context.Context, desired map[string]any, folder, owner string) error {
	uid, ok := desired["uid"].(string)
	if !ok || !validIdentifier(uid, 128) {
		return ErrInvalid
	}
	data, err := g.request(ctx, http.MethodGet, "/api/dashboards/uid/"+uid, nil)
	if err != nil {
		return err
	}
	if data != nil {
		var current struct {
			Dashboard struct {
				ID      *int64   `json:"id"`
				Version *int64   `json:"version"`
				Tags    []string `json:"tags"`
			} `json:"dashboard"`
		}
		if err := json.Unmarshal(data, &current); err != nil {
			return ErrGrafanaResponse
		}
		if !slices.Contains(current.Dashboard.Tags, "nasa-owner:"+owner) {
			return ErrResourceOwner
		}
		if current.Dashboard.Version == nil || *current.Dashboard.Version < 1 || current.Dashboard.ID == nil || *current.Dashboard.ID < 1 {
			return ErrGrafanaResponse
		}
		// 精确回读的真实版本随请求提交，禁止用 overwrite 绕开另一方的更新。
		desired["version"] = *current.Dashboard.Version
		desired["id"] = *current.Dashboard.ID
	}
	_, err = g.request(ctx, http.MethodPost, "/api/dashboards/db", map[string]any{
		"dashboard": desired,
		"folderUid": folder,
		"overwrite": false,
	})
	return err
}

// reconcileAlertGroup 业务作用：只在原目录调和所有现有规则都属于本部署的有效组。
// 参数说明：
// - ctx：本轮查询及原写入预算。
// - folder：已确认资源目录 UID。
// - owner：期望逐规则的真实归属证据。
// 返回：非空计划已确认时成功。没有启用规则无需写入，未知组归属拒绝变更。
func (g *GrafanaReconciler) reconcileAlertGroup(ctx context.Context, folder, owner string) error {
	if g.alerts == nil {
		return nil
	}
	desired := g.alerts.grafanaRuleGroup(g.dashboards.uid, folder)
	if desired == nil {
		return nil
	}
	group := g.dashboards.scope.ownerID("rules")
	path := "/api/v1/provisioning/folder/" + folder + "/rule-groups/" + group
	data, err := g.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return err
	}
	if data != nil {
		var current struct {
			Rules []struct {
				Labels map[string]string `json:"labels"`
			} `json:"rules"`
		}
		if err := json.Unmarshal(data, &current); err != nil {
			return ErrGrafanaResponse
		}
		if len(current.Rules) == 0 {
			return ErrResourceOwner
		}
		for _, rule := range current.Rules {
			// 同 UID 的规则组可能包含外部规则，整组必须都有同一已知归属才可替换。
			if rule.Labels["nasa_owner"] != owner {
				return ErrResourceOwner
			}
		}
	}
	_, err = g.request(ctx, http.MethodPut, path, desired)
	return err
}
