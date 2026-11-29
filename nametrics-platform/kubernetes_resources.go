package nametrics_platform

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"nasa/nabase/httpclient"
)

// ReconcilePodMonitor 业务作用：以当前 Lease 权限调和同 namespace、同部署归属的逐 Pod 发现资源。
// 参数说明：
// - ctx：原资源核对与实际提交预算。
// - plan：已经冻结的 Kubernetes PodMonitor 发现计划。
// 返回：实际 API 已创建或以原 resourceVersion 更新。未知资源、失权或其它 owner 均拒绝。
func (a *KubernetesAuthority) ReconcilePodMonitor(ctx context.Context, plan *DiscoveryPlan) error {
	if ctx == nil || a == nil || a.state == nil || plan == nil || plan.state == nil ||
		plan.state.options.Mode != DiscoveryKubernetes || *plan.state.scope != *a.state.scope || plan.state.options.Namespace != a.state.namespace {
		return ErrInvalid
	}
	data, err := plan.PodMonitor()
	if err != nil {
		return err
	}
	var desired map[string]any
	if err := json.Unmarshal(data, &desired); err != nil {
		return ErrInvalid
	}
	metadata, ok := desired["metadata"].(map[string]any)
	if !ok {
		return ErrInvalid
	}
	s := a.state
	name := s.scope.ownerID("podmonitor")
	collection := "/apis/monitoring.coreos.com/v1/namespaces/" + s.namespace + "/podmonitors"
	path := collection + "/" + name
	var current *kubePlatformMetadata
	if err := a.guard(ctx, func(ctx context.Context) error {
		body, err := s.request(ctx, http.MethodGet, path, nil)
		if err != nil || body == nil {
			return err
		}
		current, err = s.podMonitorMetadata(body, name)
		return err
	}); err != nil {
		return err
	}
	method, endpoint := http.MethodPost, collection
	if current != nil {
		method, endpoint = http.MethodPut, path
		metadata["uid"] = current.UID
		metadata["resourceVersion"] = current.ResourceVersion
	}
	// 读取旧版本不会延长领导权，实际写入前重新确认原 Lease 与请求覆盖期。
	return a.guard(ctx, func(ctx context.Context) error {
		body, err := s.request(ctx, method, endpoint, desired)
		if err != nil {
			return err
		}
		confirmed, err := s.podMonitorMetadata(body, name)
		if err != nil {
			return err
		}
		if current != nil && confirmed.UID != current.UID {
			return ErrKubernetesResponse
		}
		return nil
	})
}

// podMonitorMetadata 业务作用：只根据真实 Kubernetes 回执确认当前部署的原 PodMonitor 和乐观版本。
// 参数说明：
// - body：有限的 Kubernetes JSON 正文。
// - name：固定部署生成的资源名。
// 返回：带原所有权的身份和版本；不透明归属、错类型或其它资源拒绝后续变更。
func (s *kubernetesAuthorityState) podMonitorMetadata(body []byte, name string) (*kubePlatformMetadata, error) {
	var monitor struct {
		Metadata   kubePlatformMetadata `json:"metadata"`
		Kind       string               `json:"kind"`
		APIVersion string               `json:"apiVersion"`
	}
	if err := json.Unmarshal(body, &monitor); err != nil || monitor.Kind != "PodMonitor" || monitor.APIVersion != "monitoring.coreos.com/v1" ||
		!s.validMetadata(monitor.Metadata, name) {
		return nil, ErrKubernetesResponse
	}
	if monitor.Metadata.Labels[platformOwnerLabel] != s.scope.ownerID("owner") {
		return nil, ErrResourceOwner
	}
	return &monitor.Metadata, nil
}

// request 业务作用：只把已冻结的 Lease 或 PodMonitor 操作发送到同一个 Kubernetes API，保留实际版本竞态分类。
// 参数说明：
// - ctx：原平台预算，单次请求同时受 Kubernetes 请求上限约束。
// - method：固定内部 GET、POST 或 PUT 方法。
// - path：原授权命名空间内的资源路径。
// - payload：已校验的固定资源模型。
// 返回：有限 JSON。GET 404 表示缺席，409 表示 CAS 冲突，错误不包含原内容、地址或凭据。
func (s *kubernetesAuthorityState) request(ctx context.Context, method, path string, payload any) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	headers := make(http.Header, 3)
	if s.token != nil {
		var err error
		headers, err = platformBearer(ctx, s.token)
		if err != nil {
			return nil, errors.Join(ErrKubernetesRequest, ctx.Err())
		}
	}
	headers.Set("Accept", "application/json")
	var body []byte
	if payload != nil {
		var err error
		body, err = json.Marshal(payload)
		if err != nil {
			return nil, ErrInvalid
		}
		headers.Set("Content-Type", "application/json")
	}
	request, err := s.client.NewRequest(httpclient.RequestConfig{
		URL:      s.endpoint + path,
		Method:   method,
		External: true,
		Headers:  headers,
		Body:     body,
	})
	if err != nil {
		return nil, ErrInvalid
	}
	response, err := s.client.Do(ctx, request)
	if err != nil || response == nil {
		if response != nil && errors.Is(err, httpclient.ErrStatus) {
			switch response.StatusCode {
			case http.StatusNotFound:
				if method == http.MethodGet {
					return nil, nil
				}
			case http.StatusConflict:
				return nil, ErrResourceConflict
			}
		}
		return nil, errors.Join(ErrKubernetesRequest, ctx.Err())
	}
	if !json.Valid(response.Body) {
		return nil, ErrKubernetesResponse
	}
	return response.Body, nil
}
