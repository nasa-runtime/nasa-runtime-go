package nadisc_kubernetes

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

// ChangeWaitTimeout 业务作用：声明两个同轮 Kubernetes 观察流的共同预算，覆盖服务端等待及 HTTP 余量。
// 参数说明: 无。
// 返回：当前后端的长等待期限，未初始化时为零。
func (p *Provider) ChangeWaitTimeout() time.Duration {
	if p == nil || p.client == nil {
		return 0
	}
	return p.options.WatchTimeout + p.options.Timeout
}

// ChangeWaitStreams 业务作用：为 Service 策略和 EndpointSlice 成员同时占用真实等待容量。
// 参数说明: 无。
// 返回：每一轮需要两个独立资源流。
func (p *Provider) ChangeWaitStreams() int {
	return 2
}

// AwaitChanges 业务作用：等待任一固定 Kubernetes 资源变化，结束并回收两条原流后交给 owner 完整回读。
// 参数说明：
// - ctx：两条资源流及退出阶段共用的调用者期限。
// - service：产生游标的同一授权服务别名。
// - cursor：完整 Service 与 EndpointSlice 复验发布的两个 opaque resourceVersion。
// 返回：合法对象通知时成功。权限丢失或等待异常保留稳定错误。退出前等待两条资源流实际结束。
func (p *Provider) AwaitChanges(ctx context.Context, service, cursor string) error {
	if p == nil || p.client == nil || ctx == nil {
		return nadisc.ErrConfig
	}
	binding, exists := p.options.Services[service]
	if !exists {
		// 无对应服务的旧游标不能开启新的资源权限。
		return nadisc.ErrAuthority
	}
	serviceVersion, sliceVersion, split := strings.Cut(cursor, "\n")
	if !split || !opaque(serviceVersion, 512) || !opaque(sliceVersion, 512) {
		return nadisc.ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, p.ChangeWaitTimeout())
	defer cancel()
	done := make(chan error, 2)
	namespace := binding.Namespace
	sliceSelector := url.Values{
		"labelSelector": {serviceLabel + "=" + binding.Name},
	}
	serviceSelector := url.Values{
		"fieldSelector": {"metadata.name=" + binding.Name},
	}
	go p.waitResource(ctx, "/api/v1/namespaces/"+namespace+"/services", serviceVersion, serviceSelector, done)
	go p.waitResource(ctx, "/apis/discovery.k8s.io/v1/namespaces/"+namespace+"/endpointslices", sliceVersion, sliceSelector, done)
	first := <-done
	// 任一资源改变只通知回读，先取消另一路并保留其真实退出责任和流额度。
	cancel()
	other := <-done
	if errors.Is(first, nadisc.ErrAuthority) || errors.Is(other, nadisc.ErrAuthority) {
		return nadisc.ErrAuthority
	}
	return first
}

// waitResource 业务作用：持有一条明确筛选和版本的 Kubernetes 读取流，直到网络正文及认证实际退出。
// 参数说明：
// - ctx：两条资源流共用的当前预算。
// - path：绑定 namespace 内的固定资源集合。
// - version：该资源在完整快照中取得的 opaque resourceVersion。
// - query：由当前资源流独占的选择器参数。
// - done：当前 owner 持有的实际退出通知通道。
// 返回：关闭后交付对象通知或分类错误。未正常退出的来源回调材料不进入诊断。
func (p *Provider) waitResource(ctx context.Context, path, version string, query url.Values, done chan<- error) {
	result := nadisc.ErrUnavailable
	defer func() {
		_ = recover()
		done <- result
	}()
	query.Set("watch", "true")
	query.Set("allowWatchBookmarks", "true")
	query.Set("resourceVersion", version)
	query.Set("timeoutSeconds", strconv.FormatInt(int64(p.options.WatchTimeout/time.Second), 10))
	request, err := p.prepareRequest(ctx, path, query)
	if err != nil {
		result = err
		return
	}
	response, err := p.options.WatchClient.DoExternalStream(ctx, request, func(_ context.Context, body io.Reader) error {
		return p.readWatchEvent(body)
	})
	// 明确的 API 权限撤销需保留，不能沿用旧目录的健康宽限。
	if errors.Is(err, nadisc.ErrAuthority) || response != nil &&
		(response.StatusCode == http.StatusForbidden || response.StatusCode == http.StatusUnauthorized) {
		result = nadisc.ErrAuthority
		return
	}
	if cause := ctx.Err(); cause != nil {
		result = cause
		return
	}
	if errors.Is(err, httpclient.ErrClosed) {
		result = nadisc.ErrClosed
		return
	}
	if err == nil {
		result = nil
	}
}

// readWatchEvent 业务作用：只消费完整的对象变更通知，跳过书签且保持有界字节消耗。
// 参数说明：
// - body：原有界 HTTP 响应流，仅当前同步调用可读取。
// 返回：首个对象变更请求重新全量读取。断流、过期、非法或超限属于同步失败，权限在明确状态下撤销。
func (p *Provider) readWatchEvent(body io.Reader) error {
	limit := &io.LimitedReader{
		R: body,
		N: int64(p.options.MaxResponseBytes) + 1,
	}
	reader := bufio.NewReader(limit)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil || limit.N == 0 {
			return nadisc.ErrUnavailable
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var event struct {
			Type   string          `json:"type"`
			Object json.RawMessage `json:"object"`
		}
		if json.Unmarshal(line, &event) != nil || len(event.Object) == 0 || event.Object[0] != '{' {
			return nadisc.ErrUnavailable
		}
		switch event.Type {
		case "BOOKMARK":
			// 书签只描述 watch 进度，不能唤醒健康发布或延长快照有效期。
			continue
		case "ADDED", "MODIFIED", "DELETED":
			return nil
		case "ERROR":
			var status struct {
				Code int `json:"code"`
			}
			if json.Unmarshal(event.Object, &status) == nil && (status.Code == http.StatusUnauthorized || status.Code == http.StatusForbidden) {
				return nadisc.ErrAuthority
			}
			return nadisc.ErrUnavailable
		default:
			return nadisc.ErrUnavailable
		}
	}
}
