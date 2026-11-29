package napp

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"

	"nasa/nabase/httpclient"
	"nasa/natelemetry"
)

// HTTPClientsInitializer 是应用命名 HTTPS 资源的固定初始化器名称。
const HTTPClientsInitializer = "http-clients"

// ErrHTTPClientTarget 表示请求不能解析到命名客户端声明的 HTTPS 来源。
var ErrHTTPClientTarget = errors.New("napp: request must use named HTTPS origin")

// ManagedHTTPClient 在原应用内使用一个确定的名字，每次请求从配置发布槽重新选定整代资源。
type ManagedHTTPClient struct {
	application *Application
	handle      Handle[managedHTTPBinding]
}

// ManagedHTTPRequest 描述单次调用的 HTTP 方法、同源路径、可选头部和有界正文。
type ManagedHTTPRequest struct {
	Method  string
	Path    string
	Headers http.Header
	Body    []byte
}

// ManagedHTTPResponse 保留完整 HTTP 响应与本次请求实际使用的配置视图。
type ManagedHTTPResponse struct {
	Response *httpclient.Response
	Config   *ConfigView
}

type managedHTTPBinding struct {
	store *ConfigRequestStore
	name  string
}

// HTTPClientsInitializer 业务作用：为受管文件请求的固定启用名称装配可复用的应用初始化器。
// 参数说明: 无。
// 返回：借用原 reloader 的 Service 或 Batch 初始化器，调用方保持 reloader 活动并负责关闭。
func (r *FileConfigRequestReloader) HTTPClientsInitializer() (Initializer, error) {
	if r == nil {
		return Initializer{}, ErrConfigRequestsInvalid
	}
	return r.requests.HTTPClientsInitializer()
}

// HTTPClientsInitializer 业务作用：将原请求发布槽的启动 HTTPS 名称登记为受原应用 Gate 和退役链保护的资源。
// 参数说明: 无。
// 返回：可用于 Service 或 Batch 的初始化器，不取得请求发布槽的关闭责任。
func (s *ConfigRequestStore) HTTPClientsInitializer() (Initializer, error) {
	if s == nil || s.state == nil {
		return Initializer{}, ErrConfigRequestsInvalid
	}
	return Initializer{
		Name:       HTTPClientsInitializer,
		Kind:       OneShotInitializer,
		Initialize: s.installHTTPClients,
	}, nil
}

// installHTTPClients 业务作用：在应用准备阶段按固定目录交付 HTTPS 业务资源，清理链持有实际借用责任。
// 参数说明：
// - ctx：当前应用启动的取消和期限。
// - scope：实际初始化器资源登记权限。
// 返回：确切启用名称均登记才成功，来源已停止或登记失败时拒绝应用开启。
func (s *ConfigRequestStore) installHTTPClients(ctx context.Context, scope *Scope) error {
	state := s.state
	state.mu.Lock()
	if state.stopped || state.failed {
		state.mu.Unlock()
		// 已停止的配置槽不再能为新应用提供可用的启动代。
		return ErrConfigRequestsClosed
	}
	catalog := state.current.http
	state.mu.Unlock()
	for _, name := range slices.Sorted(maps.Keys(catalog)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		binding := managedHTTPBinding{
			store: s,
			name:  name,
		}
		if err := RegisterInitializerResource(scope, name, binding); err != nil {
			return err
		}
	}
	return nil
}

// HTTPClient 业务作用：在已开放的应用中按确切名称取得受管 HTTPS 业务句柄。
// 参数说明：
// - name：启动配置启用的原名称。
// 返回：固定应用及名称的句柄，未知名称、关闭或未开放时无回退。
func (a *Application) HTTPClient(name string) (*ManagedHTTPClient, error) {
	if !validNamedHTTPSID(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[managedHTTPBinding](a, HTTPClientsInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedHTTPClient{
		application: a,
		handle:      handle,
	}, nil
}

// LookupHTTPClient 业务作用：为 Service 或 Batch 的下游初始化器绑定原应用的命名 HTTPS 能力。
// 参数说明：
// - scope：本初始化器的阶段权限，须显式依赖 HTTPClientsInitializer。
// - name：启动时启用的确切名称。
// 返回：可在应用接流后使用的固定句柄；未声明依赖、名称不存在或原阶段已结束时拒绝。
func LookupHTTPClient(scope *Scope, name string) (*ManagedHTTPClient, error) {
	if !validNamedHTTPSID(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[managedHTTPBinding](scope, HTTPClientsInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedHTTPClient{
		application: scope.directory.application,
		handle:      handle,
	}, nil
}

// Request 业务作用：在原应用借用、同代记录器与单次配置选代责任下执行一次同源 HTTPS 请求。
// 参数说明：
// - ctx：单次请求的取消和总期限，可传入更早的上游预算和有效父链路。
// - input：明确的方法和路径；请求返回前不得并发修改业务头和正文。
// 返回：有界响应和实际配置视图，非 2xx 状态也可作为完整响应返回。传输取消或错误不证明远端没有执行。
func (c *ManagedHTTPClient) Request(ctx context.Context, input ManagedHTTPRequest) (*ManagedHTTPResponse, error) {
	if c == nil || c.application == nil {
		return nil, ErrClosed
	}
	var response *ManagedHTTPResponse
	err := c.handle.Use(ctx, func(binding managedHTTPBinding) error {
		// 准入时已经持有可排干的原应用借用，关闭后不能开始任何新选代或网络操作。
		recorder, release, err := c.application.admitOutboundTelemetry(ctx)
		if err != nil {
			return err
		}
		if release != nil {
			// 停机时同代出口继续接收已准入请求的终态，须等正文、跨度及选代责任实际结束。
			defer release()
		}
		callContext := ctx
		if recorder != (natelemetry.SpanRecorder{}) {
			callContext = natelemetry.WithSpanRecorder(ctx, recorder)
		}
		return binding.store.useConfigRequest(callContext, func(view *ConfigReadView, generation *configRequestGeneration) error {
			client, found := generation.http[binding.name]
			if !found {
				return ErrResourceMissing
			}
			result, err := client.request(callContext, input)
			if err != nil {
				return err
			}
			response = &ManagedHTTPResponse{
				Response: result,
				Config:   view.view,
			}
			return nil
		})
	})
	return response, err
}

// request 业务作用：将路径约束在本代明确的目标上，然后由同代私有池完成一次有界传输。
// 参数说明：
// - ctx：整个调用的父预算。
// - input：调用方原方法、路径及业务数据。
// 返回：完整状态、头和正文，路径、预算或传输任一失败时不发布不完整响应。
func (c preparedNamedHTTPS) request(ctx context.Context, input ManagedHTTPRequest) (*httpclient.Response, error) {
	if len(input.Path) > httpclient.MaxURLBytes {
		return nil, ErrHTTPClientTarget
	}
	reference, err := url.Parse(input.Path)
	if err != nil {
		return nil, ErrHTTPClientTarget
	}
	target := c.target.base.ResolveReference(reference)
	origin, valid := namedHTTPSOrigin(target)
	if !valid || origin != c.target.origin {
		// 在构造请求或携带证书连接前拒绝越界，调用方不能凭路径取得其它目标的出站权。
		return nil, ErrHTTPClientTarget
	}
	// 用基址的规范主机实际拨号，避免同一来源的不同编码由传输层重新解释。
	target.Host = c.target.base.Host
	target.Fragment, target.RawFragment = "", ""
	if input.Method == "" {
		return nil, httpclient.ErrRequest
	}
	client := c.snapshot.Client()
	request, err := client.NewRequest(httpclient.RequestConfig{
		Method:   input.Method,
		URL:      target.String(),
		External: true,
		Headers:  input.Headers,
		Body:     input.Body,
	})
	if err != nil {
		return nil, err
	}
	return client.DoWithOptions(ctx, request, httpclient.CallOptions{
		Status: func(context.Context, int) error {
			return nil
		},
	})
}
