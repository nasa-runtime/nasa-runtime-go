package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	configboot "nasa/config-boot"
	"nasa/nabase/httpclient"
	"nasa/nanacos"
)

type nacosEndpoint struct {
	host   string
	base   string
	rpc    string
	useTLS bool
}

// openNacosSession 业务作用：只在本地授权后向固定配置中心认证，并在该节点建立独立 gRPC 配置会话。
// 参数说明：
// - ctx：启用后的启动和首拉预算。
// - boot：前置引导冻结的地址、命名空间及独占凭据配置。
// 返回：已注册的实际会话。缺少一项认证字段、固定节点全部不可用或配置非法时拒绝。
func openNacosSession(ctx context.Context, boot configboot.NacosBootstrap) (*nanacos.ConfigRPC, error) {
	if (boot.Username == "") != (boot.Password == "") {
		return nil, errBootstrap
	}
	endpoints, err := nacosEndpoints(boot.ServerAddr)
	if err != nil {
		return nil, err
	}
	for _, endpoint := range endpoints {
		if ctx.Err() != nil {
			return nil, errBootstrap
		}
		var access func(context.Context) (string, error)
		if boot.Username != "" {
			token, err := nacosLogin(ctx, endpoint.base, boot.Username, boot.Password)
			if err != nil {
				// 当前节点未提供真实认证回执，不能提交配置查询，继续尝试其余已授权节点。
				continue
			}
			access = func(context.Context) (string, error) {
				return token, nil
			}
		}
		var transport credentials.TransportCredentials = insecure.NewCredentials()
		if endpoint.useTLS {
			transport = credentials.NewClientTLSFromCert(nil, endpoint.host)
		}
		client, err := nanacos.OpenConfigRPC(ctx, nanacos.ConfigRPCOptions{
			Address:     endpoint.rpc,
			Namespace:   boot.Namespace,
			Group:       boot.Group,
			AppName:     boot.AppName,
			ClientIP:    configured(boot.DiscoveryIP, ""),
			Credentials: transport,
			AccessToken: access,
			Timeout:     3 * time.Second,
		})
		if err == nil {
			return client, nil
		}
	}
	return nil, errBootstrap
}

// nacosEndpoints 业务作用：将本地 Nacos 节点列表固定为配对的认证端点和配置端口。
// 参数说明：
// - raw：应用 Nacos server_addr，允许逗号、分号和换行分隔，省略端口使用 8848。
// 返回：同主机的 HTTP 认证和加 1000 的 gRPC 端口，显式 HTTPS 同时约束两种传输；无有效地址或非法字段拒绝。
func nacosEndpoints(raw string) ([]nacosEndpoint, error) {
	var endpoints []nacosEndpoint
	for _, address := range strings.FieldsFunc(raw, func(ch rune) bool {
		return ch == ',' || ch == ';' || ch == '\n'
	}) {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if !strings.Contains(address, "://") {
			address = "http://" + address
		}
		endpoint, err := url.Parse(address)
		if err != nil || endpoint == nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Path != "" && endpoint.Path != "/" ||
			endpoint.ForceQuery || endpoint.RawQuery != "" || strings.Contains(address, "#") ||
			endpoint.Scheme != "http" && endpoint.Scheme != "https" {
			return nil, errBootstrap
		}
		port := uint64(8848)
		if endpoint.Port() != "" {
			port, err = strconv.ParseUint(endpoint.Port(), 10, 16)
			if err != nil || port == 0 || port > 64535 {
				return nil, errBootstrap
			}
		}
		host := endpoint.Hostname()
		if strings.ContainsAny(host, "\\%") {
			return nil, errBootstrap
		}
		endpoints = append(endpoints, nacosEndpoint{
			host:   host,
			base:   endpoint.Scheme + "://" + net.JoinHostPort(host, strconv.FormatUint(port, 10)),
			rpc:    net.JoinHostPort(host, strconv.FormatUint(port+1000, 10)),
			useTLS: endpoint.Scheme == "https",
		})
	}
	if len(endpoints) == 0 {
		return nil, errBootstrap
	}
	return endpoints, nil
}

// nacosLogin 业务作用：向固定节点认证一次，只交付合法登录令牌给同节点的启动会话。
// 参数说明：
// - ctx：登录与完整读取的原预算。
// - endpoint：本地引导固定的同节点 HTTP 端点。
// - username：Nacos 本地引导授权的用户名。
// - password：同次配置中心凭据。
// 返回：真实确认的临时令牌；登录失败仅报告固定分类，实际连接在返回前关闭。
func nacosLogin(ctx context.Context, endpoint, username, password string) (string, error) {
	config := httpclient.DefaultConfig()
	config.Timeout = 3 * time.Second
	config.MaxResponseBytes = 64 << 10
	client, err := httpclient.NewOwnedClient(config, httpclient.DefaultTransportConfig())
	if err != nil {
		return "", errBootstrap
	}
	defer client.Close(context.Background())
	form := url.Values{
		"username": {username},
		"password": {password},
	}
	request := httpclient.RequestConfig{
		URL:      endpoint + "/nacos/v3/auth/user/login",
		External: true,
	}
	response, err := httpclient.PostForm(ctx, client, request, form, httpclient.CallOptions{})
	if response != nil && (response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusMethodNotAllowed) {
		// 仅在现代路由缺席时选择兼容入口，明确的认证拒绝不应重复提交凭据。
		clear(response.Body)
		request.URL = endpoint + "/nacos/v1/auth/login"
		response, err = httpclient.PostForm(ctx, client, request, form, httpclient.CallOptions{})
	}
	if response != nil {
		defer clear(response.Body)
	}
	if err != nil || response == nil || response.StatusCode/100 != 2 {
		return "", errBootstrap
	}
	var result struct {
		Token string `json:"accessToken"`
	}
	if err := json.Unmarshal(response.Body, &result); err != nil || len(result.Token) == 0 || len(result.Token) > 4096 {
		return "", errBootstrap
	}
	return result.Token, nil
}
