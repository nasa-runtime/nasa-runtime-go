package nadisc_consul

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

var (
	ErrAgentIdentity       = errors.New("nadisc-consul: agent identity changed")
	ErrRegistrationOwned   = errors.New("nadisc-consul: registration identity conflict")
	ErrRegistrationExists  = errors.New("nadisc-consul: registration already exists")
	ErrRegistrationMissing = errors.New("nadisc-consul: registration absent")
	ErrRegistrationUnknown = errors.New("nadisc-consul: registration write outcome unknown")
	ErrAgentRejected       = errors.New("nadisc-consul: agent rejected the write")
)

// AgentOptions 固定自注册的独立 agent 地址、数据中心和单次操作预算。
type AgentOptions struct {
	Endpoint       string
	Datacenter     string
	Token          func(context.Context) (string, error)
	AllowAnonymous bool          // 仅用于明确关闭 ACL 的部署。
	Timeout        time.Duration // 零值为三秒。
}

// Agent 保留实际校验过的 Consul 节点及独立的写入端点。
type Agent struct {
	client  *httpclient.Client
	base    url.URL
	options AgentOptions
	node    string
}

type agentIdentity struct {
	Config struct {
		NodeID     string `json:"NodeID"`
		Datacenter string `json:"Datacenter"`
	} `json:"Config"`
}

// NewAgent 业务作用：取得并固定独立写入 agent 的实际节点及数据中心，后续注册不会切换到发现端点。
// 参数说明：
// - ctx：首次验证的调用方预算。
// - client：宿主拥有的 HTTP 客户端及其传输信任。
// - options：唯一 agent 地址、预期数据中心、凭据和单轮预算。
// 返回：真实节点身份确认后返回 agent。不可达、无权限、身份或数据中心不合要求时不交付写入能力。
func NewAgent(ctx context.Context, client *httpclient.Client, options AgentOptions) (*Agent, error) {
	if ctx == nil || client == nil || options.Token == nil && !options.AllowAnonymous || !validConsulName(options.Datacenter, 128) {
		return nil, nadisc.ErrConfig
	}
	endpoint, err := consulEndpoint(options.Endpoint)
	if err != nil {
		return nil, err
	}
	if options.Timeout == 0 {
		options.Timeout = 3 * time.Second
	}
	if options.Timeout < 0 || options.Timeout > time.Hour {
		return nil, nadisc.ErrConfig
	}
	agent := &Agent{
		client:  client,
		base:    endpoint,
		options: options,
	}
	budget, cancel := context.WithTimeout(ctx, options.Timeout)
	defer cancel()
	identity, err := agent.readIdentity(budget)
	if err != nil {
		return nil, err
	}
	agent.node = identity
	return agent, nil
}

// readIdentity 业务作用：向固定 agent 读取真实节点，确保请求留在已声明的数据中心。
// 参数说明：
// - ctx：当前验证和后续操作共用的原预算。
// 返回：完整节点 ID 或相应读取错误，数据中心冲突拒绝授权。
func (a *Agent) readIdentity(ctx context.Context) (string, error) {
	data, err := a.request(ctx, http.MethodGet, "/v1/agent/self", nil, nil, nil)
	if errors.Is(err, ErrRegistrationMissing) {
		// 身份接口不可用不证明该节点上的任意注册缺席。
		return "", nadisc.ErrUnavailable
	}
	if err != nil {
		return "", err
	}
	var identity agentIdentity
	if json.Unmarshal(data, &identity) != nil || !validConsulName(identity.Config.NodeID, 128) {
		return "", nadisc.ErrEvidence
	}
	if identity.Config.Datacenter != a.options.Datacenter {
		return "", ErrAgentIdentity
	}
	return identity.Config.NodeID, nil
}

// request 业务作用：在固定 agent 上执行一次读取或写入，保留确定拒绝、缺席与写入未确认的区别。
// 参数说明：
// - ctx：已经包含前置身份读取和后续操作的同一次预算。
// - method：固定的 agent 读取或写入方法。
// - path：由本组件构造的 agent 资源路径。
// - query：组件构造的精确查询过滤条件，空值表示无需过滤。
// - body：已经冻结的有界 JSON 请求体，空值表示无正文。
// - admit：宿主可选的同步写入门禁，在凭据及目标准备完成后授予实际提交资格。
// 返回：有界响应；写入后没有明确应答时保留结果不确定。无跨地址或隐式重放。
func (a *Agent) request(ctx context.Context, method, path string, query url.Values, body []byte, admit httpclient.ExternalAdmission) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	headers, err := consulHeaders(ctx, a.options.Token)
	if err != nil {
		return nil, err
	}
	if len(body) != 0 {
		headers.Set("Content-Type", "application/json")
	}
	target := a.base
	target.Path += path
	request, err := httpclient.NewRequest(httpclient.RequestConfig{
		Method:   method,
		URL:      target.String(),
		External: true,
		Headers:  headers,
		Query:    query,
		Body:     body,
	})
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	var response *httpclient.Response
	if admit == nil {
		response, err = a.client.Do(ctx, request)
	} else {
		// 完成所有读取及凭据准备后交给宿主复验；这里拒绝提交时，远端未收到本次写入。
		response, err = a.client.DoExternalAdmitted(ctx, request, admit)
		if errors.Is(err, httpclient.ErrAdmission) && !errors.Is(err, httpclient.ErrTransport) {
			return nil, err
		}
	}
	if method == http.MethodGet && response != nil {
		// 过滤后的读取不能证明归属或缺席，不能授予后续写入资格。
		if aclErr := verifyACLHeaders(response.Headers, a.options.Token != nil); aclErr != nil {
			return nil, aclErr
		}
	}
	if err == nil {
		if len(response.Body) > 4<<20 {
			if method == http.MethodPut {
				return nil, ErrRegistrationUnknown
			}
			return nil, nadisc.ErrEvidence
		}
		return response.Body, nil
	}
	if response != nil && errors.Is(err, httpclient.ErrStatus) {
		switch response.StatusCode {
		case http.StatusForbidden, http.StatusUnauthorized:
			return nil, nadisc.ErrAuthority
		case http.StatusNotFound:
			return nil, ErrRegistrationMissing
		}
		if method == http.MethodPut && response.StatusCode >= 400 && response.StatusCode < 500 {
			return nil, ErrAgentRejected
		}
	}
	if method == http.MethodPut {
		return nil, errors.Join(ErrRegistrationUnknown, ctx.Err())
	}
	return nil, errors.Join(nadisc.ErrUnavailable, ctx.Err())
}
