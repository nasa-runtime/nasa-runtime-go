package nadisc_consul

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/netip"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"nasa/nabase/httpclient"
	"nasa/nadisc"
)

const registrationOwnerKey = "nasa.discovery.owner"

// RegistrationOptions 声明属于当前注册者的固定业务端点和独立健康检查。
type RegistrationOptions struct {
	ID         string
	Service    string
	Address    netip.AddrPort
	Metadata   map[string]string
	TTL        time.Duration // 无 HTTPCheck 时零值为三十秒。
	HTTPCheck  *HTTPHealthCheck
	AdmitWrite httpclient.ExternalAdmission // 可选，保护首次发布及 passing 写入。
}

// RegistrationSource 声明固定 agent、一致目录及写入使用的服务映射。
type RegistrationSource struct {
	AgentEndpoint string
	APIEndpoint   string
	Datacenter    string
	Alias         string
	Service       string
}

// Validate 核对固定 Consul 注册生产侧与读取侧的声明。
//
// 业务作用：复用实际 Consul 客户端的地址和身份范围，提前拒绝可能改变同一注册权威的输入。
// 参数说明: 无。
// 返回：两个地址和目录身份均可绑定时为 nil，无效声明返回固定配置错误。
func (source RegistrationSource) Validate() error {
	if !validConsulName(source.Datacenter, 128) || !validConsulName(source.Alias, 128) || !validConsulName(source.Service, 512) {
		return nadisc.ErrConfig
	}
	if _, err := consulEndpoint(source.AgentEndpoint); err != nil {
		return err
	}
	_, err := consulEndpoint(source.APIEndpoint)
	return err
}

// MatchesRegistrationSource 核对宿主借入的 Consul 能力是否与原声明相符。
//
// 业务作用：写入、可见性回查和服务映射必须指向原配置权威，不能用相同别名替换成另一套后端。
// 参数说明:
//   - provider：宿主验证后的固定一致目录。
//   - source：同一启动代冻结的 agent、API、数据中心和服务映射。
//
// 返回：双端地址、作用域和服务映射完全相符时为 true，不读取凭据或访问后端。
func (a *Agent) MatchesRegistrationSource(provider *Provider, source RegistrationSource) bool {
	if a == nil || a.node == "" || provider == nil || provider.client == nil || source.Service == "" {
		return false
	}
	write, writeErr := consulEndpoint(source.AgentEndpoint)
	read, readErr := consulEndpoint(source.APIEndpoint)
	return writeErr == nil && readErr == nil && a.base.String() == write.String() && provider.base.String() == read.String() &&
		a.options.Datacenter == source.Datacenter && provider.options.Datacenter == source.Datacenter && provider.options.Services[source.Alias] == source.Service
}

// Registration 保留单一 Consul 实例及归属的读写端点。
type Registration struct {
	state *registrationState
}

type registrationState struct {
	gate    chan struct{}
	agent   *Agent
	id      string
	owner   string
	service string
	address netip.AddrPort
	checkID string
	http    HTTPHealthCheck
	body    []byte
	admit   httpclient.ExternalAdmission
}

type agentRegistrationBody struct {
	ID      string
	Name    string
	Address string
	Port    uint16
	Meta    map[string]string
	Check   agentRegistrationCheck
}

// NewRegistrationFor 业务作用：让宿主通过同一显式查询别名冻结注册，避免发布到回查无法覆盖的服务或数据中心。
// 参数说明：
// - provider：该注册的授权一致目录来源。
// - service：来源配置中的本地别名。
// - options：实际已绑定的端点和准备写入的设置，Service 由别名映射。
// 返回：同一数据中心绑定的注册句柄；范围不匹配或缺失时拒绝，无网络写入。
func (a *Agent) NewRegistrationFor(provider *Provider, service string, options RegistrationOptions) (*Registration, error) {
	if a == nil || provider == nil || provider.client == nil || options.Service != "" {
		return nil, nadisc.ErrConfig
	}
	name, exists := provider.options.Services[service]
	if !exists || provider.options.Datacenter != a.options.Datacenter {
		// 回查和写入不能共享同一服务证据时，禁止为该端点准备发布。
		return nil, nadisc.ErrAuthority
	}
	options.Service = name
	return a.NewRegistration(options)
}

// NewRegistration 业务作用：冻结仅属于本注册生命周期的 Service ID、端点、元数据和独立 critical 检查。
// 参数说明：
// - options：业务标识、Consul 服务名、具体端点及本注册数据，调用返回前不并发修改元数据。
// 返回：尚未写入 agent 的注册凭据。非法地址、元数据、身份或 TTL 在网络前拒绝。
func (a *Agent) NewRegistration(options RegistrationOptions) (*Registration, error) {
	if a == nil || a.node == "" || !validConsulName(options.ID, 96) || !validConsulName(options.Service, 512) {
		return nil, nadisc.ErrConfig
	}
	ip := options.Address.Addr().Unmap()
	if !ip.IsValid() || ip.IsUnspecified() || ip.IsMulticast() || ip.Zone() != "" || options.Address.Port() == 0 {
		return nil, nadisc.ErrConfig
	}
	owner := strings.ToLower(rand.Text())
	id := "nasa-" + owner + "-" + options.ID
	checkID := id + "-health"
	check, httpCheck, err := registrationCheck(checkID, options.TTL, options.HTTPCheck)
	if err != nil {
		return nil, err
	}
	metadata, err := encodeRegistrationMetadata(options.Metadata, owner)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(agentRegistrationBody{
		ID:      id,
		Name:    options.Service,
		Address: ip.String(),
		Port:    options.Address.Port(),
		Meta:    metadata,
		Check:   check,
	})
	if err != nil {
		return nil, nadisc.ErrConfig
	}
	return &Registration{
		state: &registrationState{
			gate:    make(chan struct{}, 1),
			agent:   a,
			id:      id,
			owner:   owner,
			service: options.Service,
			address: netip.AddrPortFrom(ip, options.Address.Port()),
			checkID: checkID,
			http:    httpCheck,
			body:    body,
			admit:   options.AdmitWrite,
		},
	}, nil
}

// ServiceID 业务作用：交付本注册在原 agent 中的精确实例身份，用于授权的观察和运维。
// 参数说明: 无。
// 返回：本地冻结标识。尚未准备时返回空字符串，持有该值不授予操作资格。
func (r *Registration) ServiceID() string {
	if r == nil || r.state == nil {
		return ""
	}
	return r.state.id
}

// Register 业务作用：仅在原 agent 与 Service ID 仍拥有发布资格时创建本实例。
// 参数说明：
// - ctx：调用者期限，覆盖实际前置读取和唯一写入。
// 返回：agent 明确受理后成功。已有身份、宿主提交拒绝与未知应答分别报告，未知时可按原身份回查或摘流。
func (r *Registration) Register(ctx context.Context) error {
	if r == nil || r.state == nil || ctx == nil {
		return nadisc.ErrConfig
	}
	s := r.state
	budget, cancel := context.WithTimeout(ctx, s.agent.options.Timeout)
	defer cancel()
	if err := s.acquire(budget); err != nil {
		return err
	}
	defer func() {
		<-s.gate
	}()
	registered, err := s.verifyOwned(budget)
	if err != nil {
		return err
	}
	if registered {
		// 已有同一身份不能用新的 PUT 替换检查，避免无意清掉已存在的健康事实。
		return ErrRegistrationExists
	}
	_, err = s.agent.request(budget, http.MethodPut, "/v1/agent/service/register", nil, s.body, s.admit)
	return err
}

// Registered 业务作用：回查原 agent 中是否存在完整匹配的注册，区分应答未知、身份被改写和明确缺席。
// 参数说明：
// - ctx：回查原注册事实的本次期限。
// 返回：完全匹配时为 true，确定缺席为 false。冲突或不可读时返回错误。
func (r *Registration) Registered(ctx context.Context) (bool, error) {
	if r == nil || r.state == nil || ctx == nil {
		return false, nadisc.ErrConfig
	}
	s := r.state
	budget, cancel := context.WithTimeout(ctx, s.agent.options.Timeout)
	defer cancel()
	if err := s.acquire(budget); err != nil {
		return false, err
	}
	defer func() {
		<-s.gate
	}()
	return s.verifyOwned(budget)
}

// Deregister 业务作用：从原 agent 摘除本注册者的完全匹配实例及附属检查。
// 参数说明：
// - ctx：本次摘流的总期限。
// 返回：明确删除或该身份已经缺席时成功。租属、端点或 agent 变化时拒绝，不删除其它记录。
func (r *Registration) Deregister(ctx context.Context) error {
	if r == nil || r.state == nil || ctx == nil {
		return nadisc.ErrConfig
	}
	s := r.state
	budget, cancel := context.WithTimeout(ctx, s.agent.options.Timeout)
	defer cancel()
	if err := s.acquire(budget); err != nil {
		return err
	}
	defer func() {
		<-s.gate
	}()
	registered, err := s.verifyOwned(budget)
	if err != nil || !registered {
		return err
	}
	// 当前匹配才授权注销，避免同名实例已由运维或新的部署改变时删除其服务。
	_, err = s.agent.request(budget, http.MethodPut, "/v1/agent/service/deregister/"+s.id, nil, nil, nil)
	if errors.Is(err, ErrRegistrationMissing) {
		return nil
	}
	return err
}

// acquire 业务作用：串行执行同一注册的读写，已在进行的网络操作仍由原调用持有。
// 参数说明：
// - ctx：等待和后续请求共用的本次预算。
// 返回：成功后由调用者在实际操作退出时归还许可，等待超期时不访问 agent。
func (s *registrationState) acquire(ctx context.Context) error {
	select {
	case s.gate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// verifyOwned 业务作用：在任何实例读写前确认 agent 未变化，并核对不可替换的注册归属和端点。
// 参数说明：
// - ctx：本次全部读写剩余的原预算，调用者持有本注册许可。
// 返回：明确缺席、完全匹配或拒绝；部分记录永远不能授予原注册者写入资格。
func (s *registrationState) verifyOwned(ctx context.Context) (bool, error) {
	node, err := s.agent.readIdentity(ctx)
	if err != nil {
		return false, err
	}
	if node != s.agent.node {
		// 即使数据中心和相同 URL 仍可达，节点变化也撤销当前写入资格。
		return false, ErrAgentIdentity
	}
	body, err := s.agent.request(ctx, http.MethodGet, "/v1/agent/service/"+s.id, nil, nil, nil)
	if errors.Is(err, ErrRegistrationMissing) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var actual healthService
	if json.Unmarshal(body, &actual) != nil {
		return false, nadisc.ErrEvidence
	}
	if err := s.verifyRegistration(actual); err != nil {
		return false, err
	}
	return true, nil
}

// verifyRegistration 业务作用：使用同一冻结声明校验 agent 或目录中的完整实例，避免把传播中的其它记录认作本注册。
// 参数说明：
// - actual：原 agent 或同节点目录中读到的实例记录。
// 返回：标识、服务、实际端点和归属完全匹配时成功，冲突或错误元数据拒绝授权。
func (s *registrationState) verifyRegistration(actual healthService) error {
	metadata, err := projectMetadata(actual.Meta, s.agent.node, actual.ID)
	if err != nil {
		return err
	}
	if actual.ID != s.id || actual.Name != s.service || actual.Address != s.address.Addr().String() || actual.Port != s.address.Port() ||
		metadata[registrationOwnerKey] != s.owner {
		// 归属字段可能被保留，仍须确认实际路由端点完整匹配才授予当前操作资格。
		return ErrRegistrationOwned
	}
	return nil
}

// encodeRegistrationMetadata 业务作用：按跨语言的可逆 Consul 键编码保留元数据并固定真正的注册归属。
// 参数说明：
// - metadata：业务声明的原始键和值。
// - owner：由此注册创建的独立归属名。
// 返回：有界编码字典。归属键、非法文本或容量无法安全表达时拒绝。
func encodeRegistrationMetadata(metadata map[string]string, owner string) (map[string]string, error) {
	if len(metadata) >= 64 {
		return nil, nadisc.ErrConfig
	}
	result := make(map[string]string, len(metadata)+1)
	for key, value := range metadata {
		if key == "" || key == registrationOwnerKey || key == nodeIDKey || key == instanceIDKey || len(key) > 128 ||
			len(value) > 512 || !utf8.ValidString(key) || !utf8.ValidString(value) || strings.ContainsFunc(key, unicode.IsControl) {
			return nil, nadisc.ErrConfig
		}
		encoded := metadataPrefix + base64.RawURLEncoding.EncodeToString([]byte(key))
		if len(encoded) > 128 {
			return nil, nadisc.ErrConfig
		}
		result[encoded] = value
	}
	result[metadataPrefix+base64.RawURLEncoding.EncodeToString([]byte(registrationOwnerKey))] = owner
	return result, nil
}
