package nanacos

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"unicode/utf8"

	"nasa/nabase/httpclient"
)

const (
	maxMetadataBytes = 64 << 10
	maxMetadataKeys  = 128
)

// Registration 描述临时实例的具体地址及固定注册事实。
type Registration struct {
	Address   netip.AddrPort
	Weight    float64 // 零值为 1。
	Disabled  bool
	Unhealthy bool
	Metadata  map[string]string
}

// Instance 是 Nacos 返回的一个可承载流量的实例及独立元数据。
type Instance struct {
	Address   netip.AddrPort
	Weight    float64
	Ephemeral bool
	Metadata  map[string]string
}

type observedInstance struct {
	Instance
	healthy bool
	enabled bool
}

type instanceResponse struct {
	IP        string            `json:"ip"`
	Port      uint16            `json:"port"`
	Weight    *float64          `json:"weight"`
	Enabled   *bool             `json:"enabled"`
	Healthy   *bool             `json:"healthy"`
	Ephemeral *bool             `json:"ephemeral"`
	Cluster   string            `json:"clusterName"`
	Service   string            `json:"serviceName"`
	Metadata  map[string]string `json:"metadata"`
}

// Register 业务作用：在固定作用域发布具体地址的完整临时实例信息。
// 参数说明：
// - ctx：本次外部写入的原取消及期限。
// - service：未分组的逻辑服务名。
// - instance：地址、健康权重与元数据。调用返回前不得并发修改元数据。
// 返回：收到完整确认时成功。应答不确定时原实例可能已写入，调用方须按相同身份收尾；不会隐式续约。
func (c *Client) Register(ctx context.Context, service string, instance Registration) error {
	return c.register(ctx, service, instance, nil)
}

// RegisterAdmitted 在原宿主授权下发布一次具体的临时实例。
//
// 业务作用：表单和鉴权准备完成后仍须复验当前发布资格，失权时不向 Nacos 移交写入。
// 参数说明:
//   - ctx：本次注册的原取消及期限。
//   - service：同一固定命名作用域内的未分组服务。
//   - instance：具体端点和冻结实例属性。
//   - admit：在宿主权威保护区内同步移交的门禁。
//
// 返回：真实确认后成功；提交前拒绝带 httpclient.ErrAdmission，已提交阶段失败仍可能写入。
func (c *Client) RegisterAdmitted(ctx context.Context, service string, instance Registration, admit httpclient.ExternalAdmission) error {
	if admit == nil {
		return ErrRequest
	}
	return c.register(ctx, service, instance, admit)
}

// register 核对并编码当前 Nacos 原实例身份。
//
// 业务作用：普通与受管注册均使用同一固定作用域和实际属性校验。
// 参数说明:
//   - ctx：本次写入的原期限。
//   - service：未分组的逻辑服务。
//   - instance：冻结端点和实际注册属性。
//   - admit：当前写入的可选宿主门禁。
//
// 返回：服务端明确确认后为 nil，原准备或传输失败保留其分类。
func (c *Client) register(ctx context.Context, service string, instance Registration, admit httpclient.ExternalAdmission) error {
	values, err := c.registrationValues(service, instance)
	if err != nil {
		return err
	}
	return c.mutate(ctx, http.MethodPost, values, admit)
}

// registrationValues 业务作用：冻结完整注册属性，供直接注册及核验归属后的受管发布使用。
// 参数说明：
// - service：原作用域内的未分组服务。
// - instance：由调用方提供的实际端点、健康和元数据。
// 返回：独立的注册表单。无效端点、权重或超限元数据不得用于远端发布。
func (c *Client) registrationValues(service string, instance Registration) (url.Values, error) {
	values, err := c.instanceScope(service, instance.Address)
	if err != nil {
		return nil, err
	}
	if instance.Weight == 0 {
		instance.Weight = 1
	}
	if instance.Weight < 0 || math.IsNaN(instance.Weight) || math.IsInf(instance.Weight, 0) || !validMetadata(instance.Metadata) {
		return nil, ErrInstance
	}
	if len(instance.Metadata) > 0 {
		encoded, err := json.Marshal(instance.Metadata)
		if err != nil || len(encoded) > maxMetadataBytes {
			return nil, ErrInstance
		}
		values.Set("metadata", string(encoded))
	}
	values.Set("heartBeat", "false")
	values.Set("healthy", strconv.FormatBool(!instance.Unhealthy))
	values.Set("enabled", strconv.FormatBool(!instance.Disabled))
	values.Set("weight", strconv.FormatFloat(instance.Weight, 'f', -1, 64))
	return values, nil
}

// Renew 业务作用：只续约已发布的同一临时实例，原健康、权重和元数据由命名服务保管。
// 参数说明：
// - ctx：本次续约的原取消及期限。
// - service：原未分组的逻辑服务名。
// - address：注册时声明的同一具体地址和端口。
// 返回：收到续约确认时成功。确认实例或服务缺席时交付原缺席分类；不代替调用方发起新的注册。
func (c *Client) Renew(ctx context.Context, service string, address netip.AddrPort) error {
	return c.renew(ctx, service, address, nil)
}

// RenewAdmitted 仅为固定作用域的原实例移交一次心跳。
//
// 业务作用：原宿主已经失权时不得续报，已经移交的心跳仍由当前调用排干。
// 参数说明:
//   - ctx：本次续报的原期限。
//   - service：原未分组服务名。
//   - address：已冻结的临时实例端点。
//   - admit：受保护的一次传输移交门禁。
//
// 返回：原心跳确认或准确失败类别；提交前失权返回 httpclient.ErrAdmission。
func (c *Client) RenewAdmitted(ctx context.Context, service string, address netip.AddrPort, admit httpclient.ExternalAdmission) error {
	if admit == nil {
		return ErrRequest
	}
	return c.renew(ctx, service, address, admit)
}

// renew 编码同一原实例的心跳请求。
//
// 业务作用：复用原实例作用域，心跳只更新存活，不携带会覆盖原实例属性的注册字段。
// 参数说明:
//   - ctx：原调用期限及取消。
//   - service：原未分组逻辑服务。
//   - address：注册时使用的同一实例端点。
//   - admit：当前心跳的可选宿主门禁。
//
// 返回：接受原心跳时为 nil，失权和确认缺席仍可区分。
func (c *Client) renew(ctx context.Context, service string, address netip.AddrPort, admit httpclient.ExternalAdmission) error {
	values, err := c.instanceScope(service, address)
	if err != nil {
		return err
	}
	values.Set("heartBeat", "true")
	return c.mutate(ctx, http.MethodPost, values, admit)
}

// Deregister 业务作用：撤销同一作用域与地址的临时实例资格，允许不确定注册结果按原身份收尾。
// 参数说明：
// - ctx：原摘流预算及取消。
// - service：注册时使用的未分组逻辑服务名。
// - address：原实例地址和端口。
// 返回：确认撤销或确认已缺席时成功。权限、网络或应答错误不证明已摘流。
func (c *Client) Deregister(ctx context.Context, service string, address netip.AddrPort) error {
	values, err := c.instanceScope(service, address)
	if err != nil {
		return err
	}
	err = c.mutate(ctx, http.MethodDelete, values, nil)
	if errors.Is(err, ErrInstanceMissing) || errors.Is(err, ErrServiceMissing) {
		return nil
	}
	return err
}

// Discover 业务作用：读取固定作用域内指定服务的当前流量实例，防止残缺或越界应答清空现有路由。
// 参数说明：
// - ctx：本次查找的取消及期限。
// - service：未分组的逻辑服务名。
// 返回：只交付健康、启用及正权重的独立实例列表。确认服务缺席返回空集。授权、传输和响应错误不产生实例集合。
func (c *Client) Discover(ctx context.Context, service string) ([]Instance, error) {
	if c == nil {
		return nil, ErrConfig
	}
	observed, err := c.readInstances(ctx, service, c.cluster)
	if err != nil {
		return nil, err
	}
	instances := make([]Instance, 0, len(observed))
	for _, entry := range observed {
		if entry.enabled && entry.healthy && entry.Weight > 0 {
			instances = append(instances, entry.Instance)
		}
	}
	return instances, nil
}

// readInstances 业务作用：对同一 Nacos 可见范围完整读取和验证实例，保留健康、启用及权重证据。
// 参数说明：
// - ctx：当前读请求的期限和取消。
// - service：原命名作用域内真实的未分组服务名。
// - cluster：已冻结的集群范围，空值表示同一服务的全部集群。
// 返回：协议成功时交付完整可见事实，权威无服务时为空。无权限、不完整或越界均不产生集合。
func (c *Client) readInstances(ctx context.Context, service, cluster string) ([]observedInstance, error) {
	if c == nil || c.http == nil || !validName(service, 512) {
		return nil, ErrConfig
	}
	values := c.scope(service)
	if cluster == "" {
		values.Del("clusterName")
	} else {
		values.Set("clusterName", cluster)
	}
	values.Set("healthyOnly", "false")
	data, err := c.call(ctx, http.MethodGet, "/list", values)
	if errors.Is(err, ErrServiceMissing) {
		return []observedInstance{}, nil
	}
	if err != nil {
		return nil, err
	}
	var records []instanceResponse
	if json.Unmarshal(data, &records) != nil || records == nil {
		return nil, ErrResponse
	}
	if len(records) > c.discoveryLimit {
		// 完整观察超限时撤回整份证据，避免候选过滤把剩余数据误作权威快照。
		return nil, ErrResponse
	}
	qualified := c.group + "@@" + service
	seen := make(map[netip.AddrPort]struct{}, len(records))
	instances := make([]observedInstance, 0, len(records))
	for _, item := range records {
		ip, err := netip.ParseAddr(item.IP)
		if err != nil || !validAddress(ip, item.Port) || !validName(item.Cluster, 128) ||
			cluster != "" && item.Cluster != cluster || item.Service != qualified ||
			item.Weight == nil || item.Enabled == nil || item.Healthy == nil || item.Ephemeral == nil || !validMetadata(item.Metadata) {
			// 任一异常成员都可能隐藏原注册或挟带其它作用域，整份应答不构成路由证据。
			return nil, ErrResponse
		}
		address := netip.AddrPortFrom(ip.Unmap(), item.Port)
		if _, duplicate := seen[address]; duplicate {
			return nil, ErrResponse
		}
		seen[address] = struct{}{}
		instances = append(instances, observedInstance{
			Instance: Instance{
				Address:   address,
				Weight:    *item.Weight,
				Ephemeral: *item.Ephemeral,
				Metadata:  item.Metadata,
			},
			healthy: *item.Healthy,
			enabled: *item.Enabled,
		})
	}
	return instances, nil
}

// instanceScope 业务作用：把临时实例的规范地址绑定固定命名作用域，确保发布、续约和删除命中同一身份。
// 参数说明：
// - service：当前未分组的逻辑服务名。
// - address：当前实例已确定的 IP 和端口。
// 返回：独立命名参数。没有客户端、非法服务或不可登记的地址不授权发出远端操作。
func (c *Client) instanceScope(service string, address netip.AddrPort) (url.Values, error) {
	if c == nil || c.http == nil || !validName(service, 512) {
		return nil, ErrConfig
	}
	if !validAddress(address.Addr(), address.Port()) {
		return nil, ErrInstance
	}
	values := c.scope(service)
	values.Set("ip", address.Addr().Unmap().String())
	values.Set("port", strconv.Itoa(int(address.Port())))
	values.Set("ephemeral", "true")
	return values, nil
}

// validAddress 业务作用：限制 Nacos 实例身份为可明确发布的实际网络端点。
// 参数说明：
// - address：候选 IP，作用域标识不能随注册传播。
// - port：候选业务端口。
// 返回：具体单播和非零端口时为 true，通配、组播或带区域的地址拒绝。
func validAddress(address netip.Addr, port uint16) bool {
	ip := address.Unmap()
	return port != 0 && ip.IsValid() && ip.Zone() == "" && !ip.IsUnspecified() && !ip.IsMulticast()
}

// validMetadata 业务作用：限制单实例可传播的元数据，避免非法字符和体量超界进入协议或候选集合。
// 参数说明：
// - values：当前实例的原始键值集合。
// 返回：每个名称有效且总字节数不越界时为 true，空集合合法。
func validMetadata(values map[string]string) bool {
	if len(values) > maxMetadataKeys {
		return false
	}
	remaining := maxMetadataBytes
	for key, value := range values {
		if key == "" || len(key) > remaining || !utf8.ValidString(key) {
			return false
		}
		remaining -= len(key)
		if len(value) > remaining || !utf8.ValidString(value) {
			return false
		}
		remaining -= len(value)
	}
	return true
}

// mutate 业务作用：同时验证 Nacos 外层状态及实例写入确认，避免只凭 HTTP 状态就宣告远端完成。
// 参数说明：
// - ctx：本次写入的预算及取消。
// - method：发布、续约或摘流使用的固定 HTTP 方法。
// - values：固定原实例身份及允许的业务字段。
// - admit：发布或续报的可选宿主门禁，析出关闭动作时为空。
// 返回：收到明确确认后成功，权限拒绝、缺席或无法确认分别保留。
func (c *Client) mutate(ctx context.Context, method string, values url.Values, admit httpclient.ExternalAdmission) error {
	data, err := c.callAdmitted(ctx, method, "", values, admit)
	if err != nil {
		return err
	}
	var acknowledgement string
	if json.Unmarshal(data, &acknowledgement) != nil || acknowledgement != "ok" {
		return ErrResponse
	}
	return nil
}
