package nadisc_kubernetes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"

	"nasa/nadisc"
)

type objectMetadata struct {
	Name              string            `json:"name"`
	Namespace         string            `json:"namespace"`
	UID               string            `json:"uid"`
	Version           string            `json:"resourceVersion"`
	Labels            map[string]string `json:"labels"`
	OwnerReferences   []ownerReference  `json:"ownerReferences"`
	DeletionTimestamp *string           `json:"deletionTimestamp"`
}

type ownerReference struct {
	UID        string `json:"uid"`
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
	Controller bool   `json:"controller"`
}

type serviceObject struct {
	Metadata objectMetadata `json:"metadata"`
	Spec     *serviceSpec   `json:"spec"`
}

type serviceSpec struct {
	Type                     string            `json:"type"`
	Selector                 map[string]string `json:"selector"`
	PublishNotReadyAddresses bool              `json:"publishNotReadyAddresses"`
	Ports                    []servicePort     `json:"ports"`
}

type servicePort struct {
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
}

type endpointSlice struct {
	Metadata    objectMetadata              `json:"metadata"`
	AddressType string                      `json:"addressType"`
	Ports       requiredList[slicePort]     `json:"ports"`
	Endpoints   requiredList[sliceEndpoint] `json:"endpoints"`
}

type slicePort struct {
	Name     string `json:"name"`
	Port     uint16 `json:"port"`
	Protocol string `json:"protocol"`
}

type sliceEndpoint struct {
	Addresses  []string            `json:"addresses"`
	Conditions *endpointConditions `json:"conditions"`
	TargetRef  *targetReference    `json:"targetRef"`
}

type endpointConditions struct {
	Ready       *bool `json:"ready"`
	Serving     *bool `json:"serving"`
	Terminating *bool `json:"terminating"`
}

type targetReference struct {
	UID string `json:"uid"`
}

type slicePage struct {
	Metadata struct {
		Version  string `json:"resourceVersion"`
		Continue string `json:"continue"`
	} `json:"metadata"`
	Items []endpointSlice `json:"items"`
}

type requiredList[T any] struct {
	values  []T
	present bool
}

// UnmarshalJSON 业务作用：区分控制器明确发出的空列表和缺少字段的半快照。
// 参数说明：
// - raw：Kubernetes 声明的 null 或完整列表值。
// 返回：记录字段已出现及其列表，非法字段类型直接拒绝解码。
func (list *requiredList[T]) UnmarshalJSON(raw []byte) error {
	if err := json.Unmarshal(raw, &list.values); err != nil {
		return err
	}
	list.present = true
	return nil
}

// project 业务作用：从完整分页结果中仅接纳由当前 Service 控制的路由，保持端点归属、实际 TCP 端口和 readiness 条件。
// 参数说明：
// - ctx：完成筛选及实例投影的原观察期限。
// - binding：原 Service、命名端口和地址族。
// - service：分页前后已确认属于同一代的对象。
// - discovered：成功读齐的 Service EndpointSlice 集合。
// 返回：有界的确定顺序结果。控制器来源或命名端口失效时撤销旧候选，切片数据不全无法交付部分结果。
func (p *Provider) project(ctx context.Context, binding ServiceBinding, service serviceObject, discovered []endpointSlice) ([]nadisc.Instance, error) {
	if service.Spec.Type == "ExternalName" || len(service.Spec.Selector) == 0 {
		// 只有拥有 selector 的 Service 才能为控制器端点提供可信来源。
		return nil, nadisc.ErrEvidence
	}
	if service.Metadata.DeletionTimestamp != nil {
		return []nadisc.Instance{}, nil
	}
	namedPorts := 0
	for _, port := range service.Spec.Ports {
		if port.Name == binding.PortName && port.Protocol == "TCP" {
			namedPorts++
		}
	}
	if namedPorts != 1 {
		// 当前命名端口已失效时，旧 Slice 即使仍可读也不能授权任何新业务。
		return nil, nadisc.ErrEvidence
	}
	instances := make(map[netip.AddrPort]nadisc.Instance)
	examined := 0
	for _, discoveredSlice := range discovered {
		if !discoveredSlice.Endpoints.present || !discoveredSlice.Ports.present {
			return nil, nadisc.ErrUnavailable
		}
		if !discoveredSlice.ownedBy(binding, service.Metadata.UID) {
			// 同名 Service 的旧 Slice 或其它控制器对象不参与本代路由。
			continue
		}
		if discoveredSlice.AddressType != "IPv4" && discoveredSlice.AddressType != "IPv6" {
			return nil, nadisc.ErrEvidence
		}
		if len(discoveredSlice.Endpoints.values) == 0 {
			// 控制器明确报告空端点时无须端口即可保留这项撤权事实。
			continue
		}
		port, err := discoveredSlice.namedPort(binding.PortName)
		if err != nil {
			return nil, err
		}
		for _, endpoint := range discoveredSlice.Endpoints.values {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if endpoint.Addresses == nil || endpoint.Conditions == nil {
				return nil, nadisc.ErrUnavailable
			}
			target := ""
			if endpoint.TargetRef != nil {
				target = endpoint.TargetRef.UID
				if target != "" && !opaque(target, 512) {
					return nil, nadisc.ErrEvidence
				}
			}
			healthy := endpoint.Conditions.eligible(service.Spec.PublishNotReadyAddresses)
			for _, rawIP := range endpoint.Addresses {
				examined++
				addr, err := netip.ParseAddr(rawIP)
				if examined > p.options.MaxInstances {
					return nil, nadisc.ErrUnavailable
				}
				if err != nil || addr.IsUnspecified() || addr.IsMulticast() || addr.Zone() != "" || addr.Is4In6() ||
					addr.Is4() != (discoveredSlice.AddressType == "IPv4") {
					return nil, nadisc.ErrEvidence
				}
				if binding.Family == IPv4 && !addr.Is4() || binding.Family == IPv6 && !addr.Is6() {
					continue
				}
				physical := netip.AddrPortFrom(addr, port)
				if previous, present := instances[physical]; present {
					// 同一物理端点的不同 target 不能延续旧身份，重复记录保留更严格的健康结果。
					previous.Healthy = previous.Healthy && healthy && previous.Metadata[targetUIDKey] == target
					instances[physical] = previous
				} else {
					instances[physical] = p.instance(binding, service.Metadata.UID, target, physical, healthy)
				}
			}
		}
	}
	addresses := make([]netip.AddrPort, 0, len(instances))
	for address := range instances {
		addresses = append(addresses, address)
	}
	slices.SortFunc(addresses, netip.AddrPort.Compare)
	result := make([]nadisc.Instance, 0, len(addresses))
	for _, address := range addresses {
		result = append(result, instances[address])
	}
	return result, nil
}

// ownedBy 业务作用：将切片限定在当前 namespace、Service 标签及控制器 ownerReference 代次。
// 参数说明：
// - binding：固定 Service 范围。
// - uid：前后复验的当前 Service UID。
// 返回：未删除并归当前 Service 控制时为 true。
func (slice endpointSlice) ownedBy(binding ServiceBinding, uid string) bool {
	metadata := slice.Metadata
	if metadata.Namespace != binding.Namespace || metadata.DeletionTimestamp != nil || metadata.Labels[serviceLabel] != binding.Name {
		return false
	}
	for _, owner := range metadata.OwnerReferences {
		if owner.UID == uid && owner.Kind == "Service" && owner.APIVersion == "v1" && owner.Controller {
			return true
		}
	}
	return false
}

// namedPort 业务作用：从当前非空切片取得实际工作负载端口，避免把 Service 虚拟端口用于业务发送。
// 参数说明：
// - name：原绑定的命名端口。
// 返回：唯一非零实际 TCP 端口。缺席、非法或重复时拒绝使用整个切片。
func (slice endpointSlice) namedPort(name string) (uint16, error) {
	var port uint16
	for _, item := range slice.Ports.values {
		if item.Name != name || item.Protocol != "TCP" {
			continue
		}
		if item.Port == 0 || port != 0 {
			return 0, nadisc.ErrUnavailable
		}
		port = item.Port
	}
	if port == 0 {
		return 0, nadisc.ErrUnavailable
	}
	return port, nil
}

// eligible 业务作用：根据真实工作负载状态阻止终止或未服务的端点接流。
// 参数说明：
// - publishesUnready：Service 是否会把未就绪端点标成 ready。
// 返回：明确 ready，且 serving、terminating 政策允许时为 true。
func (condition endpointConditions) eligible(publishesUnready bool) bool {
	return condition.Ready != nil && *condition.Ready &&
		(condition.Terminating == nil || !*condition.Terminating) &&
		(condition.Serving != nil && *condition.Serving || condition.Serving == nil && !publishesUnready)
}

const (
	serviceUIDKey = "nasa.kubernetes.service_uid"
	targetUIDKey  = "nasa.kubernetes.target_uid"
)

// instance 业务作用：把集群、Service 及 target 代次绑定到路由身份，限制地址复用导致的旧候选复活。
// 参数说明：
// - binding：冻结的 namespace/Service 及端口。
// - serviceUID：当前 Service 的对象身份。
// - targetUID：切片报告的目标身份。空值仅在同一 Service 代次内使用该地址。
// - address：实际工作负载 IP 和端口。
// - healthy：由 Kubernetes 条件裁定的健康。
// 返回：可由共享发现器验证的独立实例事实。身份不包含凭据或逻辑别名。
func (p *Provider) instance(binding ServiceBinding, serviceUID, targetUID string, address netip.AddrPort, healthy bool) nadisc.Instance {
	key := strings.Join([]string{
		p.base.String(),
		binding.Namespace,
		binding.Name,
		serviceUID,
		targetUID,
		address.String(),
		"TCP",
	}, "\x00")
	digest := sha256.Sum256([]byte(key))
	return nadisc.Instance{
		ID:      "kube-" + hex.EncodeToString(digest[:]),
		Host:    address.Addr().String(),
		Port:    address.Port(),
		Healthy: healthy,
		Enabled: true,
		Weight:  1,
		Metadata: map[string]string{
			serviceUIDKey: serviceUID,
			targetUIDKey:  targetUID,
		},
	}
}
