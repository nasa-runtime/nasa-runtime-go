package nadisc_consul

import (
	"context"
	"encoding/base64"
	"net"
	"strconv"
	"strings"
	"unicode/utf8"

	"nasa/nadisc"
)

const (
	metadataPrefix = "nasa_meta_"
	nodeIDKey      = "nasa.consul.node_id"
	instanceIDKey  = "nasa.consul.instance_id"
)

type healthEntry struct {
	Node    healthNode    `json:"Node"`
	Service healthService `json:"Service"`
	Checks  []healthCheck `json:"Checks"`
}

type healthNode struct {
	ID         string `json:"ID"`
	Address    string `json:"Address"`
	Datacenter string `json:"Datacenter"`
}

type healthService struct {
	ID      string            `json:"ID"`
	Name    string            `json:"Service"`
	Address string            `json:"Address"`
	Port    uint16            `json:"Port"`
	Weights *healthWeight     `json:"Weights"`
	Meta    map[string]string `json:"Meta"`
}

type healthWeight struct {
	Passing *uint16 `json:"Passing"`
}

type healthCheck struct {
	ID        string `json:"CheckID"`
	ServiceID string `json:"ServiceID"`
	Status    string `json:"Status"`
	Type      string `json:"Type"`
}

// project 业务作用：把完整 node、service 和 checks 转化为可用的同作用域候选事实。
// 参数说明：
// - ctx：原读取及映射期限。
// - service：固定真实 Consul 服务名。
// - rows：已通过索引及权限校验的完整健康结果。
// 返回：带独立元数据的实例集合，含不健康成员。发现冲突或非法记录时整份拒绝。
func (p *Provider) project(ctx context.Context, service string, rows []healthEntry) (nadisc.ProviderSnapshot, error) {
	instances := make([]nadisc.Instance, 0, len(rows))
	identities := make(map[string]struct{}, len(rows))
	endpoints := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nadisc.ProviderSnapshot{}, err
		}
		if row.Service.Name != service || row.Node.Datacenter != "" && row.Node.Datacenter != p.options.Datacenter ||
			!validConsulName(row.Node.ID, 128) || !validConsulName(row.Service.ID, 240) || row.Checks == nil || row.Service.Port == 0 {
			// 不完整身份可能把其它 Consul 服务混入原集合，不能继续发布证据。
			return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
		}
		address := row.Service.Address
		if address == "" {
			address = row.Node.Address
		}
		host, ok := nadisc.CanonicalHost(address)
		if !ok {
			return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
		}
		id := base64.RawURLEncoding.EncodeToString([]byte(row.Node.ID)) + "." + base64.RawURLEncoding.EncodeToString([]byte(row.Service.ID))
		endpoint := net.JoinHostPort(host, strconv.Itoa(int(row.Service.Port)))
		if _, duplicate := identities[id]; duplicate {
			return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
		}
		if _, duplicate := endpoints[endpoint]; duplicate {
			return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
		}
		identities[id], endpoints[endpoint] = struct{}{}, struct{}{}
		weight := float64(1)
		if row.Service.Weights != nil {
			if row.Service.Weights.Passing == nil {
				return nadisc.ProviderSnapshot{}, nadisc.ErrEvidence
			}
			weight = float64(*row.Service.Weights.Passing)
		}
		metadata, err := projectMetadata(row.Service.Meta, row.Node.ID, row.Service.ID)
		if err != nil {
			return nadisc.ProviderSnapshot{}, err
		}
		instances = append(instances, nadisc.Instance{
			ID:       id,
			Host:     host,
			Port:     row.Service.Port,
			Healthy:  row.healthy(),
			Enabled:  true,
			Weight:   weight,
			Metadata: metadata,
		})
	}
	return nadisc.ProviderSnapshot{
		Instances: instances,
		Evidence:  nadisc.EvidenceBackendHealth,
	}, nil
}

// healthy 业务作用：要求节点检查和该服务自己的检查均提供有效 passing 证据。
// 参数说明: 无。
// 返回：有节点检查、有本服务检查且所有检查均为 passing 时为 true。
func (row healthEntry) healthy() bool {
	var node, own bool
	for _, check := range row.Checks {
		if check.Status != "passing" {
			return false
		}
		node = node || check.ServiceID == ""
		own = own || check.ServiceID == row.Service.ID
	}
	return node && own
}

// projectMetadata 业务作用：还原 Consul 中保留的跨语言元数据键，确保后端身份不可被业务元数据覆盖。
// 参数说明：
// - values：Consul 原服务记录中的键和值。
// - node：由 Consul 报告的节点身份。
// - instance：由 Consul 报告的服务实例身份。
// 返回：独立中立字典。编码不合法、规范化冲突或试图覆盖保留键时拒绝。
func projectMetadata(values map[string]string, node, instance string) (map[string]string, error) {
	if len(values) > 126 {
		return nil, nadisc.ErrEvidence
	}
	result := make(map[string]string, len(values)+2)
	result[nodeIDKey], result[instanceIDKey] = node, instance
	for key, value := range values {
		if len(key) == 0 || len(key) > 128 || len(value) > 512 || !utf8.ValidString(value) {
			return nil, nadisc.ErrEvidence
		}
		if encoded, projected := strings.CutPrefix(key, metadataPrefix); projected {
			original, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
			if err != nil || len(original) == 0 || !utf8.Valid(original) {
				return nil, nadisc.ErrEvidence
			}
			key = string(original)
		}
		if _, exists := result[key]; exists {
			return nil, nadisc.ErrEvidence
		}
		result[key] = value
	}
	return result, nil
}
