package nametrics_core

import (
	"sort"
	"strings"
)

type IdentityConfig struct {
	ServiceName    string
	Environment    string
	Cluster        string
	InstanceID     string
	Region         *string
	Zone           *string
	ServiceVersion *string
}

type IdentityDefaults struct {
	Application          string
	LocalInstance        string
	TelemetryServiceName string
	TelemetryInstanceID  string
}

type Identity struct {
	state *identityState
}

type identityState struct {
	labels []Label
	bytes  int
}

// NewIdentity 业务作用：冻结跨指标出口一致的部署身份，阻止来源或请求覆盖进程服务与实例归属。
// 参数说明：
// - config：服务、环境、集群和实例身份及可选区域、可用区和业务制品版本。
// - defaults：服务名缺省使用Application；仅local环境允许缺省实例使用LocalInstance，非空遥测身份须一致。
// 返回：四至七个按名称排序的固定标签；非法标识返回ErrInvalid，遥测归属冲突返回ErrConflict，不读取环境或主机信息。
func NewIdentity(config IdentityConfig, defaults IdentityDefaults) (*Identity, error) {
	service := config.ServiceName
	if service == "" {
		service = defaults.Application
	}
	instance := config.InstanceID
	if instance == "" && config.Environment == "local" {
		instance = defaults.LocalInstance
	}
	if !validIdentityValue(service, 63) || !validIdentityValue(config.Environment, 32) || !validIdentityValue(config.Cluster, 63) || !validIdentityValue(instance, 128) {
		return nil, ErrInvalid
	}
	labels := []Label{
		{
			Name:  "service_name",
			Value: service,
		},
		{
			Name:  "deployment_environment",
			Value: config.Environment,
		},
		{
			Name:  "cluster",
			Value: config.Cluster,
		},
		{
			Name:  "service_instance_id",
			Value: instance,
		},
	}
	for _, item := range []struct {
		name  string
		value *string
		max   int
	}{
		{
			"region",
			config.Region,
			63,
		},
		{
			"zone",
			config.Zone,
			63,
		},
		{
			"service_version",
			config.ServiceVersion,
			64,
		},
	} {
		if item.value == nil {
			continue
		}
		if !validIdentityValue(*item.value, item.max) {
			return nil, ErrInvalid
		}
		labels = append(labels, Label{
			Name:  item.name,
			Value: *item.value,
		})
	}
	if defaults.TelemetryServiceName != "" && defaults.TelemetryServiceName != service || defaults.TelemetryInstanceID != "" && defaults.TelemetryInstanceID != instance {
		// 指标与遥测不能为同一进程宣称不同服务或实例，保留宿主已经确定的身份边界。
		return nil, ErrConflict
	}
	sort.Slice(labels, func(left, right int) bool {
		return labels[left].Name < labels[right].Name
	})
	bytes := 0
	for i := range labels {
		labels[i].Value = strings.Clone(labels[i].Value)
		bytes += len(labels[i].Value)
	}
	return &Identity{state: &identityState{
		labels: labels,
		bytes:  bytes,
	}}, nil
}

// validIdentityValue 业务作用：限制启动期身份的稳定ASCII字符域与长度，不接受请求正文或控制字符。
// 参数说明：
// - value：候选部署身份。
// - maxBytes：该身份字段的独立字节上限。
// 返回：非空且只含字母、数字、点、下划线或连字符时true。
func validIdentityValue(value string, maxBytes int) bool {
	if len(value) == 0 || len(value) > maxBytes {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

// Labels 业务作用：交付已经冻结的部署标签，供宿主核对跨出口身份而不授予修改资格。
// 参数说明: 无。
// 返回：独立且有序的标签列表；零值身份返回ErrInvalid，改动返回值不改变已有读者。
func (i *Identity) Labels() ([]Label, error) {
	if i == nil || i.state == nil {
		return nil, ErrInvalid
	}
	result := make([]Label, len(i.state.labels))
	copy(result, i.state.labels)
	return result, nil
}

// String 业务作用：身份默认诊断不展开部署、集群或实例值。
// 参数说明: 无。
// 返回：固定类型摘要。
func (i Identity) String() string {
	return "nametrics_core.Identity"
}

// GoString 业务作用：详细格式化同样保持固定部署身份私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (i Identity) GoString() string {
	return i.String()
}
