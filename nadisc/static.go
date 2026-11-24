package nadisc

import (
	"context"
	"maps"
	"slices"
	"sync"
)

const (
	MaxStaticServices  = 256
	MaxStaticInstances = 4096
	MaxStaticBytes     = 16 << 20
)

// StaticProvider 是有界的显式服务目录，可原子替换单个服务的完整事实。
type StaticProvider struct {
	state *staticProviderState
}

type staticProviderState struct {
	mu        sync.RWMutex
	services  map[string]*snapshotData
	instances int
	bytes     int
}

// NewStaticProvider 业务作用：校验并冻结完整静态服务目录，使未授权的地址和部分表无法作为路由事实。
// 参数说明：
// - services：显式服务及其完整成员。允许空目录和显式空服务，返回前不得并发修改输入。
// 返回：配置整体有效时返回静态 provider，失败时不发布任何部分目录。
func NewStaticProvider(services map[string][]Instance) (*StaticProvider, error) {
	if len(services) > MaxStaticServices {
		return nil, ErrCapacity
	}
	provider := &StaticProvider{
		state: &staticProviderState{
			services: make(map[string]*snapshotData, len(services)),
		},
	}
	for name, instances := range services {
		if err := provider.Replace(name, instances); err != nil {
			return nil, err
		}
	}
	return provider, nil
}

// Replace 业务作用：在容量和完整事实校验后一次替换指定服务，使错误变更不影响正在使用的配置。
// 参数说明：
// - service：要新增或替换的逻辑服务名。
// - instances：该服务的完整新成员，空列表显式撤回原成员。返回前不得并发修改输入。
// 返回：原子安装后成功，非法成员或容量不足时原目录保持有效。连接在下一轮观察采用新配置。
func (p *StaticProvider) Replace(service string, instances []Instance) error {
	if p == nil || p.state == nil || !validLocalService(service) {
		return ErrConfig
	}
	data, err := freezeMembers(instances, Policy{
		MaxInstances: 1024,
		MaxBytes:     1 << 20,
	})
	if err != nil {
		return err
	}
	state := p.state
	state.mu.Lock()
	defer state.mu.Unlock()
	count, bytes := state.instances+len(data.ordered), state.bytes+data.bytes
	if previous := state.services[service]; previous != nil {
		count -= len(previous.ordered)
		bytes -= previous.bytes
	} else if len(state.services) >= MaxStaticServices {
		return ErrCapacity
	}
	if count > MaxStaticInstances || bytes > MaxStaticBytes {
		return ErrCapacity
	}
	// 先确认整个变更和聚合容量，读者只会看到旧表或完整新成员。
	state.services[service] = data
	state.instances, state.bytes = count, bytes
	return nil
}

// Observe 业务作用：读取明确绑定服务的静态成员，提供完整配置证据及独立副本。
// 参数说明：
// - ctx：原发现轮次的预算。
// - service：静态表中的逻辑服务名。
// 返回：完整静态事实或权威空集。未绑定服务缺少访问资格，取消时不交付旧事实。
func (p *StaticProvider) Observe(ctx context.Context, service string) (ProviderSnapshot, error) {
	if p == nil || p.state == nil || ctx == nil || !validLocalService(service) {
		return ProviderSnapshot{}, ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return ProviderSnapshot{}, err
	}
	p.state.mu.RLock()
	data := p.state.services[service]
	p.state.mu.RUnlock()
	if data == nil {
		return ProviderSnapshot{}, ErrAuthority
	}
	instances := (Snapshot{data: data}).Instances()
	if err := ctx.Err(); err != nil {
		return ProviderSnapshot{}, err
	}
	return ProviderSnapshot{
		Instances: instances,
		Evidence:  EvidenceStatic,
	}, nil
}

// Services 业务作用：让宿主枚举显式绑定的静态服务及空服务。
// 参数说明: 无。
// 返回：独立的字典序服务名。未初始化时返回 nil。
func (p *StaticProvider) Services() []string {
	if p == nil || p.state == nil {
		return nil
	}
	p.state.mu.RLock()
	defer p.state.mu.RUnlock()
	return slices.Sorted(maps.Keys(p.state.services))
}

// validLocalService 业务作用：限制静态表和 DNS 绑定使用的唯一逻辑名。
// 参数说明：
// - value：服务表中的原名称。
// 返回：长度为一至 128 字节的字母、数字、连字符、下划线或点时为 true，保留原大小写。
func validLocalService(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for index := 0; index < len(value); index++ {
		ch := value[index]
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' || ch == '.') {
			return false
		}
	}
	return true
}
