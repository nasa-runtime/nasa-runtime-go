package httpclient

import (
	"context"
	"errors"
	"hash/maphash"
	"math"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

type Instance struct {
	Host    string
	Port    uint16
	HTTPS   bool
	Healthy bool
	Enabled bool
	Weight  float64
}

// Discovery提供所选连接内的当前服务事实，注册与发现资源生命周期仍属于注入方。
type Discovery interface {
	// Discover 业务作用：在调用总期限内取得当前服务实例，不把其他环境或外部DNS当成回退来源。
	// 参数说明：
	// - ctx：包含同一次HTTP调用总预算的上下文。
	// - service：保持原大小写的有限逻辑服务名。
	// 返回：完整当前集合或错误；成功空集是权威无实例。返回后实现不得修改集合，缓存新鲜度及连接资格由原发现owner保证。
	Discover(ctx context.Context, service string) ([]Instance, error)
}

// AdmissionDiscovery在原发现owner的资格保护范围内提交一次不可隐式重放的HTTP工作。
type AdmissionDiscovery interface {
	Discovery
	// SubmitIfCurrent 业务作用：在与候选撤销共用的保护边界内复验当前完整实例，再同步提交本次传输工作。
	// 参数说明：
	// - ctx：同一次HTTP调用总预算。
	// - service：此前读取事实的同一逻辑服务。
	// - instance：从该事实中选定的完整候选，不仅是主机和端口。
	// - submit：只在当前资格成立时同步调用一次；回调仅向客户端有限责任域提交传输，不等待网络或重入发现接口。
	// 返回：接受且回调成功时返回nil，拒绝时不得调用回调；不得保存回调或在返回后调用。已提交后返回错误属于结局可能已发生，不能当作未发送。
	SubmitIfCurrent(ctx context.Context, service string, instance Instance, submit func() error) error
}

type resolvedTarget struct {
	url      *url.URL
	service  string
	instance Instance
	internal bool
	observed *observedSelection
}

// resolveTarget 业务作用：在唯一选定的发现来源内校验当前实例并轮询选址，强制外部URL不被同名服务接管，普通URL仅按显式场景策略解释。
// 参数说明：
// - ctx：同一次调用总期限。
// - request：已经冻结且未被外部修改的路由意图。
// 返回：完整物理HTTP(S)目标；内部发现缺席、出错、空集、畸形或目录满时拒绝，不尝试普通DNS或其他场景。
func (s *clientState) resolveTarget(ctx context.Context, request *requestState) (target *resolvedTarget, err error) {
	if request.kind == TargetExternal || request.kind == TargetURL && !s.config.HTTPHostAsService {
		parsed, err := url.Parse(request.target)
		if err != nil {
			return nil, ErrRequest
		}
		return &resolvedTarget{url: parsed}, nil
	}
	service := request.service
	scheme := ""
	if request.kind == TargetURL {
		parsed, err := url.Parse(request.target)
		if err != nil || !validService(parsed.Hostname()) {
			return nil, ErrRequest
		}
		// 场景明确把HTTP主机解释为服务身份；保留原协议，强制外部请求已在前面的分支绕过该规则。
		service = parsed.Hostname()
		scheme = parsed.Scheme
	}
	// 显式内部路由失去来源时必须拒绝，不能把服务名当作外部域名继续发送。
	if s.discovery == nil && s.observed == nil {
		return nil, ErrDiscoveryDisabled
	}
	var observed *observedSet
	var instances []Instance
	if s.observed != nil {
		observed, err = s.observed.resolve(ctx, service, s.config.MaxInstances)
		if err == nil {
			instances = observed.instances
			defer func() {
				if target == nil {
					observed.watch.Close()
				}
			}()
		}
	} else {
		instances, err = s.discovery.Discover(ctx, service)
	}
	if err != nil {
		return nil, newCallError(ErrDiscovery, errors.Join(err, ctx.Err()))
	}
	if len(instances) > s.config.MaxInstances {
		return nil, ErrDiscovery
	}
	eligible := make([]Instance, 0, len(instances))
	seen := make(map[string]struct{}, len(instances))
	for _, instance := range instances {
		if instance.Port == 0 || !validInstanceHost(instance.Host) {
			return nil, ErrDiscovery
		}
		address := net.JoinHostPort(instance.Host, strconv.Itoa(int(instance.Port)))
		if _, exists := seen[address]; exists {
			return nil, ErrDiscovery
		}
		seen[address] = struct{}{}
		if instance.Enabled && instance.Healthy && instance.Weight > 0 && !math.IsNaN(instance.Weight) && !math.IsInf(instance.Weight, 0) {
			eligible = append(eligible, instance)
		}
	}
	// 权威空集或全部实例退役都不属于可使用旧路由的传输故障。
	if len(eligible) == 0 {
		return nil, ErrNoInstances
	}
	s.mu.Lock()
	next, exists := s.services[service]
	if !exists {
		if len(s.services) >= s.config.MaxServices {
			s.mu.Unlock()
			return nil, ErrServiceCapacity
		}
		// 每客户端和服务以独立随机种子起步，避免多个进程冷启动集中到同一个实例。
		next = maphash.String(s.seed, service)
	}
	selected := eligible[next%uint64(len(eligible))]
	s.services[strings.Clone(service)] = next + 1
	s.mu.Unlock()
	parsed, err := url.ParseRequestURI(request.path)
	if err != nil {
		return nil, ErrRequest
	}
	parsed.Scheme = "http"
	if selected.HTTPS {
		parsed.Scheme = "https"
	}
	if scheme != "" {
		parsed.Scheme = scheme
	}
	parsed.Host = net.JoinHostPort(selected.Host, strconv.Itoa(int(selected.Port)))
	parsed.RawQuery = request.query
	var selection *observedSelection
	if observed != nil {
		selection, err = observed.selectCandidate(selected)
		if err != nil {
			return nil, err
		}
	}
	return &resolvedTarget{
		url:      parsed,
		service:  service,
		instance: selected,
		internal: true,
		observed: selection,
	}, nil
}

// validInstanceHost 业务作用：确认实例只提供物理主机身份，不能用URL、凭据或路径替换当前服务的路由边界。
// 参数说明：
// - host：原实例的主机或无括号IP地址。
// 返回：有限合法IP或DNS主机时为真；空、分隔符、无效标签及编码拒绝，不解析DNS或确认网络可达。
func validInstanceHost(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if address, err := netip.ParseAddr(host); err == nil {
		return address.Zone() == ""
	}
	if strings.HasSuffix(host, ".") {
		host = host[:len(host)-1]
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for index := 0; index < len(label); index++ {
			value := label[index]
			if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '-') {
				return false
			}
		}
	}
	return true
}
