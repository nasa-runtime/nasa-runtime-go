package napp

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"

	"nasa/nabase/httpclient"
	"nasa/nanacos"
)

var (
	ErrNacosGRPCRegistration         = errors.New("napp: invalid managed Nacos gRPC registration")
	ErrNacosGRPCRegistrationStartup  = errors.New("napp: Nacos gRPC registration startup not confirmed")
	ErrNacosGRPCRegistrationTask     = errors.New("napp: Nacos gRPC registration supervision interrupted")
	ErrNacosGRPCRegistrationResidual = errors.New("napp: earlier Nacos gRPC registration write may remain")
)

// NacosGRPCRegistrationFilePlan 持有同代文件为内置 gRPC 监听声明的注册及命名权威。
type NacosGRPCRegistrationFilePlan struct {
	file *NacosHTTPRegistrationFilePlan
}

// NacosGRPCRegistrationPlan 绑定实际命名客户端和本地资格，供 ServiceRunner 冻结一个内置监听的注册。
type NacosGRPCRegistrationPlan struct {
	eligibility *DiscoveryEligibilityPlan
	client      *nanacos.Client
	options     NacosHTTPRegistrationOptions
}

type serviceNacosGRPCRegistration struct {
	nacosRegistrationOwner
	grpc       *serviceGRPC
	source     *DiscoveryEligibility
	retired    chan struct{}
	retireOnce sync.Once
	watchStop  sync.Once
}

// shutdownReserve 业务作用：让全局预检和监听摘流使用同一份 Nacos 注销预算。
// 参数说明: 无。
// 返回：至少三秒。声明需要更长注销期限时预留完整配置时长。
func (plan *NacosGRPCRegistrationPlan) shutdownReserve() time.Duration {
	return max(grpcRegistrationStopBudget, plan.options.DeregisterTimeout)
}

// NacosGRPCRegistration 业务作用：解析同一启动代中属于内置 gRPC 监听的 Nacos 注册。
// 参数说明：
// - name：原 discovery.registrations 中的目标名称。
// 返回：包含同代权威及公告属性的计划。其它监听、错配资格或框架保留元数据拒绝。
func (plan *DiscoveryEligibilityPlan) NacosGRPCRegistration(name string) (*NacosGRPCRegistrationFilePlan, error) {
	file, err := plan.nacosRegistration(name, "grpc")
	if err != nil || file.options.ListenerOwner != "grpc" {
		return nil, ErrNacosGRPCRegistration
	}
	for key := range file.options.Metadata {
		if strings.HasPrefix(key, "nasa.grpc.") || strings.HasPrefix(key, "nasa.discovery.") || strings.HasPrefix(key, "nasa.saga.") {
			// 实际监听和原注册所有者独占元数据投影，文件不能伪造协议或所有者。
			return nil, ErrNacosGRPCRegistration
		}
	}
	return &NacosGRPCRegistrationFilePlan{file: file}, nil
}

// Registration 业务作用：提供同代资格组件需要的目标、原命名连接引用及就绪策略。
// 参数说明: 无。
// 返回：原注册目标及两类就绪条件；空计划交付零值。
func (plan *NacosGRPCRegistrationFilePlan) Registration() (string, string, DiscoveryRegistrationReadiness) {
	if plan == nil {
		return "", "", DiscoveryRegistrationReadiness{}
	}
	return plan.file.Registration()
}

// NewClient 业务作用：以固定的命名权威、同代凭据和限额创建注册客户端。
// 参数说明：
// - transport：宿主持有的实际 HTTP 客户端，须执行文件显式指定的信任根。
// 返回：可交给 Bind 的固定客户端，本地构造不访问 Nacos，私有信任错配时拒绝。
func (plan *NacosGRPCRegistrationFilePlan) NewClient(transport *httpclient.Client) (*nanacos.Client, error) {
	if plan == nil || plan.file == nil {
		return nil, ErrNacosGRPCRegistration
	}
	client, err := plan.file.NewClient(transport)
	if errors.Is(err, ErrNacosHTTPRegistration) {
		return nil, ErrNacosGRPCRegistration
	}
	return client, err
}

// Bind 业务作用：核验同一配置的固定命名客户端，给 ServiceRunner 交付唯一受管 gRPC 注册。
// 参数说明：
// - client：由宿主管理信任与生命周期的真实 Nacos 客户端。
// - eligibilityOwner：同一应用的资格组件，空值采用 discovery。
// 返回：可直接给 ServiceOptions 的不可变计划。权威和预算不一致时拒绝。
func (plan *NacosGRPCRegistrationFilePlan) Bind(client *nanacos.Client, eligibilityOwner string) (*NacosGRPCRegistrationPlan, error) {
	if plan == nil || plan.file == nil || !client.MatchesRegistrationSource(plan.file.source) {
		return nil, ErrNacosGRPCRegistration
	}
	if eligibilityOwner == "" {
		eligibilityOwner = "discovery"
	}
	if !validResourceName(eligibilityOwner) || eligibilityOwner == serviceGRPCName {
		return nil, ErrNacosGRPCRegistration
	}
	options := plan.file.options
	options.Name = "nacos-grpc:" + options.Registration
	if !validResourceName(options.Name) || options.Name == eligibilityOwner {
		return nil, ErrNacosGRPCRegistration
	}
	options.DiscoveryEligibilityOwner = eligibilityOwner
	options.expectedReadiness = &plan.file.readiness
	return &NacosGRPCRegistrationPlan{
		eligibility: plan.file.eligibility,
		client:      client,
		options:     options,
	}, nil
}

// component 业务作用：让受管注册依赖实际绑定的 gRPC 监听及应用中原资格组件。
// 参数说明：
// - grpc：当前应用独占的内置 gRPC 监听。
// 返回：启动前冻结身份、停机先取消续报并一直持有原摘流义务的组件。
func (plan *NacosGRPCRegistrationPlan) component(grpc *serviceGRPC) Component {
	owner := &serviceNacosGRPCRegistration{
		nacosRegistrationOwner: nacosRegistrationOwner{
			options: plan.options,
			client:  plan.client,
			errors: nacosRegistrationErrors{
				invalid: ErrNacosGRPCRegistration,
				startup: ErrNacosGRPCRegistrationStartup,
				task:    ErrNacosGRPCRegistrationTask,
				residue: ErrNacosGRPCRegistrationResidual,
			},
		},
		grpc:    grpc,
		retired: make(chan struct{}),
	}
	grpc.nacosOwner = owner
	return Component{
		Name:          plan.options.Name,
		Dependencies:  []string{serviceGRPCName, plan.options.DiscoveryEligibilityOwner},
		Prepare:       owner.prepare,
		Start:         owner.start,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
		discoveryBinding: &discoveryRegistrationBinding{
			plan: plan.eligibility, name: plan.options.Registration, listener: serviceGRPCName, eligibility: plan.options.DiscoveryEligibilityOwner,
		},
	}
}

// stopBeforeTransport 业务作用：让原 Nacos 实例先摘流，再向已有客户端开始监听器排干。
// 参数说明: 无。
// 返回：监督器已启动时异步等待实际注销或子预算。启动未发生时可立即排干监听。
func (owner *serviceNacosGRPCRegistration) stopBeforeTransport() bool {
	live := owner.live.Load()
	if live == nil || !live.started.Load() {
		return false
	}
	owner.stop()
	owner.watchStop.Do(func() {
		ctx, cancel := context.WithTimeout(owner.grpc.application.shutdownContext(), owner.grpc.nacos.shutdownReserve())
		go func() {
			defer cancel()
			// 注册中心失联不能让监听长期保持开放，等待只消耗预检为摘流留出的时间。
			select {
			case <-owner.retired:
			case <-ctx.Done():
			}
			owner.grpc.stopTransport()
		}()
	})
	return true
}

// drain 业务作用：完成独占 Nacos 实例的原摘流动作，随后交还监听停机的顺序控制。
// 参数说明：
// - ctx：当前应用的绝对停机期限。
// 返回：原提供者清理结果。监听可开始排干，失败时应用仍保留原资源责任。
func (owner *serviceNacosGRPCRegistration) drain(ctx context.Context) error {
	defer owner.retireOnce.Do(func() {
		close(owner.retired)
	})
	return owner.nacosRegistrationOwner.drain(ctx)
}

// prepare 业务作用：准备实际监听之前，确认当前应用有权使用原声明的独立本地资格。
// 参数说明：
// - ctx：通过应用准备阶段的原期限。
// - scope：注册组件能借用的同应用依赖范围。
// 返回：本地资格冻结后成功，缺少原应用或拿到其它代的资源时拒绝。
func (owner *serviceNacosGRPCRegistration) prepare(ctx context.Context, scope *Scope) error {
	if !validResourceScope(scope) || scope.directory.application != owner.grpc.application ||
		!owner.app.CompareAndSwap(nil, owner.grpc.application) {
		return ErrNacosGRPCRegistration
	}
	return useDiscoveryRegistrationEligibility(ctx, scope, owner.options.DiscoveryEligibilityOwner, ErrNacosGRPCRegistration, func(source *DiscoveryEligibility) error {
		// 这里只交付原本地权威；真实端口会在启动屏障内冻结。
		owner.source = source
		return nil
	})
}

// start 业务作用：从已绑定套接字生成不可重定向的 Nacos 身份，在应用开闸前完成排他检查。
// 参数说明：
// - ctx：当前应用启动期限。
// 返回：冻结成功后进入原监督任务。未占有监听、存在身份冲突或无资格来源时拒绝。
func (owner *serviceNacosGRPCRegistration) start(ctx context.Context) error {
	node := owner.grpc.node.Load()
	endpoint, ok := node.BoundDiscoveryEndpoint()
	if !ok || owner.source == nil {
		return ErrNacosGRPCRegistration
	}
	options := owner.options
	endpoint.Address = discoveryAdvertisedAddress(endpoint.Address, options.AdvertiseIP, options.AdvertisePort)
	if endpoint.Authority == "" {
		endpoint.Authority = endpoint.Address.Addr().String()
	}
	metadata := endpoint.Metadata()
	maps.Copy(metadata, options.Metadata)
	// 预绑定只用于排他；首发与续报还必须在真正移交时检查同一监听仍接流。
	if err := owner.bindEndpoint(endpoint.Address, metadata, owner.source, node.AdmitDiscovery); err != nil {
		return err
	}
	return owner.nacosRegistrationOwner.start(ctx)
}
