package napp

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"time"

	"nasa/nagrpc"
)

const (
	serviceGRPCName          = "napp.grpc.listener"
	serviceGRPCTLSName       = "napp.grpc.tls-certificate"
	grpcHealthCheckPeriod    = time.Second
	grpcAcceptStallThreshold = time.Second
	grpcAcceptProbeTimeout   = 100 * time.Millisecond
	grpcShutdownTailBudget   = 2 * time.Second
)

var (
	ErrGRPCTLSCertificateExpired = errors.New("napp: gRPC TLS certificate expired")
	ErrGRPCShutdownBudget        = errors.New("napp: shutdown timeout is below the gRPC shutdown requirement")
)

type serviceGRPC struct {
	application  *Application
	plan         nagrpc.ServerPlan
	registry     *nagrpc.ServerRegistry
	registration *serviceGRPCRegistration
	nacos        *NacosGRPCRegistrationPlan
	nacosOwner   *serviceNacosGRPCRegistration
	usesTLS      bool
	readiness    ReadinessContributor
	certificate  ReadinessContributor
	node         atomic.Pointer[nagrpc.Server]
}

// sealServices 业务作用：从已关闭的启动登记窗口接收唯一冻结目录，使完整路由检查先于资源初始化及绑定。
// 参数说明: 无。
// 返回：成功后保留不可变监听计划；登记目录无效时禁止启动，已配固定计划时不产生额外动作。
func (h *serviceGRPC) sealServices() error {
	if h.registry == nil {
		return nil
	}
	plan, err := h.registry.Seal()
	h.registry = nil
	if err != nil {
		return err
	}
	h.plan = *plan
	return nil
}

// assemble 业务作用：把固定监听器及常驻监督任务纳入同一应用依赖图。
// 参数说明：
// - components：监听器消费的已声明资源和初始化屏障。
// - tasks：已声明的有限任务集合。
// - readiness：尚未交付应用的私有目录，已包含监听器固定条目。
// 返回：带有监听器和关键任务的独立声明；超出容量时拒绝，不绑定端口。
func (h *serviceGRPC) assemble(components []Component, tasks []ManagedTask, readiness *ReadinessRegistry) ([]Component, []ManagedTask, error) {
	taskCount, componentCount := 1, 1
	if h.registration != nil {
		taskCount++
	}
	if h.nacos != nil {
		componentCount++
	}
	if len(components) > 1024-componentCount || len(tasks) > MaxManagedTasks-taskCount {
		return nil, nil, ErrServicePlan
	}
	dependencies := make([]string, len(components))
	for index, item := range components {
		dependencies[index] = item.Name
	}
	h.readiness = ReadinessContributor{
		registry: readiness,
		index:    readiness.byName[serviceGRPCName],
	}
	if h.usesTLS {
		h.certificate = ReadinessContributor{
			registry: readiness,
			index:    readiness.byName[serviceGRPCTLSName],
		}
	}
	components = append(append([]Component(nil), components...), Component{
		Name:          serviceGRPCName,
		Dependencies:  dependencies,
		Prepare:       h.prepareGRPCMetrics,
		Start:         h.bind,
		StopAdmission: h.stopAdmission,
		Drain:         h.drain,
	})
	if h.nacos != nil {
		// 监听依赖原应用的初始化器，注册只在原监听绑定后解析端点，不能反向形成依赖。
		components = append(components, h.nacos.component(h))
	}
	tasks = append(append([]ManagedTask(nil), tasks...), ManagedTask{
		Name: serviceGRPCName,
		Role: CriticalTask,
		Run:  h.run,
	})
	if registry := h.registration; registry != nil {
		registry.readiness = ReadinessContributor{
			registry: readiness,
			index:    readiness.byName[serviceGRPCRegistrationName],
		}
		registry.readiness.markStartupOutput()
		tasks = append(tasks, ManagedTask{
			Name: serviceGRPCRegistrationName,
			Role: CriticalTask,
			Run:  registry.run,
		})
	}
	return components, tasks, nil
}

// bind 业务作用：在所有初始化走完后占有实际端口，公开只读观察且保留未激活状态。
// 参数说明：
// - ctx：本代启动的剩余预算。
// 返回：绑定成功时保存唯一监听器；绑定失败传播原原因，任务不会获得激活资格。
func (h *serviceGRPC) bind(ctx context.Context) error {
	node, err := h.plan.BindWithAdmission(ctx, h.application.admitReady)
	if err != nil {
		return err
	}
	if h.registration != nil {
		h.registration.startupDeadline, _ = ctx.Deadline()
	}
	// 先保有成功绑定的原监听器再交付观察；迟到启动仍可由收尾组件回收这个端口。
	h.node.Store(node)
	return nil
}

// run 业务作用：在应用许可后激活监听器，监督实际接流、资源停滞恢复和 TLS 证书资格。
// 参数说明：
// - ctx：受管任务组的生命期，取消时停止接收新调用。
// 返回：正常停止返回取消。监听器提前退出或证书到期时报告关键失败。实际传输由组件排干。
func (h *serviceGRPC) run(ctx context.Context) (err error) {
	node := h.node.Load()
	if node == nil {
		return nagrpc.ErrServerState
	}
	defer func() {
		// 监督退出时撤销应用依赖证据；原监听器继续持有已进入业务的调用直至真实排干。
		_ = h.readiness.Observe(DependencyNotReady, ReadinessUnavailable)
		if h.usesTLS && err != ErrGRPCTLSCertificateExpired {
			_ = h.certificate.Observe(DependencyNotReady, ReadinessUnavailable)
		}
	}()
	if err := node.Activate(ctx); err != nil {
		if ctx.Err() != nil || !h.application.gate.transportReady() {
			return context.Canceled
		}
		return err
	}
	if h.usesTLS {
		// 首份证书证据先于监听器就绪，避免连接准备完成后抢先使用未经复验的有效期。
		if err := h.observeTLSCertificate(node); err != nil {
			return err
		}
	}
	// 只有监听器实际进入接流才交付证据，尚在 TCP 预绑定期间的连接不能触发业务受理。
	if err := h.readiness.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	if h.registration != nil {
		// 实际监听就绪后才允许向外部提供者提交，不用端口预绑定代替接流事实。
		close(h.registration.listenerReady)
	}
	refresh := time.NewTicker(grpcHealthCheckPeriod)
	defer refresh.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-h.application.Stopping():
		case <-node.Stopping():
		case <-refresh.C:
			if h.usesTLS {
				if err := h.observeTLSCertificate(node); err != nil {
					return err
				}
			}
			if err := h.observeGRPCAccept(ctx, node); err != nil {
				return err
			}
			continue
		}
		break
	}
	if ctx.Err() != nil || !h.application.gate.transportReady() {
		h.stopAdmission()
		return context.Canceled
	}
	// 应用仍持有运行资格时失去监听器是关键退出；监督器先保护应用，组件再等待真正退出。
	return nagrpc.ErrServerServe
}

// observeGRPCAccept 业务作用：真实接流停滞时撤销应用就绪，持有原监听器直到恢复或正常停机。
// 参数说明：
// - ctx：当前应用监督任务的取消和期限。
// - node：当前应用实际拥有的监听器。
// 返回：仍运行时发布实际接流证据。暂时资源中断仅摘流，完全失去监听器资格由常驻监督确认。
func (h *serviceGRPC) observeGRPCAccept(ctx context.Context, node *nagrpc.Server) error {
	view, err := node.Snapshot()
	if err != nil {
		return err
	}
	if view.Phase != nagrpc.Running || ctx.Err() != nil || !h.application.gate.Ready() {
		// 同时发生停止时不能发布新的就绪或恢复探测，停机由原监督循环收尾。
		return nil
	}
	if view.AcceptStall < grpcAcceptStallThreshold {
		return h.readiness.Observe(DependencyReady, ReadinessHealthy)
	}
	// 先摘流以拒绝既有连接上的新业务，再发起只验证本地 Accept 的连接。仅原监听成功接入会归还就绪。
	if err := h.readiness.Observe(DependencyNotReady, ReadinessGRPCAcceptStalled); err != nil {
		return err
	}
	address := view.Address
	if address.Addr().IsUnspecified() {
		loopback := netip.IPv6Loopback()
		if address.Addr().Is4() {
			loopback = netip.AddrFrom4([4]byte{127, 0, 0, 1})
		}
		address = netip.AddrPortFrom(loopback, address.Port())
	}
	dialer := net.Dialer{Timeout: grpcAcceptProbeTimeout}
	if probe, err := dialer.DialContext(ctx, "tcp", address.String()); err == nil {
		_ = probe.Close()
	}
	return nil
}

// observeTLSCertificate 业务作用：根据新握手正在使用的证书发布就绪证据和不可越过的到期时刻。
// 参数说明：
// - node：当前应用独占的实际监听器。
// 返回：证书仍有效时发布就绪或降级。到期先关闭证书就绪门禁，再交付关键失败。
func (h *serviceGRPC) observeTLSCertificate(node *nagrpc.Server) error {
	view, err := node.Snapshot()
	if err != nil {
		return err
	}
	now := time.Now()
	remaining := view.TLSCertificateExpiry.Sub(now)
	if remaining <= 0 {
		// 既有连接不会重新握手，先撤销应用业务资格，再由监督器停止原监听器。
		_ = h.certificate.Observe(DependencyNotReady, ReadinessTLSCertificateExpired)
		return ErrGRPCTLSCertificateExpired
	}
	state, reason := DependencyReady, ReadinessHealthy
	if remaining <= view.TLSCertificateWarning {
		state, reason = DependencyDegraded, ReadinessTLSCertificateExpiring
	}
	// 把墙钟期限转换成单调截止点。即使监督任务迟到，准入仍会独立拒绝已经到期的证据。
	deadline := now.Add(min(remaining, 365*24*time.Hour))
	return h.certificate.observeReadiness(state, reason, deadline)
}

// stopAdmission 业务作用：结束监听器的新连接和 RPC 受理，保留已取得处理责任的调用。
// 参数说明: 无。
// 返回：触发实际排干并应用已经登记的全局期限；尚未绑定或已经停止时不产生额外动作。
func (h *serviceGRPC) stopAdmission() {
	if h.registration != nil && h.registration.stopBeforeTransport() {
		return
	}
	if h.nacosOwner != nil && h.nacosOwner.stopBeforeTransport() {
		return
	}
	h.stopTransport()
}

// stopTransport 业务作用：在摘流控制完成或其子预算耗尽后停止原 gRPC 传输。
// 参数说明: 无。
// 返回：撤销实际接流并应用已经固定的全局排干期限。
func (h *serviceGRPC) stopTransport() {
	if node := h.node.Load(); node != nil {
		// 首次应用停止已经固定共享截止时间，监听器只消费这段剩余预算。
		deadline, _ := h.application.shutdownContext().Deadline()
		_ = node.StopAdmissionBy(deadline)
	}
}

// drain 业务作用：在监听器、传输和 Handler 真实退出前禁止释放它们依赖的资源。
// 参数说明：
// - ctx：应用共享排干观察预算。
// 返回：原监听器确实退出时成功，即使关键退出原因已由任务报告；等待超时保留依赖。
func (h *serviceGRPC) drain(ctx context.Context) error {
	node := h.node.Load()
	if node == nil {
		return nil
	}
	err := node.Wait(ctx)
	state, _ := node.Snapshot()
	if state.Phase == nagrpc.Stopped {
		return nil
	}
	return err
}

// GRPCSnapshot 业务作用：让宿主观察固定监听器的地址、接流及排干状态，不交付接管权。
// 参数说明: 无。
// 返回：已绑定时返回独立快照和 true；未配置、尚未绑定或零值运行器返回 false。
func (r *ServiceRunner) GRPCSnapshot() (nagrpc.Snapshot, bool) {
	if r == nil || r.grpc == nil {
		return nagrpc.Snapshot{}, false
	}
	node := r.grpc.node.Load()
	if node == nil {
		return nagrpc.Snapshot{}, false
	}
	state, err := node.Snapshot()
	return state, err == nil
}

// GRPCDiscoveryEndpoint 业务作用：在读取当前发现端点时共同复验应用生命周期、就绪依赖和监听器所有权。
// 参数说明: 无。
// 返回：仍满足受理条件时返回端点快照和 true。真实网络登记由提供者按自身生命周期执行。
func (r *ServiceRunner) GRPCDiscoveryEndpoint() (nagrpc.DiscoveryEndpoint, bool) {
	if r == nil || r.grpc == nil {
		return nagrpc.DiscoveryEndpoint{}, false
	}
	node := r.grpc.node.Load()
	if node == nil {
		return nagrpc.DiscoveryEndpoint{}, false
	}
	var endpoint nagrpc.DiscoveryEndpoint
	var available bool
	// 读取与应用受理共用门禁，证据失效的实例不会为新一次登记提供端点。
	err := r.application.admitReady(func() error {
		endpoint, available = node.DiscoveryEndpoint()
		return nil
	})
	return endpoint, err == nil && available
}
