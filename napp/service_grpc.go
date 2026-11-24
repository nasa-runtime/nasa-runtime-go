package napp

import (
	"context"
	"sync/atomic"

	"nasa/nagrpc"
)

const serviceGRPCName = "napp.grpc.listener"

type serviceGRPC struct {
	application *Application
	plan        nagrpc.ServerPlan
	registry    *nagrpc.ServerRegistry
	readiness   ReadinessContributor
	node        atomic.Pointer[nagrpc.Server]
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
	if len(components) >= 1024 || len(tasks) >= MaxManagedTasks {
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
	components = append(append([]Component(nil), components...), Component{
		Name:          serviceGRPCName,
		Dependencies:  dependencies,
		Start:         h.bind,
		StopAdmission: h.stopAdmission,
		Drain:         h.drain,
	})
	tasks = append(append([]ManagedTask(nil), tasks...), ManagedTask{
		Name: serviceGRPCName,
		Role: CriticalTask,
		Run:  h.run,
	})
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
	// 先保有成功绑定的原监听器再交付观察；迟到启动仍可由收尾组件回收这个端口。
	h.node.Store(node)
	return nil
}

// run 业务作用：在应用许可后激活监听器，运行期失去原监听权时报告关键失败。
// 参数说明：
// - ctx：受管任务组的生命期，取消时停止接收新调用。
// 返回：正常停止返回取消，监听器提前丢失返回服务错误；实际传输由组件排干。
func (h *serviceGRPC) run(ctx context.Context) error {
	node := h.node.Load()
	if node == nil {
		return nagrpc.ErrServerState
	}
	defer func() {
		// 监督退出时撤销应用依赖证据；原监听器继续持有已进入业务的调用直至真实排干。
		_ = h.readiness.Observe(DependencyNotReady, ReadinessUnavailable)
	}()
	if err := node.Activate(ctx); err != nil {
		if ctx.Err() != nil || !h.application.gate.Ready() {
			return context.Canceled
		}
		return err
	}
	// 只有监听器实际进入接流才交付证据，尚在 TCP 预绑定期间的连接不能触发业务受理。
	if err := h.readiness.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-h.application.Stopping():
	case <-node.Stopping():
	}
	if ctx.Err() != nil || !h.application.gate.Ready() {
		h.stopAdmission()
		return context.Canceled
	}
	// 应用仍持有运行资格时失去监听器是关键退出；监督器先保护应用，组件再等待真正退出。
	return nagrpc.ErrServerServe
}

// stopAdmission 业务作用：结束监听器的新连接和 RPC 受理，保留已取得处理责任的调用。
// 参数说明: 无。
// 返回：触发实际排干并应用已经登记的全局期限；尚未绑定或已经停止时不产生额外动作。
func (h *serviceGRPC) stopAdmission() {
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
