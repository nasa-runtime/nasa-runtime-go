package napp

import (
	"context"
	"sync/atomic"
)

type batchSocketClients struct {
	plans  []socketClientPlan
	config *ConfigSnapshot
	owner  atomic.Pointer[socketClientsOwner]
}

// NewSocketClientsBatchResource 业务作用：准备可供一次有限 Batch 发送和观察的命名出站连接。
// 参数说明：
// - options：连接、同代凭据快照、资源名称和直接依赖；Batch 不接受 EventHandlers。
// 返回：未访问网络的独立资源；非法定义或持久回调拒绝，每次构造供一个 Batch 使用。
func NewSocketClientsBatchResource(options SocketClientsOptions) (BatchResource, error) {
	if len(options.EventHandlers) != 0 {
		return BatchResource{}, ErrInitializerMode
	}
	plans, err := freezeSocketClientPlans(options.Clients, true)
	if err != nil {
		return BatchResource{}, err
	}
	return newSocketClientsBatchResource(options.Name, options.Requires, options.Config, plans)
}

// BatchResource 业务作用：把 YAML 快照中的启用连接接入有限 Batch，不安装 Service 的健康或事件处理器。
// 参数说明：
// - name：资源组件名称，空值使用 ws-clients。
// - dependencies：其它显式 Batch 资源的名称。
// 返回：未访问网络的独立资源；同一配置计划可为多个 Batch 各自创建资源。
func (p *SocketClientsPlan) BatchResource(name string, dependencies []string) (BatchResource, error) {
	if p == nil || p.snapshot == nil {
		return BatchResource{}, ErrSocketClientPlan
	}
	return newSocketClientsBatchResource(name, dependencies, p.snapshot, p.clients)
}

// newSocketClientsBatchResource 业务作用：将同一连接计划适配到普通 Batch 资源目录及其真实排干阶段。
// 参数说明：
// - name：可由正文声明和查找的资源 owner 名称。
// - dependencies：全部实际直接依赖。
// - config：原计划可读取其认证材料的固定配置。
// - plans：已经校验的无回调连接。
// 返回：每次调用创建独立的资源声明；不占用端口或启动任务。
func newSocketClientsBatchResource(name string, dependencies []string, config *ConfigSnapshot, plans []socketClientPlan) (BatchResource, error) {
	if name == "" {
		name = "ws-clients"
	}
	if !validResourceName(name) || name == batchWorkComponent {
		return BatchResource{}, ErrSocketClientPlan
	}
	if config != nil {
		// 固定原材料代次，外部修改公开配置变量不能切换当前批处理凭据。
		frozen := *config
		config = &frozen
	}
	clients := &batchSocketClients{
		plans:  plans,
		config: config,
	}
	return BatchResource{
		Name:         name,
		Dependencies: append([]string(nil), dependencies...),
		Prepare:      clients.prepare,
		Drain:        clients.drain,
	}, nil
}

// prepare 业务作用：在 Batch 正文之前完成所有实际首连，将每条原连接作为独立命名资源发布。
// 参数说明：
// - ctx：所属 Batch 的共同启动预算。
// - scope：当前资源 owner 的原目录权限。
// 返回：所有首连成功才继续执行正文；部分准备仍由原资源等待真实退出。
func (b *batchSocketClients) prepare(ctx context.Context, scope *Scope) error {
	if len(b.plans) == 0 {
		return nil
	}
	owner := &socketClientsOwner{
		app:    scope.directory.application,
		config: b.config,
		plans:  b.plans,
	}
	// 同一个资源声明只把物理连接所有权授予一个应用，错误的复用不能停止原运行。
	if !b.owner.CompareAndSwap(nil, owner) {
		return ErrResourceRegistrationClosed
	}
	if err := owner.prepareClients(ctx); err != nil {
		return err
	}
	owner.watchStop()
	for index, plan := range b.plans {
		client := owner.entries[index].client
		if err := owner.connect(ctx, client); err != nil {
			return err
		}
		if err := Provide(scope, plan.name, ManagedSocketClient{
			client: client,
			owner:  owner,
		}); err != nil {
			return err
		}
	}
	return nil
}

// drain 业务作用：只等待原批处理 owner 的实际连接与发送归还，不借清理路径关闭另一个 Batch 的现行资源。
// 参数说明：
// - ctx：本次组件接到的同代排干范围。
// 返回：原资源真实退出后成功；没有取得原资源的应用无需排干。
func (b *batchSocketClients) drain(ctx context.Context) error {
	owner := b.owner.Load()
	if owner == nil {
		return nil
	}
	select {
	case <-owner.app.Stopping():
	default:
		return nil
	}
	// 只有原应用已登记的停机范围可以推进该组的物理收尾，复用失败的 Batch 不取得它。
	if owner.app.shutdownContext() != ctx {
		return nil
	}
	return owner.drain(ctx)
}
