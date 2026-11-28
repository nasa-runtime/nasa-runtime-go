package kafka

import (
	"context"

	"nasa/nafka"
	"nasa/naws"
)

// StartDataOnly 业务作用：在宿主已有本地发送器时启动唯一 Kafka 数据消费组。
// 参数说明：
// - ctx：本次主题和分配等待范围，成功后消费由运行体管理。
// - sender：没有指定 sink 时使用的默认本地发送器。
// - sinks：按原文 sink_id 精确选择的本地发送器白名单，在装配期间保持稳定。
// - fence：节点来源代际判定，负责拒绝旧实例，须支持并发访问。
// 返回：实际数据组就绪后成功。已经运行时保留原装配；独立数据启动后不能再用 Bind 追加控制面。
func (r *Runtime) StartDataOnly(ctx context.Context, sender *naws.Sender, sinks map[string]*naws.Sender, fence SourceFence) error {
	if r == nil || r.source == nil || ctx == nil {
		return nafka.ErrConfig
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	if r.state == RuntimeRunning {
		r.mu.Unlock()
		return nil
	}
	if r.state != RuntimeCreated {
		r.mu.Unlock()
		return nafka.ErrClosed
	}
	route, err := r.localRoute(sender, sinks, fence)
	if err != nil {
		r.mu.Unlock()
		return err
	}
	// 原文只使用本次冻结的发送器和围栏。此后不能追加控制组或重新解释已有派发范围。
	r.dataRoute = route
	r.state = RuntimeStarting
	r.work.Add(1)
	r.mu.Unlock()
	defer r.work.Done()
	operation, cancel := r.startupContext(ctx)
	defer cancel()
	if err := r.start(operation, r.ctx, nil); err != nil {
		// 可能已经取得主题或组。失败须归还该运行体实际拥有的 Kafka 资源。
		r.stop(err)
		return err
	}
	return nil
}

// localRoute 业务作用：在管理写入和消费开始前冻结本地投递目标及来源权威。
// 参数说明：
// - sender：默认本地投递入口。
// - sinks：可显式选择的发送器集合。
// - fence：运行体采用的来源代际判断。
// 返回：仅处理本数据主题的路由，目标无效或缺少所需围栏时拒绝。
func (r *Runtime) localRoute(sender *naws.Sender, sinks map[string]*naws.Sender, fence SourceFence) (nafka.ConsumerRoute, error) {
	return NewLocalConsumerRoute(r.contract.Data.Name, r.policy, LocalDeliveryConfig{
		LocalNode:     r.config.LocalNode,
		DefaultSender: sender,
		Sinks:         sinks,
		Fence:         fence,
		MaxTargets:    r.config.MaxTargets,
		Overflow:      r.config.Overflow,
		Delivery:      r.config.Delivery,
	})
}

// startupContext 业务作用：让宿主取消与运行体关停共同约束一次资源准备。
// 参数说明：
// - ctx：宿主准备操作的时间范围。
// 返回：新准备范围及释放函数；成功后的原生任务继续遵守运行体自身生命周期。
func (r *Runtime) startupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	return operation, func() {
		stop()
		cancel()
	}
}
