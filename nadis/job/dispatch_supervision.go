package job

import (
	"errors"
	"time"
)

var errDispatchSupervisionPaused = errors.New("nadis/job: dispatch supervision temporarily paused")

// NewSupervisedDispatchLoop 业务作用：将普通新读取绑定到同节点的订阅恢复监督，临时暂停期间保留旧业务和消费owner。
// 参数说明：
// - supervisor：同私有完整Registry的恢复监督器，仍由宿主运行和管理借用订阅。
// - workers：沿原DispatchLoop固定worker及总容量边界。
// 返回：未启动的单生命期循环；空监督、外来owner或非恢复监督拒绝。构造不登记、订阅、访问Redis或改变其它消费入口。
func (c *DispatchConsumer) NewSupervisedDispatchLoop(supervisor *FanoutHeartbeatSupervisor, workers int) (*DispatchLoop, error) {
	if c == nil || c.state == nil {
		return nil, ErrDispatchConsumer
	}
	if supervisor == nil || supervisor.state == nil || !supervisor.state.recoverable || supervisor.state.registry != c.state.catalog.registry {
		return nil, ErrDispatchLoop
	}
	loop, err := c.NewDispatchLoop(workers)
	if err != nil {
		return nil, err
	}
	loop.state.heartbeat = supervisor.state
	return loop, nil
}

// supervisedDispatchPhase 业务作用：把原共享监督的连续确认映射为普通可读取、暂等或永久排干，不采用候选会话。
// 参数说明：
// - registry：本次普通消费冻结的完整登记owner。
// - heartbeat：纯构造时已验证同owner的恢复监督。
// 返回：原节点剩余窗口和封闭阶段；未知、失权或监督未运行统一拒绝，不进行网络调用。
func supervisedDispatchPhase(registry *executorRegistryState, heartbeat *heartbeatLoopState) (dispatchNodePhase, time.Duration, error) {
	phase, remaining, _, err := supervisedConsumerPhase(registry, heartbeat)
	if err != nil {
		return 0, remaining, ErrHandlerAuthority
	}
	switch phase {
	case fanoutSignalReady:
		return dispatchNodeReady, remaining, nil
	case fanoutSignalPaused:
		return dispatchNodeWaiting, remaining, nil
	case fanoutSignalDraining:
		return dispatchNodeDraining, remaining, nil
	default:
		return 0, remaining, ErrHandlerAuthority
	}
}

// supervisedDispatchReadAuthority 业务作用：为尚未发送的单次读取区分确定暂停与真正失权，防止后来恢复改变本次拒绝含义。
// 参数说明：
// - registry：原消费计划的完整Registry。
// - heartbeat：本次受管读取冻结的同owner监督器。
// 返回：只有当前Ready授予读取；临时暂停交付私有等候分类，永久排干或失权拒绝，不创建任何消息责任。
func supervisedDispatchReadAuthority(registry *executorRegistryState, heartbeat *heartbeatLoopState) error {
	phase, _, err := supervisedDispatchPhase(registry, heartbeat)
	if err != nil || phase == dispatchNodeDraining {
		return ErrHandlerAuthority
	}
	if phase == dispatchNodeWaiting {
		return errDispatchSupervisionPaused
	}
	return nil
}
