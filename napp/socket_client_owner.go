package napp

import (
	"context"
	"sync"
	"time"
	"unicode/utf8"

	"nasa/naws"
	proto "nasa/naws-proto"
)

type socketClientsOwner struct {
	app     *Application
	config  *ConfigSnapshot
	plans   []socketClientPlan
	entries []socketClientEntry
	stopped chan struct{}
	sends   sync.WaitGroup
}

type socketClientEntry struct {
	client   *naws.Client
	health   ReadinessContributor
	critical bool
}

// prepare 业务作用：在同一应用代次准备所有命名会话、证据与资源，并保证部分首连能够完整回收。
// 参数说明：
// - ctx：原启动期限，所有连接共用此上层范围。
// - scope：本次 Hosted 初始化的真实资源和任务权限。
// 返回：全部实际首连及登记完成后成功；任一失败阻止应用开放。
func (o *socketClientsOwner) prepare(ctx context.Context, scope *Scope) error {
	if len(o.plans) == 0 {
		return nil
	}
	o.app = scope.directory.application
	if err := o.prepareClients(ctx); err != nil {
		return err
	}
	// 首次拨号以前交付整组关闭责任，任何后续鉴权、阶段或日志失败都可回收已经活动的会话。
	if err := RegisterInitializerCleanup(scope, "outbound-sockets", o.drain); err != nil {
		return err
	}
	o.watchStop()
	for index := range o.entries {
		if err := o.authenticate(ctx, scope, index); err != nil {
			return err
		}
	}
	return StageInitializerTask(scope, InitializerTask{
		Name: "ws-clients.monitor." + scope.initializer.initializerName,
		Role: CriticalTask,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return o.monitor, nil
		},
	})
}

// prepareClients 业务作用：先确定整组会话和凭据材料，再允许任何真实拨号。
// 参数说明：
// - ctx：所有固定凭据准备共用的取消与期限。
// 返回：完整的未启动连接一起交给当前 owner；任何材料失败时不保留部分连接责任。
func (o *socketClientsOwner) prepareClients(ctx context.Context) error {
	entries := make([]socketClientEntry, len(o.plans))
	for index, plan := range o.plans {
		client, err := o.buildClient(ctx, plan)
		if err != nil {
			return err
		}
		entries[index] = socketClientEntry{
			client:   client,
			critical: plan.spec.Critical,
		}
	}
	o.entries = entries
	return nil
}

// watchStop 业务作用：在首连开始前建立独立的物理撤权责任，避免活动借用或慢日志挡住关停控制。
// 参数说明: 无。
// 返回：原应用停止通知已交付后台 owner；退出由同一初始化器或有限资源继续等待。
func (o *socketClientsOwner) watchStop() {
	o.stopped = make(chan struct{})
	go o.stopOnApplicationRequest()
}

// buildClient 业务作用：固定本代真实连接配置和事件权限，避免在重连中读取变化的配置或回调目录。
// 参数说明：
// - ctx：原凭据读取与启动范围。
// - plan：已经冻结的命名会话配置与处理器。
// 返回：未拨号的实际客户端；材料缺失、错代、不合法或启动取消时拒绝。
func (o *socketClientsOwner) buildClient(ctx context.Context, plan socketClientPlan) (*naws.Client, error) {
	spec := plan.spec
	builder := naws.NewClientBuilder(spec.Address).
		Endpoint(spec.Endpoint).
		DeviceID(spec.DeviceID).
		Version(spec.Version).
		ConnectTimeout(spec.ConnectTimeout).
		AutoReconnect(spec.AutoReconnect).
		ReconnectBackoff(spec.ReconnectMin, spec.ReconnectMax).
		Capacity(spec.QueueCapacity, spec.MaxFrameBytes)
	if plan.secretID != "" {
		material, found, err := o.config.CopySecret(ctx, plan.secretID)
		defer clear(material)
		if canceled := ctx.Err(); canceled != nil {
			return nil, canceled
		}
		// 明确要求认证材料的连接不能因材料故障变成匿名；临时副本的正文不进入错误或日志。
		if err != nil || !found || len(material) > maxSocketClientToken || !utf8.Valid(material) {
			return nil, ErrSocketClientSecret
		}
		builder.Token(string(material))
	}
	client := builder.Build()
	for event, handler := range plan.handlers {
		client.OnEvent(event, func(message *proto.Message) {
			// 与停止请求共同裁决最后一次业务接管，已受理回调继续由原网络任务持有。
			if o.app.gate.Admit(func() error {
				return nil
			}) == nil {
				handler(message)
			}
		})
	}
	return client, nil
}

// authenticate 业务作用：确认指定连接的首次真实认证，并发布原会话专有的证据和受限资源。
// 参数说明：
// - ctx：共享启动范围。
// - scope：本初始化器的登记范围。
// - index：冻结计划中的唯一位置，用于对应实际客户端和健康状态。
// 返回：完成首连与登记时成功，网络失败折叠为固定类别，未开放业务收发。
func (o *socketClientsOwner) authenticate(ctx context.Context, scope *Scope, index int) error {
	plan, entry := o.plans[index], &o.entries[index]
	if err := o.connect(ctx, entry.client); err != nil {
		return err
	}
	health, err := registerInitializerReadiness(scope, "ws-client:"+plan.name, true, ReadinessPolicy{
		AffectsReady:      entry.critical,
		FailureThreshold:  1,
		RecoveryThreshold: 1,
		StaleAfter:        5 * time.Second,
	})
	if err != nil {
		return err
	}
	entry.health = health
	if err := health.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	if err := stageStartupGuard(scope, entry.guardActivation); err != nil {
		return err
	}
	return RegisterInitializerResource(scope, plan.name, ManagedSocketClient{
		client: entry.client,
		owner:  o,
	})
}

// connect 业务作用：以原应用的接流通知完成实际拨号及认证，并保留统一的私密错误边界。
// 参数说明：
// - ctx：首次握手的宿主预算和取消。
// - client：本组在拨号前持有独占关闭权的确切客户端。
// 返回：完整认证、原取消或固定握手错误；对端明细不进入宿主错误。
func (o *socketClientsOwner) connect(ctx context.Context, client *naws.Client) error {
	if _, err := client.ConnectOnActivation(ctx, o.app.gate.Activation()); err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return canceled
		}
		select {
		case <-o.app.Stopping():
			// 停止通知可先于启动 context 的取消到达，原套接字被主动打断仍属于取消。
			return context.Canceled
		default:
			return ErrSocketClientAuthentication
		}
	}
	return nil
}

// guardActivation 业务作用：在最终接流时复验当前会话，确保关键连接在共享门禁提交前仍持有认证权。
// 参数说明：
// - publish：固定顺序中的下一段连接保护或最终门禁提交。
// 返回：关键连接失权时撤销启动；可选连接失权时贡献降级。
func (e *socketClientEntry) guardActivation(publish func() error) error {
	if !e.critical {
		state, reason := socketClientHealth(e.client.Observation(), false)
		e.refreshStartupHealth(state, reason)
		return publish()
	}
	err := e.client.WithAuthenticatedConnection(func() error {
		e.refreshStartupHealth(DependencyReady, ReadinessHealthy)
		return publish()
	})
	if err == naws.ErrClientDisconnected {
		// 旧认证材料不能让已经失去收发资格的关键连接为本代应用开放业务。
		e.refreshStartupHealth(DependencyNotReady, ReadinessUnavailable)
		return ErrSocketClientReadiness
	}
	return err
}

// refreshStartupHealth 业务作用：把准备阶段的证据刷新到当前接流裁决时刻，避免把久未采样的状态当作当前认证。
// 参数说明：
// - state：由本次连接保护或可选连接观察得出的当前状态。
// - reason：对应的有限原因。
// 返回：无返回值。仅更新本项内存，不在关键连接锁内执行日志。
func (e *socketClientEntry) refreshStartupHealth(state DependencyState, reason ReadinessReason) {
	registry := e.health.registry
	registry.mu.Lock()
	registry.entries[e.health.index].advanceReadiness(state, reason, time.Now())
	registry.mu.Unlock()
}

// monitor 业务作用：在应用开放后连续观察实际连接，区分可重连的失联与关键所有者永久退出。
// 参数说明：
// - ctx：同代监督任务的停止范围。
// 返回：停止时正常退出；关键所有者异常退出或健康证据登记失败时交给应用保护。
func (o *socketClientsOwner) monitor(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-o.app.Stopping():
			return nil
		default:
		}
		for _, entry := range o.entries {
			observation := entry.client.Observation()
			state, reason := socketClientHealth(observation, entry.critical)
			if err := entry.health.Observe(state, reason); err != nil {
				return err
			}
			if entry.critical && !observation.Running {
				// 永久离场的关键所有者无法再推进恢复，应保护整个应用。
				select {
				case <-o.app.Stopping():
					return nil
				default:
					return ErrSocketClientExited
				}
			}
		}
		select {
		case <-ticker.C:
		case <-o.app.Stopping():
			return nil
		case <-ctx.Done():
			return nil
		}
	}
	return nil
}

// socketClientHealth 业务作用：将实际认证证据转换为关键或可选连接的固定就绪语义。
// 参数说明：
// - observation：原客户端同一时刻的本地观察。
// - critical：失去此连接是否阻断应用就绪。
// 返回：当前依赖状态和通用原因，不包含对端地址、会话或认证信息。
func socketClientHealth(observation naws.ClientObservation, critical bool) (DependencyState, ReadinessReason) {
	if observation.Connected && observation.Running {
		return DependencyReady, ReadinessHealthy
	}
	if critical {
		return DependencyNotReady, ReadinessUnavailable
	}
	return DependencyDegraded, ReadinessDegraded
}

// stopOnApplicationRequest 业务作用：在宿主撤销业务资格后立即停止所有物理连接和重连，独立于晚到的资源借用退出。
// 参数说明: 无。
// 返回：全部关闭请求实际发出后退出；连接正文的排干由原清理阶段继续持有。
func (o *socketClientsOwner) stopOnApplicationRequest() {
	defer close(o.stopped)
	<-o.app.Stopping()
	// 全局准入已经撤销，关闭原套接字不会阻断合法的新业务。
	o.requestClientStop()
}

// requestClientStop 业务作用：先停止全部客户端，再允许等待任一会话的退出，避免其它会话继续发起重连。
// 参数说明: 无。
// 返回：关闭请求已经发出，可在启动与关停交界后重复调用。
func (o *socketClientsOwner) requestClientStop() {
	for _, entry := range o.entries {
		entry.client.Close()
	}
}

// drain 业务作用：持续持有当前初始化器的关闭责任，等待实际套接字、处理器和已借用的发送归还。
// 参数说明: 无。
// 返回：所有物理和业务任务真正退出后成功；外层观察期限不代表可以释放原依赖。
func (o *socketClientsOwner) drain(context.Context) error {
	if o.stopped != nil {
		<-o.stopped
	}
	// 此时启动栈已经结束，复验原关闭请求足以覆盖与启动取消同时进入的最后一次认证。
	o.requestClientStop()
	for i := len(o.entries) - 1; i >= 0; i-- {
		o.entries[i].client.WaitClosed()
	}
	o.sends.Wait()
	return nil
}
