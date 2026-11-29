package napp

import (
	"context"
	"errors"
	"slices"
	"time"

	"nasa/hystrix"
)

// HystrixInitializer 是本应用受管 Hystrix 的初始化所有者名称。
const HystrixInitializer = "hystrix"

const hystrixRuntimeResource = "runtime"

type applicationHystrix struct {
	app      *Application
	runtime  *hystrix.ManagedRuntime
	commands map[string]*hystrix.Command
	health   ReadinessContributor
}

// Initializer 业务作用：装配 Service 的固定隔离规则、命令及关键就绪观察。
// 参数说明: 无。
// 返回：原应用可直接启动的初始化器；缺少有效计划时拒绝。
func (p *HystrixPlan) Initializer() (Initializer, error) {
	return p.initializer(true)
}

// BatchInitializer 业务作用：为有限 Batch 建立同一受管命令能力，并在工作实际结束后退役。
// 参数说明: 无。
// 返回：一次性初始化器，周期运行时由本次 Batch 关闭，无长期应用健康任务。
func (p *HystrixPlan) BatchInitializer() (Initializer, error) {
	return p.initializer(false)
}

// initializer 业务作用：冻结可复用的启动声明，每次真实启动分别取得原全局命令权限。
// 参数说明：
// - service：是否为 Service 接管就绪证据与最终接流保护。
// 返回：固定准备责任。停用计划保持空，启用 Service 使用 Hosted 模式。
func (p *HystrixPlan) initializer(service bool) (Initializer, error) {
	if p == nil || p.commands == nil {
		return Initializer{}, ErrHystrixPlan
	}
	kind := OneShotInitializer
	if service && p.enabled {
		kind = HostedInitializer
	}
	options := p.options
	options.Isolation = slices.Clone(options.Isolation)
	commands := slices.Clone(p.commands)
	enabled := p.enabled
	return Initializer{
		Name: HystrixInitializer,
		Kind: kind,
		Initialize: func(ctx context.Context, scope *Scope) error {
			if !enabled {
				return nil
			}
			return startApplicationHystrix(ctx, scope, options, commands, service)
		},
	}, nil
}

// startApplicationHystrix 业务作用：准备本应用所有命令，并在发布前把全局代次的关闭责任交给原生命周期。
// 参数说明：
// - ctx：完成声明、真实安装和资源移交的共同期限。
// - scope：本次初始化器实际权限。
// - options：固定进程级规则和最大命令目录容量。
// - commands：启用的显式命令预算。
// - service：是否安装受监督就绪任务。
// 返回：全部命令和需要的健康保护已成功登记时为 nil；故障阻止应用接流。
func startApplicationHystrix(ctx context.Context, scope *Scope, options hystrix.ManagedRuntimeOptions,
	commands []hystrix.Options, service bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime, err := hystrix.StartManagedRuntime(options)
	if err != nil {
		return err
	}
	owner := &applicationHystrix{
		app:      scope.directory.application,
		runtime:  runtime,
		commands: make(map[string]*hystrix.Command, len(commands)),
	}
	// 先移交实际全局撤销责任，再登记命令和就绪；后序拒绝也必须释放本代完整目录。
	if err := RegisterInitializerCleanup(scope, "hystrix-runtime", owner.close); err != nil {
		_ = runtime.Close(context.Background())
		return err
	}
	for _, spec := range commands {
		if err := ctx.Err(); err != nil {
			// 准备期限失效后停止增加真实目录，同一清理责任回收已经登记的旧条目。
			return err
		}
		command, err := runtime.Command(spec)
		if err != nil {
			return err
		}
		owner.commands[spec.Name] = command
	}
	if service {
		if err := owner.prepareHealth(scope); err != nil {
			return err
		}
	}
	return RegisterInitializerResource(scope, hystrixRuntimeResource, owner)
}

// prepareHealth 业务作用：在启动与运行时共同维护 Hystrix 的关键就绪证据。
// 参数说明：
// - scope：获得 Hosted 阶段保护和任务登记权限的原作用域。
// 返回：初始证据、最终提交保护与持续观察全部登记成功时为 nil。
func (o *applicationHystrix) prepareHealth(scope *Scope) error {
	health, err := RegisterInitializerReadiness(scope, HystrixInitializer, ReadinessPolicy{
		AffectsReady:      true,
		FailureThreshold:  1,
		RecoveryThreshold: 1,
		StaleAfter:        5 * time.Second,
	})
	if err != nil {
		return err
	}
	o.health = health
	if err := health.Observe(DependencyReady, ReadinessHealthy); err != nil {
		return err
	}
	if err := stageStartupGuard(scope, o.guardActivation); err != nil {
		return err
	}
	return StageInitializerTask(scope, InitializerTask{
		Name: "hystrix.monitor",
		Role: CriticalTask,
		Factory: func(context.Context) (func(context.Context) error, error) {
			return o.monitor, nil
		},
	})
}

// guardActivation 业务作用：在同一代实际拥有命令权威时才允许原应用完成接流。
// 参数说明：
// - publish：其余关键保护或原应用内存提交的下一步。
// 返回：原发布结果。观察器已关闭或失权时撤销初始证据并阻止启动。
func (o *applicationHystrix) guardActivation(publish func() error) error {
	err := o.runtime.WithRunning(func() error {
		// 运行时门禁保护到全局内存开放，不能用早期登记作为迟到的接流证据。
		o.health.refreshReadinessEvidence(DependencyReady, ReadinessHealthy)
		return publish()
	})
	if errors.Is(err, hystrix.ErrManagedClosed) {
		o.health.refreshReadinessEvidence(DependencyNotReady, ReadinessUnavailable)
	}
	return err
}

// monitor 业务作用：持续复验原命令代次的运行状态，失败时使 Service 撤销接流。
// 参数说明：
// - ctx：原应用监督任务的停止范围。
// 返回：工整停机为 nil；代次意外退出或观测失效返回错误并进入关键任务故障。
func (o *applicationHystrix) monitor(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		if !o.runtime.IsRunning() {
			// 原运行观察权消失后立即撤销应用就绪，后台任务的失败随后触发共同停止。
			_ = o.health.Observe(DependencyNotReady, ReadinessUnavailable)
			return hystrix.ErrManagedObserver
		}
		if err := o.health.Observe(DependencyReady, ReadinessHealthy); err != nil {
			return err
		}
	}
}

// close 业务作用：在应用已撤销业务开放且初始化资源排干后，等待原 Hystrix 正文和观察实际退出。
// 参数说明：
// - ctx：本次应用原停机期限。
// 返回：退出完成时允许释放初始化依赖。观察失败保留进应用历史，仍在途时保持本代责任。
func (o *applicationHystrix) close(ctx context.Context) error {
	err := o.runtime.Close(ctx)
	if errors.Is(err, hystrix.ErrManagedObserver) && o.runtime.Snapshot().Closed {
		// 失败与真正退出分别裁决，原代已退役的历史错误不能挡住其它依赖释放。
		if !errors.Is(o.app.Snapshot().Err, err) {
			o.app.observeFailureHistory(o.app.recordFailure(err))
		}
		return nil
	}
	return err
}
