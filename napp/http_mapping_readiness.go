package napp

import (
	"context"
	"sync/atomic"
	"time"
)

const httpMappingReadinessInterval = 5 * time.Second

type authorizationMappingMonitor struct {
	contributor ReadinessContributor
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	started     atomic.Bool
}

// prepareMappingMonitor 登记此授权目录独立拥有的原就绪证据。
//
// 业务作用：初次覆盖和安全来源已经确认，启动资格可读取同一目录；运行检查独立于探针 HTTP 客户端。
// 参数说明:
//   - scope：原授权 owner 尚未结束准备的资源作用域。
//
// 返回：本地证据和停机责任成功登记时为 nil；无法登记时不交付 HTTP 入口。
func (o *authorizationComponent) prepareMappingMonitor(scope *Scope) error {
	contributors, err := registerComponentReadiness(o.app.Load(), scope, []ReadinessDependency{{
		Name: o.options.Name + ":mapping-runtime",
		Policy: ReadinessPolicy{
			AffectsReady:      o.governance.mappingCritical,
			FailureThreshold:  1,
			RecoveryThreshold: 1,
		},
	}})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	monitor := &authorizationMappingMonitor{
		contributor: contributors[0],
		ctx:         ctx,
		cancel:      cancel,
		done:        make(chan struct{}),
	}
	o.mapping.Store(monitor)
	// 运行期只刷新已确认的原目录；初始证据与后续接流使用同一授权边界。
	return monitor.contributor.Observe(DependencyReady, ReadinessHealthy)
}

// startMappingMonitor 启动归当前授权 owner 管理的周期复验。
//
// 业务作用：在应用总体开放前不触及运行期外部证明；停止时可观察真实回调退出。
// 参数说明:
//   - ctx：启动动作提交之前的原应用期限。
//
// 返回：启动责任已登记时为 nil；取消的启动不创建后台探测。
func (o *authorizationComponent) startMappingMonitor(ctx context.Context) error {
	monitor := o.mapping.Load()
	if monitor == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if monitor.started.CompareAndSwap(false, true) {
		go o.runMappingMonitor(monitor)
	}
	return nil
}

// runMappingMonitor 串行刷新原目录的路由和安全证明。
//
// 业务作用：单次探测实际退出后才允许开始下一轮；失败降低就绪而不替换已发布的授权目录。
// 参数说明:
//   - monitor：本组件唯一的探测、证据和停止权威。
//
// 返回：原取消或异常结束后发布终止证据并归还真实工作责任。
func (o *authorizationComponent) runMappingMonitor(monitor *authorizationMappingMonitor) {
	defer close(monitor.done)
	defer func() {
		_ = recover()
		// 即使提供方异常退出，当前证据也不能继续证明路由可用。
		monitor.contributor.refreshReadinessEvidence(DependencyNotReady, ReadinessUnavailable)
	}()
	select {
	case <-o.gate.Load().Activation():
	case <-monitor.ctx.Done():
		return
	}
	timer := time.NewTimer(httpMappingReadinessInterval)
	defer timer.Stop()
	for {
		select {
		case <-monitor.ctx.Done():
			return
		case <-timer.C:
		}
		// 只有共享应用仍持有接流权时才登记本轮实际复验，停止后的定时通知不能调用旧依赖。
		if err := o.gate.Load().Admit(monitor.ctx.Err); err != nil {
			return
		}
		healthy := o.mappingReady(monitor.ctx)
		if monitor.ctx.Err() != nil {
			// 晚到结果没有权威续写已停止的目录。
			return
		}
		if healthy {
			_ = monitor.contributor.Observe(DependencyReady, ReadinessHealthy)
		} else {
			state := DependencyDegraded
			if o.governance.mappingCritical {
				state = DependencyNotReady
			}
			// 关键就绪只改变编排观察，已经审核的路由及进行中的请求继续使用原事实。
			_ = monitor.contributor.Observe(state, ReadinessRouteAuditFailed)
		}
		timer.Reset(httpMappingReadinessInterval)
	}
}

// mappingReady 复验已经安装的覆盖、当前可用密钥及原重放后端。
//
// 业务作用：只使用同一原 owner 的只读证据，探测失败既不增加业务重放记录也不改写目录。
// 参数说明:
//   - ctx：原监控取消权，重放调用使用其独立有限期限。
//
// 返回：全部证据依然有效时为 true；任何异常或证据缺失一律为 false。
func (o *authorizationComponent) mappingReady(ctx context.Context) (ready bool) {
	defer func() {
		if recover() != nil {
			ready = false
		}
	}()
	snapshot, err := o.options.Policies.Snapshot()
	if err != nil {
		return false
	}
	if _, installed := snapshot.Coverage(); !installed {
		return false
	}
	if !o.mappingKeysReady() {
		return false
	}
	runtime := o.options.ModernCrypto
	if runtime == nil {
		return true
	}
	if ctx.Err() != nil || runtime.Readiness(ctx) != nil {
		return false
	}
	// 远端检查可以跨过密钥轮换，再次读取可用性后才更新当前就绪证据。
	return o.mappingKeysReady()
}

// mappingKeysReady 读取冻结目录中实际声明的密码权威。
//
// 业务作用：任何仍由目录承诺服务的密码端点缺少活动密钥时，不能以其它协议的成功探测证明整个目录可用。
// 参数说明: 无。
// 返回：所有已配置运行时均能读取可用的原密钥时为 true。
func (o *authorizationComponent) mappingKeysReady() bool {
	for index := range o.options.Routes {
		route := &o.options.Routes[index]
		if route.LegacyAES != nil && route.LegacyAES.Runtime.CheckActiveKey() != nil {
			return false
		}
		if route.LegacyRSA != nil && route.LegacyRSA.Runtime.CheckActiveKey() != nil {
			return false
		}
	}
	runtime := o.options.ModernCrypto
	return runtime == nil || runtime.CheckActiveRouteKeys(o.cryptoRoutes) == nil
}
