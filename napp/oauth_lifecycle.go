package napp

import (
	"context"
	"time"

	oauth "nasa/nauth-oauth"
)

// stopping 业务作用：确认原应用已不可逆撤权，禁止描述在其它应用失败时跨域停止原owner。
// 参数说明: 无。
// 返回：只有原Gate已经关闭才true，不按组件名称或新应用重查权威。
func (o *oauthComponent) stopping() bool {
	application := o.application.Load()
	if application == nil {
		return false
	}
	application.gate.mu.RLock()
	stopping := application.gate.closed
	application.gate.mu.RUnlock()
	return stopping
}

// stop 业务作用：在原共享Gate保护后停止新验证和原有期域，再通知刷新来源停止，不执行IO。
// 参数说明: 无。
// 返回：短内存撤权完成；真实验证、TLS和日志仍由原责任域及Drain承担。
func (o *oauthComponent) stop() {
	if !o.stopping() {
		return
	}
	o.mu.Lock()
	if !o.stopped {
		o.stopped = true
		if o.active == 0 {
			close(o.idle)
		}
	}
	cancel := o.metadataCancel
	o.mu.Unlock()
	if verifier := o.verifier.Load(); verifier != nil {
		// 先撤原验证域的交付资格，静态结果也不能在资源或HTTP日志停顿后重新进入业务。
		verifier.StopAdmission()
	}
	if refresher := o.refresher.Load(); refresher != nil {
		refresher.StopAdmission()
	}
	if metadata := o.metadata.Load(); metadata != nil {
		metadata.StopAdmission()
	}
	if cancel != nil {
		cancel()
	}
}

// finishVerify 业务作用：在原验证完整退出后归还实际责任，停止后的最后验证发布idle。
// 参数说明: 无。
// 返回：不以调用方观察结束替代实际计算退出，不执行日志或关闭来源。
func (o *oauthComponent) finishVerify() {
	o.mu.Lock()
	o.active--
	if o.stopped && o.active == 0 {
		close(o.idle)
	}
	o.mu.Unlock()
}

// drain 业务作用：观察原验证、独占来源和监督任务真实退出，未知物理关闭时持续保留所有依赖。
// 参数说明：
// - ctx：原应用确定的共享停机预算，重新观察不续期。
// 返回：全部实际作用域已退出且原生关闭证明完整才nil；固定终态任务错误留在应用历史而不伪造仍有活跃责任。
func (o *oauthComponent) drain(ctx context.Context) error {
	if !o.stopping() {
		return nil
	}
	o.stop()
	select {
	case <-o.idle:
	default:
		select {
		case <-o.idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if metadata := o.metadata.Load(); metadata != nil {
		if err := metadata.Wait(ctx); err != nil {
			view, _ := metadata.Snapshot()
			// 超时不是退出证明；原生关闭未知时，发现阶段的部分准备同样必须保留全部依赖。
			if !view.Closed || view.NativeCloseFailed {
				return err
			}
			if !o.closeReported.Swap(true) {
				application := o.application.Load()
				application.observeFailureHistory(application.recordFailure(ErrOAuthComponentTask))
			}
		}
	}
	if refresher := o.refresher.Load(); refresher != nil {
		if err := refresher.Wait(ctx); err != nil {
			view, _ := refresher.Snapshot()
			// 终态错误不等于仍运行；但未实际完成或物理Close未知时，不能释放来源及它的依赖。
			if !view.Closed || view.Source.NativeCloseFailed {
				return err
			}
			if !o.closeReported.Swap(true) {
				// 原生作用域已实际结束才允许释放依赖，终态观测异常仍单独进入原应用有界失败历史。
				application := o.application.Load()
				application.observeFailureHistory(application.recordFailure(ErrOAuthComponentTask))
			}
		}
	}
	if o.monitorStarted.Load() {
		select {
		case <-o.monitorDone:
		default:
			select {
			case <-o.monitorDone:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

// observeReadiness 业务作用：只以原完整取得帧的绝对期限发布就绪，失败轮次和轮询不能独立续长资格。
// 参数说明：
// - view：原refresher的观察，其中Freshness自身是同帧证据。
// 返回：未配置贡献者时无动作；已配置项只采信原ExpiresAt，读取方独立拒绝到期证据。
func (o *oauthComponent) observeReadiness(view oauth.KeyRefresherSnapshot) error {
	if view.Stopping || view.Closed || view.Freshness.Stopped || view.Freshness.Generation == 0 {
		return ErrOAuthComponent
	}
	if o.options.Readiness.registry == nil {
		return nil
	}
	return o.options.Readiness.ObserveReadyUntil(view.Freshness.ExpiresAt)
}

// monitor 业务作用：监督原刷新owner的实际终态，并把原取得证据期限同步至预声明同应用就绪项。
// 参数说明：
// - generation：Prepare已发布到就绪项的原代次，避免任务开始前的新轮换被漏过。
// 返回：原应用停止时等待来源真实退出后结束；关键任务或观测异常先保护原应用，完整报告退出后才完成责任。
func (o *oauthComponent) monitor(generation uint64) {
	defer close(o.monitorDone)
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			o.fail()
		}
	}()
	refresher := o.refresher.Load()
	var ticks <-chan time.Time
	var ticker *time.Ticker
	if o.options.Readiness.registry != nil {
		interval := min(o.options.Refresh.RefreshInterval, time.Second)
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-refresher.Done():
			if !o.stopping() {
				return
			}
			applicationLogger.Info("OAuth component monitor drained", "operation", "oauth_monitor_drained", "owner_id", o.application.Load().id)
			normal = true
			return
		case <-ticks:
			if o.stopping() {
				continue
			}
			view, _ := refresher.Snapshot()
			if view.Freshness.Generation != generation {
				if err := o.observeReadiness(view); err != nil {
					return
				}
				generation = view.Freshness.Generation
			}
		}
	}
}

// fail 业务作用：把关键异常交回原应用持续关闭责任，报告panic或Goexit也不能遗失保护与收尾。
// 参数说明: 无。
// 返回：原Gate已不可逆关闭且停止尝试已登记；固定错误进入应用历史，不展开来源原始错误。
func (o *oauthComponent) fail() {
	application := o.application.Load()
	defer func() {
		_ = recover()
		application.beginStopReason(StopCriticalFailure, ErrOAuthComponentTask)
	}()
	application.Fail(ErrOAuthComponentTask)
}
