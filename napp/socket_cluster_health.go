package napp

import "time"

// registerSocketHealth 业务作用：在启动前为独占集群监听登记同代的应用健康贡献者。
// 参数说明：
// - app：原应用的就绪目录所有者。
// - scope：当前长连接组件的准备阶段。
// 返回：就绪贡献者登记成功或原目录冲突，初始状态保持 Unknown。
func registerSocketHealth(app *Application, scope *Scope) (ReadinessContributor, error) {
	contributors, err := registerComponentReadiness(app, scope, []ReadinessDependency{{
		Name: scope.name + ".listener",
		Policy: ReadinessPolicy{
			AffectsReady:      true,
			FailureThreshold:  1,
			RecoveryThreshold: 1,
			StaleAfter:        5 * time.Second,
		},
	}})
	if err != nil {
		return ReadinessContributor{}, err
	}
	// 集群广播循环随业务监听同时激活，其首次证据不能被用来阻塞框架启动期的注册探针。
	contributors[0].markStartupOutput()
	return contributors[0], nil
}

// monitorSocketHealth 业务作用：将运行中原集群监听的实际证据发布给应用，并保持探测和日志的真实责任。
// 参数说明：
// - app：唯一拥有监听和原来源的应用。
// - contribution：该监听在原应用内登记的健康权威。
// - healthy：采样原集群运行证据的入口。
// - failure：监督任务意外退出时由原应用记录的固定原因。
// 返回：原应用停止时结束；监督意外中止时撤销原应用准入。
func monitorSocketHealth(app *Application, contribution ReadinessContributor, healthy func() bool, failure error) {
	defer func() {
		_ = recover()
	}()
	defer func() {
		_ = recover()
		if app.gate.Ready() {
			// 没有监督后不能维持旧成功证据，由原应用撤销准入并继续负责收尾。
			app.Fail(failure)
		}
	}()
	defer func() {
		_ = contribution.Observe(DependencyNotReady, ReadinessUnavailable)
	}()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-app.Stopping():
			return
		case <-timer.C:
		}
		state, reason := DependencyDegraded, ReadinessDegraded
		if healthy() {
			state, reason = DependencyReady, ReadinessHealthy
		}
		if !app.gate.Ready() {
			// 停机与实际探测可能同时完成，不再交付迟到的成功观测。
			return
		}
		if err := contribution.Observe(state, reason); err != nil {
			return
		}
		timer.Reset(time.Second)
	}
}
