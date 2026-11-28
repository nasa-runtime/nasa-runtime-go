package napp

import (
	"errors"
	"time"
)

// ErrSocketKafkaHealth 表示应用运行期间已失去长连接 Kafka 健康监督任务。
var ErrSocketKafkaHealth = errors.New("napp: socket Kafka health monitor exited")

// registerHealth 业务作用：在组件启动前为独占监听绑定同代的 Kafka 健康贡献者。
// 参数说明：
// - app：原应用的就绪目录所有者。
// - scope：当前长连接组件的准备阶段。
// 返回：就绪贡献者登记成功或原目录冲突，初始状态保持 Unknown。
func (k *managedSocketKafka) registerHealth(app *Application, scope *Scope) error {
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
		return err
	}
	k.health = contributors[0]
	return nil
}

// monitorHealth 业务作用：将运行中的 Kafka 双平面证据发布给应用，并保持全部探测及日志的退出责任。
// 参数说明：
// - app：唯一拥有监听和原来源的应用。
// 返回：原应用停止时结束；监督意外中止时撤销原应用准入。
func (k *managedSocketKafka) monitorHealth(app *Application) {
	defer func() {
		_ = recover()
	}()
	defer func() {
		_ = recover()
		if app.gate.Ready() {
			// 没有监督后不能维持旧成功证据，由原应用撤销准入并继续负责收尾。
			app.Fail(ErrSocketKafkaHealth)
		}
	}()
	defer func() {
		_ = k.health.Observe(DependencyNotReady, ReadinessUnavailable)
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
		if k.runtime.Healthy() {
			state, reason = DependencyReady, ReadinessHealthy
		}
		if !app.gate.Ready() {
			// 停机与实际探测可能同时完成，不再交付迟到的成功观测。
			return
		}
		if err := k.health.Observe(state, reason); err != nil {
			return
		}
		timer.Reset(time.Second)
	}
}
