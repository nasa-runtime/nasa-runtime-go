package napp

import "time"

// LifecycleOutcome描述最近一次阶段正文的结局；日志是否真正结束由Running和ObservationFailed单独表达。
type LifecycleOutcome string

const (
	LifecyclePending     LifecycleOutcome = "pending"
	LifecycleSucceeded   LifecycleOutcome = "succeeded"
	LifecycleFailed      LifecycleOutcome = "failed"
	LifecycleInterrupted LifecycleOutcome = "interrupted"
)

// LifecyclePhaseState仅保留最近一次尝试与饱和累计次数，不保存错误正文或无限阶段历史。
type LifecyclePhaseState struct {
	Stage              string
	Attempts           uint64
	Running            bool
	Outcome            LifecycleOutcome
	StartedAt          time.Time
	CallbackFinishedAt time.Time
	FinishedAt         time.Time
	ObservationFailed  bool
}

// ComponentLifecycleState按冻结计划关联组件和五个固定阶段，阶段顺序为准备、启动、停止准入、排干、关闭。
type ComponentLifecycleState struct {
	ComponentID uint64
	Name        string
	Phases      [5]LifecyclePhaseState
}

// LifecycleSnapshot提供本应用有界阶段副本，跨组件观察不构成整个应用的同一时刻事务。
type LifecycleSnapshot struct {
	OwnerID    uint64
	Components []ComponentLifecycleState
}

// Lifecycle 业务作用：定位真实执行、同步输出和重试责任，不以回调返回或等待超时代替资源退出。
// 参数说明: 无。
// 返回：按冻结准备顺序排列的独立副本，最多1024组件、每组件五阶段；零值或nil应用返回空，不执行I/O。
func (a *Application) Lifecycle() LifecycleSnapshot {
	if a == nil || a.gate == nil {
		return LifecycleSnapshot{}
	}
	result := LifecycleSnapshot{
		OwnerID:    a.id,
		Components: make([]ComponentLifecycleState, len(a.plan)),
	}
	for index, component := range a.plan {
		state := &result.Components[index]
		state.ComponentID = uint64(index + 1)
		state.Name = component.Name
		for stage := range state.Phases {
			observation := &a.observations[index].phases[stage]
			observation.mu.Lock()
			state.Phases[stage] = observation.state
			observation.mu.Unlock()
			state.Phases[stage].Stage = lifecycleStage(stage).String()
			if state.Phases[stage].Attempts == 0 {
				state.Phases[stage].Outcome = LifecyclePending
			}
		}
	}
	return result
}

// Lifecycle 业务作用：让Service宿主观察原应用的实际阶段责任，不交付额外启动或关闭权。
// 参数说明: 无。
// 返回：原应用的独立阶段快照；零值或nil运行器返回空。
func (r *ServiceRunner) Lifecycle() LifecycleSnapshot {
	if r == nil {
		return LifecycleSnapshot{}
	}
	return r.application.Lifecycle()
}

// Lifecycle 业务作用：让Batch宿主区分资源阶段与有限正文阶段的真实完成，便于独立观察收尾。
// 参数说明: 无。
// 返回：包括内部有限工作组件的独立阶段快照；零值或nilBatch返回空。
func (b *Batch) Lifecycle() LifecycleSnapshot {
	if b == nil {
		return LifecycleSnapshot{}
	}
	return b.application.Lifecycle()
}

// begin 业务作用：在进入回调前发布一次阶段责任，重试仅覆盖最近尝试而累计次数不回绕。
// 参数说明: 无。
// 返回：阶段进入Running，既有完成时间和观察异常清空，不持锁执行回调或日志。
func (o *phaseObservation) begin() {
	o.mu.Lock()
	defer o.mu.Unlock()
	attempts := o.state.Attempts
	if attempts != ^uint64(0) {
		attempts++
	}
	o.state = LifecyclePhaseState{
		Attempts:  attempts,
		Running:   true,
		Outcome:   LifecyclePending,
		StartedAt: time.Now(),
	}
}

// callbackReturned 业务作用：在任何阶段结果输出之前保存真实正文结局，输出阻塞时仍能观察执行与等待的区别。
// 参数说明：
// - failed：回调是否已经返回非nil结果，不检查或保存原始错误。
// 返回：保存正文返回时刻与结局，Running保持到实际结果观察结束。
func (o *phaseObservation) callbackReturned(failed bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.state.CallbackFinishedAt = time.Now()
	o.state.Outcome = LifecycleSucceeded
	if failed {
		o.state.Outcome = LifecycleFailed
	}
}

// finish 业务作用：真实阶段栈退出后解除Running，并独立保留未完成正文或输出的事实。
// 参数说明：
// - observed：结果观察是否正常返回；panic或Goexit不能伪装为成功观察。
// 返回：记录真实退出时刻；未正常返回的正文为Interrupted，已返回正文的结局保持不变。
func (o *phaseObservation) finish(observed bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.state.Running = false
	o.state.FinishedAt = time.Now()
	o.state.ObservationFailed = !observed
	if o.state.CallbackFinishedAt.IsZero() {
		o.state.Outcome = LifecycleInterrupted
	}
}
