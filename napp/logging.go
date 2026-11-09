package napp

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

var applicationSequence atomic.Uint64
var applicationLogger = nalog.For("napp")
var applicationPlanFault nalog.EventGate

var errPhasePanic = errors.New("napp: lifecycle callback panicked")

type lifecycleStage uint8

const (
	stagePrepare lifecycleStage = iota
	stageStart
	stageStop
	stageDrain
	stageClose
)

type phaseObservation struct {
	mu        sync.Mutex
	state     LifecyclePhaseState
	fault     nalog.EventGate
	completed atomic.Bool
}

type componentObservation struct {
	phases [5]phaseObservation
}

// String 业务作用：为固定生命周期阶段提供稳定日志操作名。
// 参数说明: 无。
// 返回：准备、启动、停止准入、排干或关闭的固定标识。
func (s lifecycleStage) String() string {
	switch s {
	case stagePrepare:
		return "prepare"
	case stageStart:
		return "start"
	case stageStop:
		return "stop_admission"
	case stageDrain:
		return "drain"
	default:
		return "close"
	}
}

// lifecycleReason 业务作用：记录生命周期失败类别而不展开回调错误中的业务或认证材料。
// 参数说明：
// - err：回调或等待返回的错误。
// 返回：固定类别，原始错误仍通过阶段返回值及有限历史 Report 交给有权调用者。
func lifecycleReason(err error) string {
	switch {
	case errors.Is(err, errPhasePanic):
		return "callback_panicked"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "callback_failed"
	}
}

// runPhase 业务作用：执行组件阶段并保留完成、失败和恢复的有限日志证据。
// 参数说明：
// - index：冻结计划中的组件位置，同时限定观测状态的容量。
// - stage：本次生命周期阶段。
// - action：同步阶段动作，不得调用 runtime.Goexit。
// 返回：原阶段结果；日志不包含原始错误或 panic 正文，不改变失败时保留依赖的规则。
func (a *Application) runPhase(index int, stage lifecycleStage, action func() error) error {
	component := a.plan[index]
	observation := &a.observations[index].phases[stage]
	observation.begin()
	observed := false
	defer func() {
		observation.finish(observed)
	}()
	err := phase(component.Name, stage.String(), action)
	// 正文结局先于同步日志发布；只有原栈及观察实际退出才解除该阶段的Running。
	observation.callbackReturned(err != nil)
	if err != nil {
		decision := observation.fault.Failure()
		if decision.Emit {
			a.logger.Error("component lifecycle phase failed",
				"operation", stage.String(),
				"source", component.Name,
				"reason", lifecycleReason(err),
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		observed = true
		return err
	}
	decision := observation.fault.Recovery()
	first := !observation.completed.Swap(true)
	if first || decision.Emit {
		result := "completed"
		if decision.Emit {
			result = "recovered"
		}
		a.logger.Info("component lifecycle phase completed",
			"operation", stage.String(),
			"source", component.Name,
			"result", result,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	observed = true
	return nil
}

// observeShutdownWait 业务作用：在观察期限耗尽时记录未排干责任，不把超时写成实际停止。
// 参数说明：
// - err：本次等待错误。
// 返回：无返回值；重复超时有界限频，Pending 的具体责任仍可通过 Snapshot 读取。
func (a *Application) observeShutdownWait(err error) {
	decision := a.waitFault.Failure()
	if decision.Emit {
		report := a.Snapshot()
		a.logger.Warn("application shutdown wait expired",
			"operation", "shutdown_wait",
			"reason", lifecycleReason(err),
			"pending", len(report.Pending),
			"closed", report.Closed,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// newApplicationLogger 业务作用：把独立应用实例身份冻结到全部生命周期日志中。
// 参数说明：
// - id：当前进程内创建的应用实例序号。
// 返回：共享 nalog 输出配置的派生 logger，不接管日志资源。
func newApplicationLogger(id uint64) *slog.Logger {
	return applicationLogger.With("owner_id", id)
}

// observePlanResult 业务作用：记录应用装配计划的拒绝与恢复，不输出无效名称或外部材料。
// 参数说明：
// - count：候选计划的组件数量。
// - err：结构校验结果。
// 返回：无返回值；重复非法计划限频，创建成功不隐式启动组件。
func observePlanResult(count int, err error) {
	if err != nil {
		decision := applicationPlanFault.Failure()
		if decision.Emit {
			applicationLogger.Warn("application plan rejected",
				"operation", "plan",
				"reason", "invalid_plan",
				"components", count,
				"suppressed", decision.Suppressed,
				"event_sequence", decision.Sequence,
			)
		}
		return
	}
	if decision := applicationPlanFault.Recovery(); decision.Emit {
		applicationLogger.Info("application plan accepted after rejection",
			"operation", "plan",
			"components", count,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
}

// rejectStart 业务作用：在启动状态已裁决后记录重复或关闭实例的启动请求。
// 参数说明：
// - err：ErrStarted 或 ErrClosed。
// 返回：原拒绝原因，不记录用户参数，不重新创建启动责任。
func (a *Application) rejectStart(err error) error {
	decision := a.startFault.Failure()
	if decision.Emit {
		reason := "already_started"
		if errors.Is(err, ErrClosed) {
			reason = "owner_closed"
		}
		a.logger.Warn("application startup rejected",
			"operation", "startup",
			"reason", reason,
			"suppressed", decision.Suppressed,
			"event_sequence", decision.Sequence,
		)
	}
	return err
}
