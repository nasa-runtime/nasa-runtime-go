package nasched

import (
	"context"
	"errors"
	"slices"
	"time"

	"nasa/nabudget"
	"nasa/napart"
)

// RunPhase 区分实际执行与按计划跳过。
type RunPhase uint8

const (
	RunStarted RunPhase = iota + 1
	RunFinished
	RunSkipped
)

// RunStatus 只描述已经开始的任务正文的真实结局。
type RunStatus uint8

const (
	RunSucceeded RunStatus = iota + 1
	RunFailed
	RunTimedOut
	RunPanicked
	RunCanceled
	RunWorkerExited
)

// SkipReason 区分本拍为何没有进入业务正文。
type SkipReason uint8

const (
	SkipNotLeader SkipReason = iota + 1
	SkipInFlightLimit
	SkipAdmission
	SkipCanceled
	SkipExecutorUnavailable
	SkipClaimLost
	SkipClaimError
)

// RunEvent 是一次名义触发在当前节点上的阶段事实，不携带错误正文或任务参数。
type RunEvent struct {
	Task     string
	ID       string
	Node     string
	Leader   bool
	FireAtMS int64 // 同一计划时间的各阶段使用相同 Unix 毫秒。
	Phase    RunPhase
	Status   RunStatus     // 仅在 RunFinished 时有值。
	Skip     SkipReason    // 仅在 RunSkipped 时有值。
	Elapsed  time.Duration // 已开始正文的实际结束耗时。
}

// ExecutionRecorder 接收独立事件值，可以被多个任务同时调用。实现须及时返回，持久记录由实现自行安排。
type ExecutionRecorder func(RunEvent)

// NewCompositeRecorder 业务作用：按固定顺序将同一任务事实交给多个观察者。
// 参数说明：
// - recorders：启动时选择的观察者，空项跳过。
// 返回：独立于输入切片的记录入口。任一观察者 panic 不影响其余观察者或任务。
func NewCompositeRecorder(recorders ...ExecutionRecorder) ExecutionRecorder {
	if len(recorders) == 0 {
		return nil
	}
	frozen := slices.Clone(recorders)
	return func(event RunEvent) {
		for _, recorder := range frozen {
			recorder.record(event)
		}
	}
}

// record 业务作用：隔离观测异常，防止观察者接管任务的提交、执行或终态裁决。
// 参数说明：
// - event：原运行阶段的独立事实。
// 返回：无返回值；未配置记录器时跳过。
func (recorder ExecutionRecorder) record(event RunEvent) {
	if recorder == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	recorder(event)
}

// runEvent 业务作用：为一次名义触发固定跨节点任务身份和本地观察节点。
// 参数说明：
// - task：已经冻结的调度定义。
// - scheduledAt：该次触发的原计划时刻。
// 返回：可分别派生开始、结束或跳过结局的公共事件部分。
func (s *Scheduler) runEvent(task *managedTask, scheduledAt time.Time) RunEvent {
	return RunEvent{
		Task:     task.stats.Name,
		ID:       task.identity,
		Node:     s.options.NodeID,
		Leader:   task.leader != nil,
		FireAtMS: scheduledAt.UnixMilli(),
	}
}

// skipped 业务作用：记录明确没有执行正文的拍点，避免拒绝及失权被计为实际调用。
// 参数说明：
// - event：该次原触发的公共事实。
// - reason：导致本拍跳过的有限原因。
// 返回：无返回值，不预约任何新执行资格。
func (s *Scheduler) skipped(event RunEvent, reason SkipReason) {
	event.Phase = RunSkipped
	event.Skip = reason
	s.options.Recorder.record(event)
}

// observeRunOutcome 业务作用：以 Runner 的物理退出事实交付已开始任务的终态或排队未执行结果。
// 参数说明：
// - event：对应的原名义触发。
// - entered：原任务通过全部门禁并准备进入正文。
// - outcome：Runner 已完成的真实责任。
// 返回：无返回值。已经报告领导门禁拒绝的包装调用不重复报告。
func (s *Scheduler) observeRunOutcome(event RunEvent, entered bool, outcome napart.Outcome) {
	if s.options.Recorder == nil {
		return
	}
	if !entered {
		if outcome.Started.IsZero() {
			reason := SkipExecutorUnavailable
			if errors.Is(outcome.Err, context.Canceled) || errors.Is(outcome.Err, context.DeadlineExceeded) {
				reason = SkipCanceled
			}
			s.skipped(event, reason)
		}
		return
	}
	event.Phase = RunFinished
	event.Status = taskRunStatus(outcome.Err)
	event.Elapsed = max(0, outcome.Finished.Sub(outcome.Started))
	s.options.Recorder.record(event)
}

// taskRunStatus 业务作用：将执行器的终态映射为有限观测结局，保留 panic 与执行域异常身份。
// 参数说明：
// - err：实际任务结局。
// 返回：稳定状态枚举。任何错误正文均保持在原调用边界。
func taskRunStatus(err error) RunStatus {
	var panicked *napart.PanicError
	switch {
	case err == nil:
		return RunSucceeded
	case errors.As(err, &panicked):
		return RunPanicked
	case errors.Is(err, context.DeadlineExceeded):
		return RunTimedOut
	case errors.Is(err, context.Canceled):
		return RunCanceled
	case errors.Is(err, napart.ErrWorkerExited):
		return RunWorkerExited
	default:
		return RunFailed
	}
}

// rejectedRunReason 业务作用：将 Runner 的同步提交拒绝归类为未执行原因。
// 参数说明：
// - err：原提交返回的错误。
// 返回：有限原因，保留容量拒绝与调用撤销。
func rejectedRunReason(err error) SkipReason {
	switch {
	case errors.Is(err, nabudget.ErrFull):
		return SkipInFlightLimit
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return SkipCanceled
	default:
		return SkipAdmission
	}
}
