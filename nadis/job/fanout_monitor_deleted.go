package job

import (
	"context"
	"time"
)

// FanoutDeletedSweepResult 记录普通删除收敛与本轮已确认的原生 Fanout 进度。
type FanoutDeletedSweepResult struct {
	Reaped                 int
	FanoutPending          int
	Stale                  int
	AdvanceRequired        int
	CancellationsProtected int
	CancellationsAdopted   int
	OrdinaryFinished       int
	Reconciled             int
}

// SweepDeleted 业务作用：在普通删除收敛提供当前候选后，推进已建立的原生 Fanout 取消或回填。
// 参数说明：
// - ctx：本轮普通扫描、桶处理及回填的共用期限，剩余最多30秒。
// - shard：原布局中的普通调度分片。
// 返回：已经确认的普通删除和跨槽进度或首个错误。未决写入关闭该监视器后续操作。
func (m *FanoutMonitor) SweepDeleted(ctx context.Context, shard uint32) (result FanoutDeletedSweepResult, err error) {
	if m == nil || m.state == nil {
		return result, ErrFanoutMonitorInput
	}
	s := m.state
	release, err := s.reserveSweep(ctx)
	if err != nil {
		return result, err
	}
	defer func() {
		release(err)
	}()
	reaped, err := s.profile.ReapMarkedJob(ctx, shard)
	if err != nil {
		return result, err
	}
	view := reaped.description
	result.Reaped, result.FanoutPending = view.Reaped, len(view.FanoutPending)
	layout := &Layout{state: s.profile.state.layout}
	for _, candidate := range view.FanoutPending {
		if err := s.sweepDeletedFanout(ctx, layout, shard, view.JobName, candidate, &result); err != nil {
			return result, err
		}
	}
	return result, nil
}

// sweepDeletedFanout 业务作用：匹配当前原 Run 与删除坐标，再关闭同一原生桶或采用已经持久的桶结果。
// 参数说明：
// - ctx：本轮真实剩余期限。
// - layout：当前监视器的原私有布局。
// - shard：候选所在的原普通分片。
// - jobName：原普通收敛轮选择的任务名。
// - candidate：当前删除收敛返回的 Run、Fanout 和尝试坐标。
// - result：已经确认的本轮结果。
// 返回：当前保护、已采用结果、待原流程协调或第一个固定错误。
func (s *fanoutMonitorState) sweepDeletedFanout(ctx context.Context, layout *Layout, shard uint32, jobName string,
	candidate ReapFanoutCoordinate, result *FanoutDeletedSweepResult,
) error {
	ordinary, err := layout.ReadRun(ctx, shard, candidate.RunID)
	if err != nil {
		return err
	}
	// 候选只用于定位，已结束或者换代的普通根不能借旧删除请求关闭其它桶。
	if ordinary == nil || ordinary.description.JobName != jobName || ordinary.description.FanoutID != candidate.FanoutID ||
		int64(ordinary.description.RootAttempt) != candidate.RootAttempt ||
		(ordinary.description.State != StateFanoutCreating && ordinary.description.State != StateWaitingChildren) {
		result.Stale++
		return nil
	}
	run := *ordinary.description
	code, err := s.profile.state.protectDeletedFanout(ctx, run)
	switch err {
	case nil:
		if code == "OK" {
			result.CancellationsProtected++
		} else {
			result.CancellationsAdopted++
		}
		return nil
	case ErrFanoutInitialDeliveryStale:
		result.Stale++
		return nil
	case ErrFanoutInitialDeliveryContract:
		result.AdvanceRequired++
		return nil
	case ErrFanoutTerminalCoordination:
		if code == "" {
			return s.finishDeletedFanout(ctx, run, result)
		}
	}
	return err
}

// protectDeletedFanout 业务作用：在同一来源额度内重读普通删除 fence 及原等待权威，然后关闭和接续同一个原生桶。
// 参数说明：
// - ctx：原监视器调用的剩余期限。
// - run：当前已经与普通删除候选匹配的原尝试。
// 返回：本次保护或沿用此前保护的类别；桶终态、缺席或其它合同保留对应入口。
func (s *runtimeProfileState) protectDeletedFanout(ctx context.Context, run RunRecordDescription) (string, error) {
	if err := layoutCallContext(ctx); err != nil {
		return "", err
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return "", ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	deadline, _ := ctx.Deadline()
	budget := time.Until(deadline).Milliseconds()
	if budget <= 0 {
		return "", ErrLayoutContext
	}
	k := &Keyspace{state: s.layout.keyspace}
	proof, err := s.readDueNativeFanoutRun(ctx, k, run, 0, 0, true)
	if err != nil {
		return "", err
	}
	// 删除 fence 当前成立后才向桶发送关闭意图，跨槽目标仍须复验同一原尝试和快照。
	return s.startNativeFanoutCancellation(ctx, nativeFanoutCancellationScope{
		run:      run,
		total:    proof.shardTotal,
		due:      proof.due,
		observed: proof.ordinaryAt,
		budget:   budget,
		reason:   "JOB_DELETED",
	})
}

// finishDeletedFanout 业务作用：采用已建立原生桶的终态，在普通删除任务无需本地 Handler 时完成原结果与对账。
// 参数说明：
// - ctx：当前普通及桶写入共享的原期限。
// - run：仍由删除收敛负责的原普通尝试。
// - result：本轮已经确认的结果计数。
// 返回：同一终态已回填和对账、需要其它协调入口，或原控制错误。
func (s *fanoutMonitorState) finishDeletedFanout(ctx context.Context, run RunRecordDescription, result *FanoutDeletedSweepResult) error {
	terminal, err := s.profile.ReadFanoutTerminal(ctx, run.FanoutID)
	if err == ErrFanoutTerminalCoordination || (err == nil && terminal == nil) {
		result.AdvanceRequired++
		return nil
	}
	if err != nil {
		return err
	}
	v := terminal.description
	// 桶观察必须仍属于原普通尝试。已对账的桶不能凭旧普通候选重新开启回填。
	if v.RootRunID != run.RunID || v.RootAttempt != run.RootAttempt || v.RootJobName != run.JobName ||
		v.RootScheduleShard != run.Shard || v.ReconciledAt != 0 ||
		(terminal.creation.snapshotID != "" && terminal.creation.snapshotID != run.SnapshotID) {
		result.Stale++
		return nil
	}
	finished, err := s.profile.FinishFanoutRoot(ctx, terminal)
	if err != nil {
		return err
	}
	result.OrdinaryFinished++
	// 普通结果持久后才发布桶对账，避免提前开放该终态的回收。
	if _, err := s.profile.MarkFanoutRootReconciled(ctx, finished); err != nil {
		return err
	}
	result.Reconciled++
	return nil
}
