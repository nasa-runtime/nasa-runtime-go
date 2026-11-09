package napp

import (
	"context"
	"errors"
	"time"
)

// closeUnprepared 业务作用：对尚未进入准备阶段的组形成跳过终态，启动失败时不调用可能依赖未准备资源的动作。
// 参数说明: 无。
// 返回：已进入组留给其原Close位置；未进入组等待真实终态输出，期限耗尽仍保留责任。
func (g *shutdownTaskGroup) closeUnprepared() error {
	g.mu.Lock()
	entered := g.entered
	g.mu.Unlock()
	if entered {
		return nil
	}
	return g.close()
}

// close 业务作用：一次启动原停机任务组，后续关闭只观察同一执行，不重新调用已完成或已放弃的动作。
// 参数说明: 无。
// 返回：全部真实正文及日志完成后nil；只受原全局期限限制，超时不归还仍被使用的依赖。
func (g *shutdownTaskGroup) close() error {
	ctx := g.application.shutdownContext()
	g.mu.Lock()
	start := !g.started
	if start {
		g.started = true
	}
	skipped := !g.entered
	empty := len(g.tasks) == 0
	g.mu.Unlock()
	if start {
		go g.run(ctx, skipped)
	}
	if empty {
		// 预留但没有动作的组只剩真实终态输出，不因耗尽预算而把不存在的业务执行留为待重试。
		<-g.done
		return nil
	}
	return waitConfigRequestCompletion(ctx, g.done, func() error {
		return nil
	})
}

// run 业务作用：串行持有一个动作栈，按剩余预算分配公平子期限，保留最后资源释放所需的尾部时间。
// 参数说明：
// - parent：首次停止确定的原全局context，不接受后续观察者的新预算。
// - skipped：资源准备没有进入时只形成Skipped，不执行业务动作。
// 返回：仅在所有实际动作、defer及同步输出退出后完成组；忽略取消的动作不会被另一份执行替代。
func (g *shutdownTaskGroup) run(parent context.Context, skipped bool) {
	normal := false
	defer func() {
		_ = recover()
		defer func() {
			_ = recover()
		}()
		defer g.finish()
		if !normal {
			g.recordObservationFailure(-1)
			g.finishPending(ShutdownTaskAbandoned, ErrShutdownTaskObservation)
		}
	}()
	if skipped {
		g.finishPending(ShutdownTaskSkipped, nil)
		normal = true
		return
	}
	group, cancel := shutdownTaskContext(parent)
	defer cancel()
	deadline, _ := group.Deadline()
	g.mu.Lock()
	g.deadline = deadline
	g.mu.Unlock()
	applicationLogger.Info("graceful shutdown tasks started", "operation", "shutdown_tasks_start", "shutdown_owner_id", g.id, "tasks", len(g.tasks))
	for index := range g.tasks {
		if group.Err() != nil {
			// 预算不够进入新动作时明确放弃，不能把从未调用的正文伪装成执行失败或成功。
			g.finishPending(ShutdownTaskAbandoned, ErrShutdownTaskAbandoned)
			normal = true
			return
		}
		ctx, release := fairShutdownTaskContext(group, len(g.tasks)-index)
		if ctx.Err() != nil {
			release()
			g.finishPending(ShutdownTaskAbandoned, ErrShutdownTaskAbandoned)
			normal = true
			return
		}
		done := make(chan struct{})
		g.mu.Lock()
		g.results[index].Started = true
		g.results[index].Outcome = ShutdownTaskRunning
		g.results[index].Deadline, _ = ctx.Deadline()
		g.mu.Unlock()
		go g.execute(index, ctx, done)
		// Go不能抢占任意正文或defer；即使子期限已过，也必须等原栈和日志退出才能开始下一项或关闭依赖。
		<-done
		release()
	}
	normal = true
}

// execute 业务作用：用独立动作栈隔离panic和Goexit，并在真实业务defer退出后归一化结果。
// 参数说明：
// - index：固定优先级顺序中的动作位置。
// - ctx：当前公平子预算，不是新的完整停机预算。
// - done：只有该动作正文、结果及终态日志结束才能关闭的通知。
// 返回：不让单项异常终止组协调器；原始错误只进入授权报告和应用有界历史。
func (g *shutdownTaskGroup) execute(index int, ctx context.Context, done chan struct{}) {
	normal := false
	var err error
	defer func() {
		panicked := recover() != nil
		g.complete(index, ctx, normal, panicked, err, done)
	}()
	err = g.tasks[index].Run(ctx)
	normal = true
}

// complete 业务作用：发布业务结局和次要错误，完成全部同步观测后才归还当前动作责任。
// 参数说明：
// - index：当前动作身份。
// - ctx：原动作子期限，用于判定迟到返回而非提前释放。
// - normal：正文是否正常返回。
// - panicked：是否发生panic，不保留异常正文。
// - err：正文返回的原错误，仅向授权宿主交付。
// - done：动作真正退出后的通知。
// 返回：失败、panic、Goexit或期限都不覆盖应用首因；日志异常仍通过独立defer归还责任。
func (g *shutdownTaskGroup) complete(index int, ctx context.Context, normal, panicked bool, err error, done chan struct{}) {
	observed := false
	defer func() {
		_ = recover()
		if !observed {
			g.recordObservationFailure(index)
		}
		g.mu.Lock()
		g.results[index].Finished = true
		g.mu.Unlock()
		close(done)
	}()
	outcome := ShutdownTaskCompleted
	switch {
	case panicked:
		outcome, err = ShutdownTaskPanicked, ErrShutdownTaskPanic
	case !normal:
		outcome, err = ShutdownTaskExited, ErrShutdownTaskExit
	case ctx.Err() != nil:
		outcome = ShutdownTaskTimedOut
	case err != nil:
		outcome = ShutdownTaskFailed
	}
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	g.mu.Lock()
	g.results[index].Outcome = outcome
	g.results[index].Err = err
	taskID := g.results[index].ID
	g.mu.Unlock()
	if err != nil {
		// 次要收尾事实先保存，再输出；应用正常请求或Batch成功的首次业务结局不能被改写。
		g.application.observeFailureHistory(g.application.recordFailure(err))
	}
	observeShutdownTask(g.id, taskID, outcome)
	observed = true
}

// finishPending 业务作用：把未进入正文的剩余项明确标为跳过或放弃，保持一次性责任及有界结果。
// 参数说明：
// - outcome：固定Skipped或Abandoned分类。
// - err：预算或观察中断的固定次要错误，未进入准备时为nil。
// 返回：未开始项完成状态先于日志；不改写已经实际执行的项或重新运行回调。
func (g *shutdownTaskGroup) finishPending(outcome ShutdownTaskOutcome, err error) {
	g.mu.Lock()
	count := 0
	for index := range g.results {
		result := &g.results[index]
		if !result.Started && !result.Finished {
			result.Outcome, result.Err, result.Finished = outcome, err, true
			count++
		}
	}
	g.mu.Unlock()
	if count == 0 {
		return
	}
	if err != nil {
		g.application.observeFailureHistory(g.application.recordFailure(err))
	}
	observeShutdownTasksPending(g.id, outcome, count)
}

// recordObservationFailure 业务作用：在观测异常的展开边界内记录固定事实，不递归输出或读取错误正文。
// 参数说明：
// - index：动作位置，负数表示组级输出。
// 返回：记录次要观察错误，保持业务结局和真实退出责任不变。
func (g *shutdownTaskGroup) recordObservationFailure(index int) {
	g.mu.Lock()
	g.observationFailed = true
	if index >= 0 {
		g.results[index].ObservationFailed = true
		g.results[index].Err = errors.Join(g.results[index].Err, ErrShutdownTaskObservation)
	}
	g.mu.Unlock()
	g.application.recordFailure(ErrShutdownTaskObservation)
}

// finish 业务作用：把组终态日志纳入唯一完成通知，不能在输出尚未返回时提前释放依赖。
// 参数说明: 无。
// 返回：真实完成后Finished和done发布；日志panic或Goexit保留观察失败但不遗失完成通知。
func (g *shutdownTaskGroup) finish() {
	observed := false
	defer func() {
		_ = recover()
		if !observed {
			g.recordObservationFailure(-1)
		}
		g.mu.Lock()
		g.finished = true
		close(g.done)
		g.mu.Unlock()
	}()
	applicationLogger.Info("graceful shutdown tasks completed", "operation", "shutdown_tasks_complete", "shutdown_owner_id", g.id, "tasks", len(g.tasks))
	observed = true
}

// shutdownTaskContext 业务作用：从原绝对期限一次扣除组级尾部预留，给后续资源清理保留100毫秒至1秒。
// 参数说明：
// - parent：原停机context，剩余不足100毫秒时全部留给后续清理。
// 返回：不晚于原期限的组context及释放函数；无期限时沿用取消关系，不人为添加期限。
func shutdownTaskContext(parent context.Context) (context.Context, context.CancelFunc) {
	deadline, limited := parent.Deadline()
	if !limited {
		return context.WithCancel(parent)
	}
	now := time.Now()
	remaining := max(deadline.Sub(now), 0)
	reserve := min(max(remaining/10, 100*time.Millisecond), time.Second, remaining)
	return context.WithDeadline(parent, now.Add(remaining-reserve))
}

// fairShutdownTaskContext 业务作用：按尚未执行项数均分当前组余量，不重复扣除已经预留的资源清理时间。
// 参数说明：
// - group：已经固定尾部预留的组context。
// - remaining：当前及后续未执行项数，必须为正。
// 返回：绝对期限不晚于组期限的子context；忽略取消的正文仍由组等待其真实退出。
func fairShutdownTaskContext(group context.Context, remaining int) (context.Context, context.CancelFunc) {
	deadline, limited := group.Deadline()
	if !limited {
		return context.WithCancel(group)
	}
	now := time.Now()
	budget := max(deadline.Sub(now), 0) / time.Duration(remaining)
	return context.WithDeadline(group, now.Add(budget))
}
