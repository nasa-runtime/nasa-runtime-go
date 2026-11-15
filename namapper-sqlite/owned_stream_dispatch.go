package namappersqlite

import (
	"context"
	"runtime"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type ownedQueryPanicMarker struct{}

// dispatch 业务作用：以单个分发器把完整Native生命周期包进原逻辑观察，不能在原生退出前封闭计数。
// 参数说明: 无。
// 返回：终态、Core观察及原事务派生责任实际结束后发布done，不跨线程重放业务panic值，不创建逐行worker。
func (s *ownedQueryState[T]) dispatch() {
	returned := false
	finalized := false
	var failure error
	defer func() {
		_ = recover()
	}()
	defer func() {
		defer func() {
			if (!returned || !finalized) && failure == nil {
				s.mu.Lock()
				if s.bodyCause == nil {
					s.bodyCause, s.stage = ErrOwnedStreamInterrupted, StageInterrupted
				}
				s.mu.Unlock()
				failure = s.finalError()
			}
			s.mu.Lock()
			s.failure, s.finished = failure, true
			s.request, s.call, s.work = nil, nil, nil
			close(s.done)
			s.mu.Unlock()
		}()
		s.awaitNative()
		s.mu.Lock()
		work := s.work
		s.mu.Unlock()
		if work != nil {
			cause := failure
			if !returned && cause == nil {
				cause = s.finalError()
				if cause == nil {
					cause = &QueryError{
						Stage: StageInterrupted,
						cause: ErrOwnedStreamInterrupted,
					}
				}
			}
			// 原生结束不代替Core观察及其defer，外层责任须在全部观察退出后才归还原提交等待。
			workCause := cause
			if queryCallOutcome(cause) == core.MapperCallCancelled {
				// 只有本包受检阶段的框架取消才向外层传递标准类别，显式解码错误不能被随后取消降级。
				workCause = context.Canceled
				if query, known := cause.(*QueryError); known && query.Stage == StageDeadline {
					workCause = context.DeadlineExceeded
				}
			}
			late := work.Finish(workCause)
			if failure == nil {
				failure = cause
				if failure == nil && late != nil {
					failure = &QueryError{
						Stage: StageSource,
						cause: late,
					}
				}
			}
		}
		finalized = true
	}()
	_, failure = observeCall(s.query.client.calls, s.query.method, func(call *core.MapperCallScope) (struct{}, core.MapperCallOutcome, error) {
		s.mu.Lock()
		s.call = call
		s.mu.Unlock()
		close(s.ready)
		// 这里只等待Caller收据，不执行宿主context；实际Start资格仍由原Native Source frame裁决。
		receipt := <-s.startup
		if receipt.cause != nil {
			s.record(StageSource, receipt.cause, receipt.exit)
			s.awaitNative()
			s.raiseExit()
			cause := s.finalError()
			return struct{}{}, queryCallOutcome(cause), cause
		}
		cause := s.runFlow()
		return struct{}{}, queryCallOutcome(cause), cause
	})
	returned = true
}

// runFlow 业务作用：只在原连接真正取得后开始流观察，缺少观察登记时仍沿同一Native执行一次。
// 参数说明: 无。
// 返回：原查询原因；流终态之前先等待Native、回调及日志真实结束，消费者异常不提前发布。
func (s *ownedQueryState[T]) runFlow() error {
	select {
	case ctx := <-s.entered:
		entered := false
		_, err := core.ObserveMapperStream(ctx, s.query.client.streams.observer, s.query.method, func(_ context.Context, scope *core.MapperStreamScope) (struct{}, core.MapperStreamOutcome, error) {
			entered = true
			s.releaseFlow(true, true)
			defer s.awaitNative()
			cause := s.loop(scope)
			s.raiseExit()
			outcome := core.MapperStreamCompleted
			if cause != nil {
				outcome = core.MapperStreamError
				if queryCallOutcome(cause) == core.MapperCallCancelled {
					outcome = core.MapperStreamCancelled
				}
			}
			return struct{}{}, outcome, cause
		})
		if entered {
			return err
		}
		s.query.client.streams.skip()
		s.releaseFlow(true, false)
		defer s.awaitNative()
		cause := s.loop(nil)
		s.raiseExit()
		return cause
	case <-s.nativeDone:
		return s.finalError()
	case <-s.stop:
		s.awaitNative()
		return s.finalError()
	}
}

// loop 业务作用：串行把一行处理任务交给Caller，并在原NextWith范围内等待实际任务收据及消费者区间。
// 参数说明：
// - scope：可选原方法独立流观察，nil只跳过统计，不跳过SQL或行资格。
// 返回：完整EOF或原错误，下一请求只放行上一行，不并发解码或积累T集合。
func (s *ownedQueryState[T]) loop(scope *core.MapperStreamScope) error {
	var next *ownedQueryRequest
	for {
		request := next
		next = nil
		if request == nil {
			select {
			case request = <-s.requests:
			case <-s.nativeDone:
				return s.finalError()
			case <-s.stop:
				s.awaitNative()
				return s.finalError()
			}
		}
		ok, err := s.native.NextWith(func(ctx context.Context, row *sqlite.RowSnapshot) error {
			job := &ownedQueryJob{
				ctx:  ctx,
				row:  row,
				done: make(chan struct{}),
			}
			select {
			case request.jobs <- job:
			case <-ctx.Done():
				s.recordCancellation(ctx.Err())
				return ctx.Err()
			}
			// 任务已进入Caller，取消也必须等原Decode及全部defer；不能以接收ctx.Done提前归还Native行。
			<-job.done
			if job.cause != nil || job.exit != ownedQueryNormal {
				stage := job.stage
				if job.exit != ownedQueryNormal {
					stage = StageInterrupted
				} else if job.cause == ErrNotFound {
					stage = StageNotFound
				}
				s.record(stage, job.cause, job.exit)
				if job.cause != nil {
					return job.cause
				}
				return ErrOwnedStreamInterrupted
			}
			consume := func() error {
				if cause := s.deliveryCause(ctx); cause != nil {
					s.recordDeliveryCause(cause)
					return cause
				}
				s.mu.Lock()
				s.mapped++
				s.mu.Unlock()
				request.available = true
				close(request.ready)
				select {
				case next = <-s.requests:
					return nil
				case <-ctx.Done():
					s.recordCancellation(ctx.Err())
					return ctx.Err()
				case <-s.stop:
					s.recordCancellation(context.Canceled)
					return context.Canceled
				}
			}
			if scope == nil {
				return consume()
			}
			return scope.Deliver(consume)
		})
		if err != nil || !ok {
			return s.finalError()
		}
	}
}

// awaitNative 业务作用：先解除开始握手并通知停止，再等待实际Native终态，使统计不早于宿主或文件责任退出。
// 参数说明: 无。
// 返回：只结束本流，停止诊断异常也仍等待Native完成，不在完成后追加可能阻塞的Native Close日志。
func (s *ownedQueryState[T]) awaitNative() {
	s.releaseFlow(false, false)
	defer func() {
		<-s.nativeDone
	}()
	s.native.StopAdmission()
}

// releaseFlow 业务作用：唯一发布开始握手及观察事实，Native开始回调不因分发器取消留下永久等待。
// 参数说明：
// - tried：是否真正尝试过原Core流登记。
// - observed：登记是否成功，不代表SQL已prepare或完成。
// 返回：首次发布生效，不刷新观察身份或重复唤醒。
func (s *ownedQueryState[T]) releaseFlow(tried, observed bool) {
	s.flowOnce.Do(func() {
		s.mu.Lock()
		s.flowTried, s.flowObserved = tried, observed
		s.mu.Unlock()
		close(s.flowReady)
	})
}

// record 业务作用：固定本流首个业务阶段及异常类别，后来的取消不覆盖已经确认的解码原因。
// 参数说明：
// - stage：本包有限失败阶段。
// - cause：原原因，仅保存引用，不调用宿主方法。
// - exit：正常、Caller panic或Goexit的固定证据。
// 返回：只更新首个原因与独立异常类别，不执行IO。
func (s *ownedQueryState[T]) record(stage FailureStage, cause error, exit ownedQueryExit) {
	s.mu.Lock()
	if s.bodyCause == nil {
		if cause == nil && exit != ownedQueryNormal {
			cause = ErrOwnedStreamInterrupted
		}
		s.bodyCause, s.stage = cause, stage
	}
	if exit != ownedQueryNormal {
		s.exit = exit
	}
	s.mu.Unlock()
}

// recordCancellation 业务作用：只把框架等待观察到的标准取消记录为控制终态，不用它覆盖显式解码失败。
// 参数说明：
// - cause：原私有context的标准取消或期限。
// 返回：保留原首错，未知或空值收敛为取消，不访问错误链。
func (s *ownedQueryState[T]) recordCancellation(cause error) {
	stage := StageContext
	if cause == context.DeadlineExceeded {
		stage = StageDeadline
	} else {
		cause = context.Canceled
	}
	s.record(stage, cause, ownedQueryNormal)
}

// recordDeliveryCause 业务作用：交付前同步门禁保留来源拒绝，只有明确标准取消才进入取消统计。
// 参数说明：
// - cause：原交付门禁的固定原因，空值不记录。
// 返回：保留首错，不遍历宿主错误，不把作用域越界降级成取消。
func (s *ownedQueryState[T]) recordDeliveryCause(cause error) {
	if cause == nil {
		return
	}
	if cause == context.Canceled || cause == context.DeadlineExceeded {
		s.recordCancellation(cause)
		return
	}
	s.record(StageSource, cause, ownedQueryNormal)
}

// raiseExit 业务作用：为跨线程任务收据使用固定内部分类，让Core等待Native后记录对应异常，不重放用户panic材料。
// 参数说明: 无。
// 返回：正常任务继续；Caller panic触发固定内部标记，Goexit保持取消展开路径。
func (s *ownedQueryState[T]) raiseExit() {
	s.mu.Lock()
	exit := s.exit
	s.mu.Unlock()
	if exit == ownedQueryPanic {
		panic(ownedQueryPanicMarker{})
	}
	if exit == ownedQueryGoexit {
		runtime.Goexit()
	}
}
