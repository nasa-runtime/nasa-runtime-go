package natxsqlite

import (
	"context"
	"sync"
	"time"
)

type ownedStreamStartContext struct {
	context.Context
	deadlineOnce sync.Once
	doneOnce     sync.Once
	deadline     time.Time
	hasDeadline  bool
	done         <-chan struct{}
}

// Deadline 业务作用：固定开始阶段首次观察的请求期限，资格检查及worker不能从后来宿主读数取得更长预算。
// 参数说明: 无。
// 返回：原首次期限及存在事实，原context异常仍在Start来源责任内传播。
func (c *ownedStreamStartContext) Deadline() (time.Time, bool) {
	c.deadlineOnce.Do(func() {
		c.deadline, c.hasDeadline = c.Context.Deadline()
	})
	return c.deadline, c.hasDeadline
}

// Done 业务作用：固定原首次取消通知，后台只等待该通道而不再次执行任意宿主context方法。
// 参数说明: 无。
// 返回：原通知，可为nil；本流独立总期限仍由私有标准context执行。
func (c *ownedStreamStartContext) Done() <-chan struct{} {
	c.doneOnce.Do(func() {
		c.done = c.Context.Done()
	})
	return c.done
}

// run 业务作用：由唯一worker保持原来源、已声明的连接域与只读游标，异常也先完成原生及来源排干再发布终态。
// 参数说明：
// - ctx：Start固定的私有标准取消及绝对期限，保留原SQL资格复验。
// - reference：Start已登记且只移交一次的来源调用与文件引用。
// 返回：不直接交付业务结果；worker的panic或Goexit转为固定中断原因，原材料不跨goroutine重放或输出。
func (s *ownedStreamState) run(ctx context.Context, reference *fileReference) {
	var cause error
	var report StatementReport
	returned := false
	defer func() {
		// worker没有业务回调接收者，宿主context或日志异常不越过goroutine边界；完成发布仍由内层真实收尾承担。
		_ = recover()
	}()
	defer func() {
		s.mu.Lock()
		s.report = report
		s.mu.Unlock()
		s.finish(ctx, reference, cause, !returned, report.Outcome == StatementCancelled)
	}()
	if s.joined != nil {
		cause = s.runJoined(ctx, &report)
	} else {
		cause = (&DataSource{state: s.source}).WithExecution(ctx, TransactionForbidden, func(bound context.Context, connection *Connection) error {
			return s.execute(bound, connection, &report)
		})
	}
	returned = true
}

// execute 业务作用：在原实际连接范围内执行开始观察和唯一只读游标，保持同一原生报告及行收据。
// 参数说明：
// - ctx：原固定借用或事务许可及本流总预算。
// - connection：本流实际持有的唯一连接句柄，不交付给观察回调。
// - report：worker私有报告位置。
// 返回：同步观察或原生首错；未通过开始观察时不prepare，所有defer仍在原来源内。
func (s *ownedStreamState) execute(ctx context.Context, connection *Connection, report *StatementReport) error {
	s.mu.Lock()
	s.completionScope = ctx
	s.mu.Unlock()
	// 开始观察属于原连接责任；失败不能继续进入业务prepare或取得另一个独立连接。
	if s.onEntered != nil {
		if err := s.onEntered(ctx); err != nil {
			return err
		}
	}
	_, err := connection.StreamObserved(ctx, &Statement{state: s.statement}, s.deliver, &StatementObserver{state: s.observer}, report)
	if fixedStatementReason(err) == ErrStatementColumns {
		s.mu.Lock()
		s.columnsRejected = true
		s.mu.Unlock()
	}
	return err
}

// deliver 业务作用：在原行窗口内形成独立数据并通过单槽交付，等待真实Next收据前不推进游标。
// 参数说明：
// - ctx：原行私有标准消费预算，包含来源停止、总期限及本行idle。
// - row：仅在此同步回调和defer中有效的原行令牌。
// 返回：只有本行及时交付且收到消费收据才nil；无Next或缓冲过期保留原取消，不能把旧行交付到新窗口。
func (s *ownedStreamState) deliver(ctx context.Context, row StreamRow) error {
	value, err := row.Snapshot()
	if err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	packet := &ownedStreamPacket{
		row:      value,
		ctx:      ctx,
		scope:    borrowFromContext(ctx),
		deadline: deadline,
		done:     make(chan struct{}),
	}
	select {
	case s.packets <- packet:
	case <-ctx.Done():
		return ctx.Err()
	}
	return packet.wait()
}

// finish 业务作用：先封闭交付并排干已进入的控制诊断，再归还来源引用，最后发布唯一真实终态。
// 参数说明：
// - ctx：可能尚未建立的原标准操作预算，非nil时成功收尾后仍复验原来源与期限。
// - reference：本次来源调用引用，未取得时为nil，不能重复归还。
// - cause：原正文首错，不遍历或格式化宿主材料。
// - interrupted：正文未正常返回，保留固定中断而不伪造EOF。
// - cancelled：原Native报告明确的取消事实，不从随后保护推断原失败类别。
// 返回：只发布内存终态；同步开始阶段异常仍沿原栈传播，worker最外层隔离异常，Done不早于实际引用归还。
func (s *ownedStreamState) finish(ctx context.Context, reference *fileReference, cause error, interrupted, cancelled bool) {
	if interrupted && cause == nil {
		cause = ErrOwnedStreamInterrupted
	}
	returned, released := false, reference == nil
	defer func() {
		if !returned || !released {
			interrupted = true
			if cause == nil {
				cause = ErrOwnedStreamInterrupted
			}
		}
		s.mu.Lock()
		s.err, s.finished = cause, true
		s.interrupted = s.interrupted || interrupted
		s.cancel = nil
		select {
		case <-s.packets:
		default:
		}
		close(s.done)
		s.mu.Unlock()
	}()
	defer func() {
		s.releaseTransaction(cause, interrupted || !returned || !released)
	}()
	if reference != nil {
		defer func() {
			s.source.finishCall(reference)
			released = true
		}()
	}
	if s.joined != nil {
		if cause != nil || interrupted {
			// 原生或开始阶段已经失败时先撤销父事务，不能在诊断期间继续接受其它事务动作。
			s.joined.transaction.scope.refuse(ErrTransactionRollbackOnly)
		}
		if refusal := s.joined.permission.seal(s.joined.transaction.scope, interrupted); cause == nil && refusal != nil {
			cause = refusal
		}
	}
	s.mu.Lock()
	// 封口先于任何终态诊断，新Next或Stop不能跨过此边界增加尚未等待的宿主输出。
	s.sealed = true
	for s.auxiliary != 0 {
		changed := s.changed
		s.mu.Unlock()
		<-changed
		s.mu.Lock()
	}
	cancel := s.cancel
	watchDone := s.watchDone
	completionScope := s.completionScope
	report := s.report
	columnsRejected := s.columnsRejected
	delivered := s.delivered
	s.mu.Unlock()
	if cancel != nil {
		defer cancel()
	}
	if watchDone != nil {
		defer func() {
			// 转发器没有宿主回调，仍须先停止并等待其真实退出，不能给后来流遗留取消工作。
			cancel()
			<-watchDone
		}()
	}
	if s.onNativeCompleted != nil && report.Attempted {
		if ctx == nil || completionScope == nil {
			// 缺少原执行域证据时不能为观察回调新建独立SQL资格，原首错仍优先保留。
			interrupted = true
			if cause == nil {
				cause = ErrOwnedStreamInterrupted
			}
		} else {
			// 原连接范围已经封闭，保留其拒绝标记，观察阶段不能重新取得SQL执行资格。
			s.onNativeCompleted(ownedStreamCompletionContext{
				Context: ctx,
				scope:   completionScope,
			}, report)
		}
	}
	if cause != nil {
		reason := "execution_failed"
		if interrupted {
			reason = "interrupted"
		}
		diagnostic := cause
		if borrow, known := cause.(*BorrowError); known && borrow != nil {
			// 原借用壳的固定取消证据可供诊断，原正文首错仍不改写；不遍历任意宿主错误方法。
			cancelled = cancelled || borrow.cancellation != nil
			diagnostic = borrow.cause
		}
		if cancelled || columnsRejected || diagnostic == context.Canceled || diagnostic == context.DeadlineExceeded || diagnostic == ErrDataSourceClosed || diagnostic == ErrDataSourceCapacity || diagnostic == ErrDataSourceAcquire || diagnostic == ErrTransactionRequired || diagnostic == ErrTransactionForbidden || diagnostic == ErrTransactionSource || diagnostic == ErrTransactionRequirement || diagnostic == ErrBorrowScope || diagnostic == ErrBorrowBusy || diagnostic == ErrBorrowClosed {
			fileLogger.Warn("SQLite owned stream ended without EOF", "operation", "owned_stream_failed", "source_id", s.source.identity.OwnerID, "stream_id", s.id, "reason", "cancelled_or_rejected", "delivered", delivered)
		} else {
			fileLogger.Error("SQLite owned stream failed", "operation", "owned_stream_failed", "source_id", s.source.identity.OwnerID, "stream_id", s.id, "reason", reason, "delivered", delivered)
		}
	}
	fileLogger.Info("SQLite owned stream body finished", "operation", "owned_stream_finished", "source_id", s.source.identity.OwnerID, "stream_id", s.id, "delivered", delivered, "eof_observed", cause == nil && s.started)
	if cause == nil && ctx != nil {
		deadline, _ := ctx.Deadline()
		// 终态日志仍占用来源责任，已读EOF不能在来源停止或原预算失效后变成迟到的完整成功。
		cause = s.checkBudget(dataSourceBudget{
			ctx:      ctx,
			done:     ctx.Done(),
			deadline: deadline,
			source:   s.source,
		})
		if cause != nil {
			if s.joined != nil {
				// 迟到失败先保护原提交边界，再输出拒绝；只读EOF不能掩盖父域失权。
				s.joined.transaction.scope.refuse(ErrTransactionRollbackOnly)
			}
			if cause == context.Canceled || cause == context.DeadlineExceeded || cause == ErrDataSourceClosed {
				fileLogger.Warn("SQLite owned stream final delivery rejected", "operation", "owned_stream_delivery_rejected", "source_id", s.source.identity.OwnerID, "stream_id", s.id, "reason", "cancelled_or_closed")
			} else {
				fileLogger.Error("SQLite owned stream final authority rejected", "operation", "owned_stream_delivery_rejected", "source_id", s.source.identity.OwnerID, "stream_id", s.id, "reason", "authority_lost")
			}
		}
	}
	returned = true
}

// endAuxiliary 业务作用：在已接纳的短控制诊断全部defer退出后解除等待，使worker收口不早于宿主输出。
// 参数说明: 无。
// 返回：仅更新固定内存及唤醒收尾，不执行日志或SQL。
func (s *ownedStreamState) endAuxiliary() {
	s.mu.Lock()
	s.auxiliary--
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
}

// terminal 业务作用：等待原worker及其收尾实际完成后读取唯一终态，取消观察不能冒充EOF。
// 参数说明: 无。
// 返回：无行业务结果与原错误；未开始即关闭为固定关闭原因，完整EOF才nil。
func (s *ownedStreamState) terminal() (*RowSnapshot, bool, error) {
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		return nil, false, ErrOwnedStreamClosed
	}
	return nil, false, s.err
}
