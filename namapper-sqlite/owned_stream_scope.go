package namappersqlite

import (
	"context"
	"errors"
	"time"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type ownedDecodeContext struct {
	context.Context
	request context.Context
}

// Value 业务作用：在已进入的原行范围内提供请求追踪值，私有取消及SQL域始终优先，不能由宿主Value替换执行身份。
// 参数说明：
// - key：标准取消键、固定SQL域键或业务追踪键。
// 返回：原行已有值优先，随后才读取原请求；该宿主读取由当前真实解码任务保留Source责任。
func (c ownedDecodeContext) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.request.Value(key)
}

// decode 业务作用：在Caller原栈执行受控映射，全部用户defer与行封闭结束后才归还分发器任务收据。
// 参数说明：
// - job：当前Native NextWith认领的独立行及私有标准期限。
// 返回：原T或原错误；panic及Goexit保持Caller栈，分发器仅收到固定异常类别，不取得用户panic材料。
func (s *ownedQueryState[T]) decode(job *ownedQueryJob) (T, error) {
	published := false
	defer func() {
		if !published {
			job.cause, job.exit, job.stage = ErrOwnedStreamInterrupted, ownedQueryGoexit, StageInterrupted
			close(job.done)
		}
	}()
	returned := false
	var value T
	var cause error
	var panicValue any
	func() {
		defer func() {
			if !returned {
				panicValue = recover()
			}
		}()
		value, cause = s.mapRow(job)
		returned = true
	}()
	if !returned {
		job.cause, job.exit, job.stage = ErrOwnedStreamInterrupted, ownedQueryPanic, StageInterrupted
		close(job.done)
		published = true
		panic(panicValue)
	}
	job.cause, job.exit = cause, ownedQueryNormal
	close(job.done)
	published = true
	return value, cause
}

// mapRow 业务作用：在原私有行预算内复制受检列并复用标准Row令牌，解码器的读取首错和必读列合同保持不变。
// 参数说明：
// - job：当前唯一解码任务，stage仅由本Caller写入并经收据交付。
// 返回：完整T或原错误，不交付部分值；派生业务对象内存仍由应用限制。
func (s *ownedQueryState[T]) mapRow(job *ownedQueryJob) (T, error) {
	var zero T
	job.stage = StageMapping
	if cause := ownedRowCause(job.ctx); cause != nil {
		job.stage = StageContext
		if cause == context.DeadlineExceeded {
			job.stage = StageDeadline
		}
		return zero, cause
	}
	columns, err := job.row.Columns()
	if err != nil {
		return zero, err
	}
	values := make([]sqlite.SQLValue, len(columns))
	for index := range values {
		values[index], err = job.row.Value(index)
		if err != nil {
			return zero, err
		}
	}
	var explicit error
	value, err := decodeRow(job.ctx, columns, values, func(_ context.Context, row Row) (T, error) {
		mapped, cause := s.query.decode(ownedDecodeContext{
			Context: job.ctx,
			request: s.request,
		}, row)
		explicit = cause
		return mapped, cause
	})
	if explicit == nil {
		if err == nil {
			err = ownedRowCause(job.ctx)
		}
		if err == context.Canceled || err == context.DeadlineExceeded {
			job.stage = StageContext
			if err == context.DeadlineExceeded {
				job.stage = StageDeadline
			}
		}
	}
	if err == nil {
		// 取消监督可能尚未调度，必须同步复验原借用首错，不能在吞掉SQL重入拒绝后发布T。
		err = s.native.CheckDelivery()
		if err != nil {
			job.stage = StageSource
		}
	}
	return value, err
}

// ownedRowCause 业务作用：在原私有行context上同时复验取消与绝对期限，计时器回调迟到也不能交付过期业务值。
// 参数说明：
// - ctx：原Native提供的标准行取消树，不得传入宿主实现。
// 返回：仍有效为nil，已取消保留标准原因，固定期限已到返回DeadlineExceeded且不续期。
func ownedRowCause(ctx context.Context) error {
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	if deadline, exists := ctx.Deadline(); exists && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// deliveryCause 业务作用：发布T前复验原Native行门禁，原借用失权不能只依赖异步取消通知。
// 参数说明：
// - ctx：当前认领行的私有标准预算。
// 返回：仍可交付才nil，停止收敛为标准取消，作用域首错保留，绝不为下一行续期。
func (s *ownedQueryState[T]) deliveryCause(ctx context.Context) error {
	cause := s.native.CheckDelivery()
	if cause == sqlite.ErrOwnedStreamClosed {
		if current := ownedRowCause(ctx); current != nil {
			return current
		}
		return context.Canceled
	}
	if cause != nil {
		return cause
	}
	return ownedRowCause(ctx)
}

// onEntered 业务作用：在真实借用内关联原逻辑路径并握手流观察，取池等待不进入独立流时长。
// 参数说明：
// - ctx：原Native普通借用或事务连接许可及固定预算，不转授连接。
// 返回：观察握手或取消结果；登记失败只降级日志，不跳过真实只读SQL。
func (s *ownedQueryState[T]) onEntered(ctx context.Context) error {
	s.mu.Lock()
	call := s.call
	s.mu.Unlock()
	if call != nil {
		_ = call.SetPath(core.MapperCallDatabase)
	}
	s.query.client.calls.observeRegistration(call != nil, s.query.client.identity.OwnerID)
	s.entered <- ctx
	<-s.flowReady
	s.mu.Lock()
	tried, observed := s.flowTried, s.flowObserved
	s.mu.Unlock()
	if tried {
		s.query.client.streams.observeRegistration(observed, s.query.client.identity.OwnerID)
	}
	return ctx.Err()
}

// onNativeCompleted 业务作用：在本次Source引用释放前完成原生政策、映射阶段及通知诊断，不能在done之后补造责任。
// 参数说明：
// - ctx：原固定预算与已封闭SQL域，不取得新SQL权限。
// - report：原生完整窗口证据，不由Decoder或逻辑时长重建。
// 返回：保持原Native政策及固定阶段日志，异常仍由原控制端等待并保留原首错。
func (s *ownedQueryState[T]) onNativeCompleted(ctx context.Context, report sqlite.StatementReport) {
	if s.query.policy.columns != 0 && report.ColumnsRejected {
		// 原生在任何step或业务解码前已拒绝形状，完成观察只记录该固定事实，不查询宿主错误链。
		s.record(StageMapping, ErrScalarColumn, ownedQueryNormal)
	}
	s.mu.Lock()
	stage, body, exit, mapped := s.stage, s.bodyCause, s.exit, s.mapped
	s.mu.Unlock()
	if exit != ownedQueryNormal {
		stage = StageInterrupted
	} else if body == nil {
		stage = StageStatement
		if report.Outcome == sqlite.StatementCancelled {
			stage = StageContext
		}
	}
	// 原Native控制端已封闭本流交付及连接许可，诊断不会成为仍可继续消费或重入SQL的窗口。
	s.query.observe(stage, body == nil && exit == ownedQueryNormal && report.Outcome == sqlite.StatementOK, mapped, classifyNativeFailure(report.FailureCode))
	s.query.client.observeNativeCompletion("stream", s.query.slot, s.query.method, report)
}

// finalError 业务作用：在Native实际完成后按明确业务阶段及名义报告建立查询原因，不访问宿主错误方法。
// 参数说明: 无。
// 返回：完整成功为nil；保留原Source链和Native码，解码失败不因随后撤权取消降级。
func (s *ownedQueryState[T]) finalError() error {
	<-s.nativeDone
	_, _, cause := s.native.Next()
	report, _, _ := s.native.NativeReport()
	s.mu.Lock()
	stage, body, exit, stopped := s.stage, s.bodyCause, s.exit, s.stopped
	s.mu.Unlock()
	if s.query.policy.columns != 0 && report.ColumnsRejected {
		if body == nil {
			stage, body = StageMapping, ErrScalarColumn
		}
		cause = errors.Join(ErrScalarColumn, cause)
	}
	if body != nil {
		if cause == nil || cause == sqlite.ErrOwnedStreamClosed {
			cause = body
		}
		if exit != ownedQueryNormal {
			stage = StageInterrupted
		} else if stage == StageSource && (body == context.Canceled || body == context.DeadlineExceeded) {
			stage = StageContext
			if body == context.DeadlineExceeded {
				stage = StageDeadline
			}
		} else if body == sqlite.ErrOwnedStreamStarted && stopped {
			stage, cause = StageContext, context.Canceled
		}
	} else if cause != nil {
		stage = StageSource
		if report.Attempted && report.Outcome != sqlite.StatementOK {
			stage = StageStatement
			if report.Outcome == sqlite.StatementCancelled {
				stage = StageContext
			}
		}
	}
	if cause == nil {
		return nil
	}
	return &QueryError{
		Stage:  stage,
		cause:  cause,
		native: classifyNativeFailure(report.FailureCode),
	}
}

// stopAdmission 业务作用：先关闭强类型请求门禁，再停止原Native，未开始的声明不启动分发器或登记逻辑调用。
// 参数说明: 无。
// 返回：只停止本流；准备端的异常关闭也等真实Native通知，运行中的分发器自行归还全部观察。
func (s *ownedQueryState[T]) stopAdmission() {
	s.mu.Lock()
	if s.stopped || s.finished {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	close(s.stop)
	prepared := !s.started
	s.mu.Unlock()
	if prepared {
		defer func() {
			<-s.nativeDone
			snapshot, _ := s.native.Snapshot()
			s.mu.Lock()
			if snapshot.Interrupted {
				s.failure = &QueryError{
					Stage: StageInterrupted,
					cause: ErrOwnedStreamInterrupted,
				}
			}
			s.finished = true
			close(s.done)
			s.mu.Unlock()
		}()
	}
	s.native.StopAdmission()
}

// result 业务作用：纯内存读取已经发布的原查询终态，不调用Native、宿主context或日志。
// 参数说明: 无。
// 返回：固定终态错误引用，完成前不作为成功EOF证明。
func (s *ownedQueryState[T]) result() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failure
}
