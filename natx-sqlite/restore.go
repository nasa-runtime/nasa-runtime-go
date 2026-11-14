package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"nasa/nalog"
)

var ErrRestoreSource = errors.New("natx-sqlite: restore source rejected")
var ErrRestoreMode = errors.New("natx-sqlite: restore journal mode rejected")
var ErrRestoreClose = errors.New("natx-sqlite: restore source close unconfirmed")
var restoreFault nalog.EventGate

type RestoreError struct {
	Origin       BackupErrorOrigin
	Publication  PublicationOutcome
	SourceClosed bool
	TargetClosed bool
	Retained     bool
	NativeCode   int32
	cause        error
}

type restoreState struct {
	request      backupRequest
	source       *ConnectionOwner
	file         *FileOwner
	reference    *fileReference
	held         bool
	window       bool
	sourceClosed bool
	retained     bool
	effects      checkpointState
}

// Error 业务作用：恢复失败的默认摘要不展开源、目标、内容或宿主错误。
// 参数说明: 无。
// 返回：固定摘要，真实发布与关闭由显式字段表达。
func (e *RestoreError) Error() string {
	return "natx-sqlite: restore failed"
}

// GoString 业务作用：详细格式化同样保护恢复材料。
// 参数说明: 无。
// 返回：固定摘要。
func (e *RestoreError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：结构化日志不自动遍历恢复原原因或路径。
// 参数说明: 无。
// 返回：固定摘要。
func (e *RestoreError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：允许业务显式识别固定恢复失败或取消，不从错误文本推断发布结果。
// 参数说明: 无。
// 返回：固定原因；nil接收者为nil。
func (e *RestoreError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// RestoreToNew 业务作用：独占已关闭DELETE备份并只读复制到新目标，真实关闭恢复源后才交付完整报告。
// 参数说明：
// - ctx：打开、复制、校验、持久发布及交付的原取消与期限，总预算最多30秒。
// - backup：可信私有普通备份文件，必须存在且无sidecar，不能仍由合规owner持有。
// - destination：已存在私有目录内的新目标，不创建父目录、不覆盖已有main或sidecar。
// - mode：恢复后明确的JournalDelete或JournalWAL部署模式。
// 返回：新目标持久发布且源真实关闭、原预算仍成立才返回报告；RestoreError保留发布和关闭事实，异常不删除最终目标。
func RestoreToNew(ctx context.Context, backup, destination string, mode JournalMode) (report *BackupReport, err error) {
	r := &restoreState{
		request: backupRequest{
			destination: destination,
			mode:        mode,
			standalone:  true,
			origin:      BackupOriginSource,
		},
	}
	var bound sourceDeadlineContext
	ready, returned := false, false
	defer func() {
		defer func() {
			// 清理使用真实责任，不用已取消的业务预算跳过C析构，也不将观察超时改写为释放。
			if cause := r.finish(); cause != nil {
				err = cause
				r.observe(cause, false)
			}
			if returned && err == nil && ready {
				err = bound.Err()
				if err == nil {
					select {
					case <-bound.done:
						err = context.Canceled
					default:
					}
				}
				if err != nil {
					r.observe(err, false)
				}
			}
			if err != nil {
				p, closed, retained := PublicationNotAttempted, false, r.retained
				if publication := r.request.publication; publication != nil {
					p, closed, retained = publication.outcome, publication.targetClosed, retained || publication.retained
				}
				report, err = nil, &RestoreError{
					Origin:       r.request.origin,
					Publication:  p,
					SourceClosed: r.sourceClosed,
					TargetClosed: closed,
					Retained:     retained,
					NativeCode:   r.effects.code.Load(),
					cause:        err,
				}
			}
		}()
		r.observe(err, returned && err == nil)
	}()
	if ctx == nil {
		returned = true
		return nil, ErrRestoreSource
	}
	// 恢复创建独立持久文件，拒绝必须先保留原SQL域失败，不能由模式或路径校验绕过原域约束。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		returned = true
		return nil, cause
	}
	if marked := borrowFromContext(ctx); marked != nil {
		returned = true
		return nil, marked.refuse(ErrBorrowScope)
	}
	if mode != JournalDelete && mode != JournalWAL {
		returned = true
		return nil, ErrRestoreMode
	}
	sourceOptions := FileOptions{
		Path:     backup,
		ReadOnly: true,
	}
	if sourceOptions.Validate() != nil || (FileOptions{Path: destination}).Validate() != nil {
		returned = true
		return nil, ErrRestoreSource
	}
	deadline := time.Now().Add(30 * time.Second)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	bound = sourceDeadlineContext{
		Context:  ctx,
		deadline: deadline,
		done:     ctx.Done(),
	}
	ready = true
	if err := bound.Err(); err != nil {
		returned = true
		return nil, err
	}
	select {
	case <-bound.done:
		returned = true
		return nil, context.Canceled
	default:
	}
	r.file, _, err = AcquireFile(sourceOptions)
	if err != nil {
		// 文件取得阶段的真实关闭失证也由原进程登记保活，不能因尚未取得完整owner就报告无保留责任。
		r.retained = err == ErrFileClose
		returned = true
		return nil, err
	}
	r.reference, err = r.file.state.retain()
	if err != nil {
		returned = true
		return nil, err
	}
	r.file.state.restoration = r
	r.file.state.nativeLimit = 1
	if err := r.file.state.files.standalone(); err != nil {
		returned = true
		return nil, err
	}
	options := DefaultConnectionOptions()
	options.JournalMode, options.Synchronous = JournalDelete, SyncExtra
	source, err := OpenConnection(bound, r.file, options)
	if err != nil {
		returned = true
		return nil, err
	}
	r.source = source
	if err := r.source.state.retainControlCall(); err != nil {
		returned = true
		return nil, err
	}
	r.held = true
	r.source.state.operation <- struct{}{}
	r.window = true
	backend, exists := r.source.state.backend.(backupBackend)
	if !exists {
		returned = true
		return nil, ErrConnectionUnsupported
	}
	budget := statementBudget{
		ctx:        bound,
		done:       bound.done,
		deadline:   deadline,
		connection: r.source.state,
	}
	err = backend.backup(&r.request, budget, &r.effects)
	if err == nil {
		err = budget.check()
	}
	if err == nil {
		err = r.file.Check()
	}
	returned = true
	if err != nil {
		return nil, err
	}
	return &r.request.report, nil
}

// finish 业务作用：先收口目标候选，再关闭原独占只读源，任一未知责任都保留原文件锚点。
// 参数说明: 无。
// 返回：真实C、文件及其观察全部成功才nil；清理失败不删除最终目标，不自动重试未知关闭。
func (r *restoreState) finish() (err error) {
	defer func() {
		if cause := r.finishSource(); cause != nil {
			r.request.origin = BackupOriginSource
			err = cause
		}
	}()
	if cause := r.request.publication.finish(); cause != nil {
		r.request.origin = BackupOriginTarget
		return cause
	}
	return nil
}

// finishSource 业务作用：只在复制句柄和所有真实目标访问退出后释放原C窗口，再以真实关闭证据归还源锁。
// 参数说明: 无。
// 返回：实际原生与文件释放均确认才SourceClosed；未知原生不等待永不满足的文件关闭，也不放弃剩余权威。
func (r *restoreState) finishSource() error {
	if r.file == nil {
		return nil
	}
	r.file.StopAdmission()
	if r.source != nil {
		if r.window {
			<-r.source.state.operation
			r.window = false
		}
		if r.held {
			r.source.state.finishOperation()
			r.held = false
		}
	}
	if r.reference != nil {
		defer r.reference.release()
	}
	var observed error
	if r.source != nil {
		err := r.source.Close(context.Background())
		snapshot, _ := r.source.Snapshot()
		if !snapshot.Closed {
			r.retained = true
			return ErrRestoreClose
		}
		if err != nil {
			observed = ErrRestoreClose
		}
	}
	if r.reference != nil {
		r.reference.release()
	}
	err := r.file.Close(context.Background())
	snapshot, _ := r.file.Snapshot()
	r.sourceClosed = snapshot.Closed
	r.retained = !snapshot.Closed
	if err != nil {
		return ErrRestoreClose
	}
	return observed
}

// observe 业务作用：记录固定恢复发布阶段与有限失败窗口，真实源关闭另由原生命周期事实表达。
// 参数说明：
// - cause：本包固定错误或取消，不读取原始Error或错误链。
// - published：正常路径已经实际持久发布，不替代随后真实源关闭。
// 返回：持久发布INFO、取消DEBUG、可控拒绝WARN、其余ERROR，后续成功记录固定恢复事件，无路径材料。
func (r *restoreState) observe(cause error, published bool) {
	sourceID, targetID := uint64(0), uint64(0)
	if r.file != nil {
		sourceID = r.file.state.id
	}
	if p := r.request.publication; p != nil && p.file != nil {
		targetID = p.file.state.id
	}
	if published {
		fileLogger.Info("SQLite restored database durably published", "operation", "restore_published", "source_owner_id", sourceID, "target_owner_id", targetID, "pages", r.request.report.Pages, "bytes", r.request.report.Bytes, "journal_mode", r.request.mode)
		if decision := restoreFault.Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent restore published", "operation", "restore_recovered", "source_owner_id", sourceID, "target_owner_id", targetID, "suppressed", decision.Suppressed)
		}
		return
	}
	level := slog.LevelError
	if cause == context.Canceled {
		level = slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrRestoreSource || cause == ErrRestoreMode || cause == ErrBackupTarget || cause == ErrFileOwned {
		level = slog.LevelWarn
	}
	if decision := restoreFault.Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite restore rejected", "operation", "restore_rejected", "source_owner_id", sourceID, "target_owner_id", targetID, "origin", r.request.origin, "native_started", r.effects.started.Load(), "native_completed", r.effects.completed.Load(), "suppressed", decision.Suppressed)
	}
}
