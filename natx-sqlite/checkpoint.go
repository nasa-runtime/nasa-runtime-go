package natxsqlite

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"nasa/nalog"
)

type CheckpointMode uint8

const (
	CheckpointPassive CheckpointMode = iota
	CheckpointFull
	CheckpointRestart
	CheckpointTruncate
)

var ErrCheckpointMode = errors.New("natx-sqlite: checkpoint mode rejected")
var ErrCheckpoint = errors.New("natx-sqlite: checkpoint failed")

var maintenanceFaults [2]nalog.EventGate

type CheckpointResult struct {
	Busy               bool
	WALFrames          *uint32
	CheckpointedFrames *uint32
}

type CheckpointError struct {
	MayHaveChanged bool
	Completed      bool
	NativeCode     int32
	cause          error
}

type checkpointState struct {
	started   atomic.Bool
	completed atomic.Bool
	code      atomic.Int32
}

type checkpointBackend interface {
	// checkpoint 业务作用：在原生独占窗口执行固定main数据库checkpoint，不向业务开放PRAGMA或裸连接。
	// 参数说明：
	// - mode：已核对的固定checkpoint策略。
	// - budget：固定期限、取消与原连接身份。
	// - effects：本次原生调用的实际开始/完成证据，异常退出也不丢失副作用可能性。
	// 返回：实际busy与可用帧数；无帧数为nil，返回之前恢复原生策略，不假超时底层IO。
	checkpoint(mode CheckpointMode, budget statementBudget, effects *checkpointState) (*CheckpointResult, error)
}

// Error 业务作用：checkpoint失败的默认摘要不展开文件、OS或宿主context材料。
// 参数说明: 无。
// 返回：固定摘要，实际C阶段由显式字段表达。
func (e *CheckpointError) Error() string {
	return "natx-sqlite: checkpoint failed"
}

// GoString 业务作用：详细格式化同样保护维护材料。
// 参数说明: 无。
// 返回：固定摘要。
func (e *CheckpointError) GoString() string {
	return e.Error()
}

// LogValue 业务作用：日志不自动遍历维护原原因。
// 参数说明: 无。
// 返回：固定摘要。
func (e *CheckpointError) LogValue() slog.Value {
	return slog.StringValue(e.Error())
}

// Unwrap 业务作用：允许业务显式识别固定失败或取消，不通过错误正文推断维护结果。
// 参数说明: 无。
// 返回：固定原因，nil接收者为nil。
func (e *CheckpointError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Checkpoint 业务作用：由关闭owner显式执行同来源串行WAL维护，实际C调用、策略恢复、采样与日志结束前保留全部责任。
// 参数说明：
// - ctx：维护门、取池、原生与交付共用的原预算，不能携带受管SQL作用域。
// - mode：PASSIVE/FULL/RESTART/TRUNCATE之一，busy是实际未完成事实，不撤销已有提交。
// 返回：实际结果及最终权威/预算成立才交付；CheckpointError保留可能改动和原生完成证据，不自动重试或删除活动WAL。
func (o *DataSourceOwner) Checkpoint(ctx context.Context, mode CheckpointMode) (result *CheckpointResult, err error) {
	return o.maintain(ctx, mode, nil, nil, nil, nil)
}

// maintain 业务作用：让固定checkpoint、只读检查、整批迁移、历史快照与独立备份共用原维护门、连接及真实终态责任，不在日志或取消时提前归还。
// 参数说明：
// - ctx：原独立维护预算。
// - mode：checkpoint固定模式，检查分支不使用它授予其它权限。
// - inspection：检查分支固定的私有报告位置；检查、备份、迁移与历史均为nil才执行checkpoint。
// - backup：固定备份目标及候选责任；非nil时不执行checkpoint或检查分支。
// - history：可选固定SQLx历史读取，不授予迁移写入权，完整快照及收口仍保留原维护责任。
// - migration：可选原冻结整批迁移，只有本分支取得内部历史写入权，仍保留原维护责任。
// 返回：完整成功后由对应包装交付私有报告；内部错误携带原生阶段，公开包装转换为对应固定错误。
func (o *DataSourceOwner) maintain(ctx context.Context, mode CheckpointMode, inspection *DatabaseInspection, backup *backupRequest, history *migrationHistoryRequest, migration *migrationBatchRequest) (result *CheckpointResult, err error) {
	var original *dataSourceState
	if o != nil {
		original = o.state
	}
	started := time.Now()
	var reference *fileReference
	var child *sourceConnection
	var budget dataSourceBudget
	var effects checkpointState
	gate, held, returned, budgetReady := false, false, false, false
	defer func() {
		if reference != nil {
			defer original.finishCall(reference)
		}
		if gate {
			defer func() {
				<-original.maintenance
			}()
		}
		if child != nil {
			defer original.returnNative(child)
			if held {
				defer child.owner.state.finishOperation()
			}
		}
		if backup != nil {
			// 候选锁覆盖终态日志与最终预算复验，随后才清理临时材料并归还原来源责任。
			defer func() {
				cause := backup.publication.finish()
				if cause != nil {
					backup.origin = BackupOriginTarget
				} else if returned && err == nil && budgetReady {
					// 实际目标关闭与文件终态日志也可能阻塞，收口后仍需用原预算决定能否交付。
					cause = sourceBorrowDelivery(original, budget)
				}
				if cause != nil {
					observeBackup(original, cause, backup, &effects)
					err = &CheckpointError{
						NativeCode: effects.code.Load(),
						cause:      cause,
					}
				}
			}()
		}
		observed := false
		defer func() {
			if child != nil && (!returned || !observed) {
				// 维护观察异常先退役原候选；实际原生引用与同文件维护门仍由原defer收口。
				child.owner.StopAdmission()
			}
		}()
		sourceID := uint64(0)
		if original != nil {
			sourceID = original.identity.OwnerID
		}
		if migration != nil {
			observeMigration(sourceID, migration, err, returned)
		} else if history != nil {
			observeMigrationHistory(sourceID, history, err, returned)
		} else if backup != nil {
			observeBackup(original, err, backup, &effects)
		} else if err != nil || !returned {
			observeMaintenance(sourceID, err, &effects, false, inspection != nil)
		} else if inspection != nil {
			fileLogger.Info("SQLite database inspection completed", "operation", "inspection_completed", "source_id", sourceID, "user_version", inspection.UserVersion)
			observeMaintenance(sourceID, nil, &effects, true, inspection != nil)
		} else {
			frames, checkpointed := int64(-1), int64(-1)
			if result.WALFrames != nil {
				frames = int64(*result.WALFrames)
			}
			if result.CheckpointedFrames != nil {
				checkpointed = int64(*result.CheckpointedFrames)
			}
			fileLogger.Info("SQLite checkpoint completed", "operation", "checkpoint_completed", "source_id", sourceID, "mode", mode, "busy", result.Busy, "wal_frames", frames, "checkpointed_frames", checkpointed)
			if result.Busy {
				if decision := maintenanceFaults[1].Failure(); decision.Emit {
					fileLogger.Warn("SQLite checkpoint still busy", "operation", "checkpoint_busy", "source_id", sourceID, "suppressed", decision.Suppressed)
				}
			} else {
				observeMaintenance(sourceID, nil, &effects, true, inspection != nil)
			}
		}
		if returned && err == nil && budgetReady {
			if migration != nil && !migration.executionDeadline.IsZero() {
				budget.deadline = minTime(budget.deadline, migration.executionDeadline)
			}
			if late := sourceBorrowDelivery(original, budget); late != nil {
				result, err = nil, late
				if migration != nil {
					observeMigration(sourceID, migration, late, false)
				} else if history != nil {
					observeMigrationHistory(sourceID, history, late, false)
				} else if backup != nil {
					observeBackup(original, late, backup, &effects)
				} else {
					observeMaintenance(sourceID, late, &effects, false, inspection != nil)
				}
			}
		}
		if err != nil {
			err = &CheckpointError{
				MayHaveChanged: effects.started.Load(),
				Completed:      effects.completed.Load(),
				NativeCode:     effects.code.Load(),
				cause:          err,
			}
		}
		observed = true
	}()
	if original == nil || ctx == nil {
		returned = true
		return nil, ErrDataSourceOptions
	}
	reference, err = original.beginCall()
	if err != nil {
		returned = true
		return nil, refuseTransactionContext(ctx, err)
	}
	// 维护不会随业务事务回滚，先保留原SQL域失败，不能在校验模式或取池时绕过该门禁。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		returned = true
		return nil, cause
	}
	if marked := borrowFromContext(ctx); marked != nil {
		returned = true
		return nil, marked.refuse(ErrBorrowScope)
	}
	if inspection == nil && backup == nil && history == nil && migration == nil && (mode > CheckpointTruncate || original.file.state.readOnly) {
		returned = true
		if mode > CheckpointTruncate {
			return nil, ErrCheckpointMode
		}
		return nil, ErrStatementAuthority
	}
	if history != nil && (history.maximum < 1 || history.maximum > MaxMigrationHistoryRecords) {
		returned = true
		return nil, ErrMigrationHistoryOptions
	}
	if migration != nil {
		if migration.batch == nil {
			returned = true
			return nil, ErrMigrationBatch
		}
		if migration.options.Disabled && migration.options.Apply || migration.options.LockTimeout < time.Millisecond || migration.options.LockTimeout > time.Hour || migration.options.ExecutionTimeout < time.Millisecond || migration.options.ExecutionTimeout > time.Hour {
			returned = true
			return nil, ErrMigrationOptions
		}
		if migration.options.Apply && original.file.state.readOnly {
			returned = true
			return nil, ErrStatementAuthority
		}
	}
	deadline := started.Add(original.options.OperationTimeout)
	if parent, exists := ctx.Deadline(); exists && parent.Before(deadline) {
		deadline = parent
	}
	budget = dataSourceBudget{
		ctx:      ctx,
		done:     ctx.Done(),
		deadline: deadline,
		source:   original,
	}
	budgetReady = true
	if cause := sourceBorrowDelivery(original, budget); cause != nil {
		returned = true
		return nil, cause
	}
	if migration != nil && migration.options.Disabled {
		// 停用仍核对原域、声明、来源及预算并保留日志责任，但不能取得维护门、物理连接或创建历史。
		migration.report = MigrationRunReport{Embedded: len(migration.batch.scripts)}
		returned = true
		return nil, nil
	}
	lockBudget := budget
	if migration != nil {
		migration.lockDeadline = minTime(deadline, started.Add(migration.options.LockTimeout))
		lockBudget.deadline = migration.lockDeadline
	}
	timer := time.NewTimer(max(0, time.Until(lockBudget.deadline)))
	defer timer.Stop()
	select {
	case original.maintenance <- struct{}{}:
		gate = true
	case <-budget.done:
		cause := lockBudget.check()
		returned = true
		if cause != nil {
			return nil, cause
		}
		return nil, context.Canceled
	case <-original.stopped:
		returned = true
		return nil, ErrDataSourceClosed
	case <-timer.C:
		returned = true
		return nil, context.DeadlineExceeded
	}
	if cause := lockBudget.check(); cause != nil {
		returned = true
		return nil, cause
	}
	child, err = original.acquireNative(lockBudget, minTime(lockBudget.deadline, started.Add(original.options.AcquireTimeout)))
	if err != nil {
		returned = true
		return nil, err
	}
	if err = child.owner.state.retainControlCall(); err != nil {
		returned = true
		return nil, err
	}
	held = true
	result, err = original.runMaintenance(child, mode, inspection, backup, history, migration, budget, &effects)
	returned = true
	return result, err
}

// runMaintenance 业务作用：在已保活的原连接上独占固定维护，结束后刷新存储事实，不走业务写压力门禁。
// 参数说明：
// - child：原池登记的唯一逻辑借用。
// - mode：固定维护策略。
// - inspection：检查分支私有报告位置，不授予业务PRAGMA权限。
// - backup：备份分支的固定目标及实际候选责任。
// - history：只读历史分支的固定上限与私有完整报告。
// - migration：整批迁移的原声明、预算及真实提交/回滚阶段。
// - budget：原总预算及来源身份。
// - effects：原实际C调用证据。
// 返回：完整原生结果和后置权威/预算复验；原策略或连续性失证先停止来源，历史不兼容只拒绝快照，busy不升级为文件损坏。
func (s *dataSourceState) runMaintenance(child *sourceConnection, mode CheckpointMode, inspection *DatabaseInspection, backup *backupRequest, history *migrationHistoryRequest, migration *migrationBatchRequest, budget dataSourceBudget, effects *checkpointState) (*CheckpointResult, error) {
	state := child.owner.state
	state.operation <- struct{}{}
	defer func() {
		<-state.operation
	}()
	if err := sourceBorrowDelivery(s, budget); err != nil {
		return nil, err
	}
	nativeBudget := statementBudget{
		ctx:        budget.ctx,
		done:       budget.done,
		deadline:   budget.deadline,
		connection: state,
	}
	var result *CheckpointResult
	var err error
	if migration != nil {
		backend, exists := state.backend.(migrationBackend)
		if !exists {
			return nil, ErrConnectionUnsupported
		}
		err = backend.migrate(migration, nativeBudget, effects)
		if !migration.executionDeadline.IsZero() {
			budget.deadline = minTime(budget.deadline, migration.executionDeadline)
		}
	} else if history != nil {
		backend, exists := state.backend.(migrationHistoryBackend)
		if !exists {
			return nil, ErrConnectionUnsupported
		}
		var report *MigrationHistory
		report, err = backend.migrationHistory(history.maximum, nativeBudget, effects)
		if err == nil {
			history.report = *report
		}
	} else if backup != nil {
		backend, exists := state.backend.(backupBackend)
		if !exists {
			return nil, ErrConnectionUnsupported
		}
		err = backend.backup(backup, nativeBudget, effects)
		if backup.origin == BackupOriginSource && err != nil {
			// 只有原源权威失效等明确证据才保护来源，目标失败与未知归属不能冒充源库损坏。
			s.stop()
		}
	} else if inspection != nil {
		backend, exists := state.backend.(inspectionBackend)
		if !exists {
			return nil, ErrConnectionUnsupported
		}
		var report *DatabaseInspection
		report, err = backend.inspect(nativeBudget, effects)
		if err == nil {
			*inspection = *report
		}
	} else {
		backend, exists := state.backend.(checkpointBackend)
		if !exists {
			return nil, ErrConnectionUnsupported
		}
		result, err = backend.checkpoint(mode, nativeBudget, effects)
	}
	if err != nil {
		if backup == nil && (err == ErrCheckpoint || err == ErrStatementAuthority || err == ErrTransactionContinuity || err == ErrInspection || err == ErrInspectionIntegrity || err == ErrInspectionForeignKey || err == ErrInspectionVersion) {
			// 真实源引擎或策略失败不由另建连接掩盖，先停止来源再交付固定失败。
			s.stop()
		}
		return nil, err
	}
	if err := s.checkStorage(false); err != nil {
		return nil, err
	}
	if err := sourceBorrowDelivery(s, budget); err != nil {
		return nil, err
	}
	return result, nil
}

// observeMaintenance 业务作用：用两个固定门禁保留固定维护的拒绝、busy与恢复，检查成功不伪造checkpoint忙碌解除。
// 参数说明：
// - sourceID：原来源身份。
// - cause：本包固定失败或取消，不查询Error/Is/Unwrap。
// - effects：实际C调用证据，不按日志完成猜测原生阶段。
// - recovered：实际成功且非busy时允许解除原故障窗口。
// - inspection：当前是否检查，检查成功只解除维护失败，不证明checkpoint不再忙碌。
// 返回：取消DEBUG，资格/期限WARN，原生失败ERROR，恢复INFO；无控制锁IO。
func observeMaintenance(sourceID uint64, cause error, effects *checkpointState, recovered, inspection bool) {
	prefix := "checkpoint"
	if inspection {
		prefix = "inspection"
	}
	if recovered {
		for index := range maintenanceFaults {
			if inspection && index == 1 {
				continue
			}
			if decision := maintenanceFaults[index].Recovery(); decision.Emit {
				fileLogger.Info("SQLite subsequent maintenance recovered", "operation", prefix+"_recovered", "source_id", sourceID, "category", index, "suppressed", decision.Suppressed)
			}
		}
		return
	}
	level := slog.LevelError
	if cause == context.Canceled {
		level = slog.LevelDebug
	} else if cause == context.DeadlineExceeded || cause == ErrBorrowScope || cause == ErrBorrowClosed || cause == ErrCheckpointMode || cause == ErrStatementAuthority || cause == ErrDataSourceAcquire || cause == ErrDataSourceClosed || cause == ErrDataSourceCapacity {
		level = slog.LevelWarn
	}
	if decision := maintenanceFaults[0].Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite maintenance rejected", "operation", prefix+"_rejected", "source_id", sourceID, "native_started", effects.started.Load(), "native_completed", effects.completed.Load(), "suppressed", decision.Suppressed)
	}
}
