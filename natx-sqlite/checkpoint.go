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

var checkpointFaults [2]nalog.EventGate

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
		if err != nil || !returned {
			observeCheckpoint(sourceID, err, &effects, false)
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
				if decision := checkpointFaults[1].Failure(); decision.Emit {
					fileLogger.Warn("SQLite checkpoint still busy", "operation", "checkpoint_busy", "source_id", sourceID, "suppressed", decision.Suppressed)
				}
			} else {
				observeCheckpoint(sourceID, nil, &effects, true)
			}
		}
		if returned && err == nil && budgetReady {
			if late := sourceBorrowDelivery(original, budget); late != nil {
				result, err = nil, late
				observeCheckpoint(sourceID, late, &effects, false)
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
	if mode > CheckpointTruncate || original.file.state.readOnly {
		returned = true
		if mode > CheckpointTruncate {
			return nil, ErrCheckpointMode
		}
		return nil, ErrStatementAuthority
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
	timer := time.NewTimer(max(0, time.Until(deadline)))
	defer timer.Stop()
	select {
	case original.maintenance <- struct{}{}:
		gate = true
	case <-budget.done:
		returned = true
		return nil, context.Canceled
	case <-original.stopped:
		returned = true
		return nil, ErrDataSourceClosed
	case <-timer.C:
		returned = true
		return nil, context.DeadlineExceeded
	}
	if cause := budget.check(); cause != nil {
		returned = true
		return nil, cause
	}
	child, err = original.acquireNative(budget, minTime(deadline, started.Add(original.options.AcquireTimeout)))
	if err != nil {
		returned = true
		return nil, err
	}
	if err = child.owner.state.retainControlCall(); err != nil {
		returned = true
		return nil, err
	}
	held = true
	result, err = original.runCheckpoint(child, mode, budget, &effects)
	returned = true
	return result, err
}

// runCheckpoint 业务作用：在已保活的原连接上独占实际checkpoint，结束后刷新存储事实，不走业务写压力门禁。
// 参数说明：
// - child：原池登记的唯一逻辑借用。
// - mode：固定维护策略。
// - budget：原总预算及来源身份。
// - effects：原实际C调用证据。
// 返回：完整原生结果和后置权威/预算复验；源原生失败先停止来源，busy不升级为文件损坏。
func (s *dataSourceState) runCheckpoint(child *sourceConnection, mode CheckpointMode, budget dataSourceBudget, effects *checkpointState) (*CheckpointResult, error) {
	state := child.owner.state
	state.operation <- struct{}{}
	defer func() {
		<-state.operation
	}()
	if err := sourceBorrowDelivery(s, budget); err != nil {
		return nil, err
	}
	backend, exists := state.backend.(checkpointBackend)
	if !exists {
		return nil, ErrConnectionUnsupported
	}
	result, err := backend.checkpoint(mode, statementBudget{
		ctx:        budget.ctx,
		done:       budget.done,
		deadline:   budget.deadline,
		connection: state,
	}, effects)
	if err != nil {
		if err == ErrCheckpoint || err == ErrStatementAuthority || err == ErrTransactionContinuity {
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

// observeCheckpoint 业务作用：用两个固定门禁保留维护拒绝、busy与恢复，日志不读取宿主错误链。
// 参数说明：
// - sourceID：原来源身份。
// - cause：本包固定失败或取消，不查询Error/Is/Unwrap。
// - effects：实际C调用证据，不按日志完成猜测原生阶段。
// - recovered：实际成功且非busy时允许解除原故障窗口。
// 返回：取消DEBUG，资格/期限WARN，原生失败ERROR，恢复INFO；无控制锁IO。
func observeCheckpoint(sourceID uint64, cause error, effects *checkpointState, recovered bool) {
	if recovered {
		for index := range checkpointFaults {
			if decision := checkpointFaults[index].Recovery(); decision.Emit {
				fileLogger.Info("SQLite subsequent checkpoint recovered", "operation", "checkpoint_recovered", "source_id", sourceID, "category", index, "suppressed", decision.Suppressed)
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
	if decision := checkpointFaults[0].Failure(); decision.Emit {
		fileLogger.Log(context.Background(), level, "SQLite checkpoint rejected", "operation", "checkpoint_rejected", "source_id", sourceID, "native_started", effects.started.Load(), "native_completed", effects.completed.Load(), "suppressed", decision.Suppressed)
	}
}
