package natx

import (
	"context"
	"database/sql"
	"math"
	"time"
)

// acquireSQLConnection 业务作用：在实际SDK取池边界统一冻结报告与完整统计，避免把后续SQL、清理或日志时间记入等待。
// 参数说明：
// - ctx：原取池预算，不延长或替换context。
// - db：由原来源作用域冻结的实际池。
// - source：已经取得原容量的实际来源，默认入口在不观察时可为nil。
// - purpose：调用方已经验证的固定取池用途。
// - report：可选本次原取池报告。任何观测与通知都停用时直接使用原 SDK。
// - observer：可选同原来源完整等待域，缺失时使用来源已冻结的共享观测。
// 返回：原连接、原SDK错误与报告分类使用的原context错误；统计及报告共用一次SDK终点，异常沿原栈传播且在SDK实际退出后记Cancelled。
func acquireSQLConnection(ctx context.Context, db *sql.DB, source *sourceState, purpose ConnectionPurpose, report *ConnectionAcquireReport, observer *connectionWaitObserverState) (conn *sql.Conn, err error, contextErr error) {
	var alert *connectionAcquireAlertState
	if source != nil {
		alert = source.acquireAlert
		if observer == nil {
			observer = source.waitObserver
		}
	}
	if report == nil && observer == nil && alert == nil {
		conn, err = db.Conn(ctx)
		return conn, err, nil
	}
	var cell *connectionWaitObservationCell
	if observer != nil {
		// 完整统计必须跟随实际原Source，不能把同名来源或默认池的等待合并进其它权限域。
		index, valid := connectionWaitObservationIndex(ConnectionWaitAcquire, purpose)
		if !valid || source == nil || observer.source != source {
			return nil, ErrConnectionWaitObservationInvalid, nil
		}
		cell = &observer.cells[index]
		cell.mu.Lock()
		if cell.open == math.MaxUint64 {
			// 在途无法继续表示时不执行SDK，避免完成归还使实际责任计数失真。
			cell.mu.Unlock()
			return nil, ErrConnectionWaitObservationInvalid, nil
		}
		cell.open++
		cell.mu.Unlock()
	}
	var started time.Time
	finished := false
	defer func() {
		if cell != nil && !finished {
			finishConnectionWaitObservation(cell, ConnectionAcquireCancelled, time.Since(started))
		}
	}()
	if report != nil {
		*report = ConnectionAcquireReport{
			Observed: true,
			Source:   source.identity,
			Purpose:  purpose,
			Outcome:  ConnectionAcquireOther,
		}
	}
	started = time.Now()
	conn, err = db.Conn(ctx)
	// SDK返回时立即固定唯一终点，后续ctx.Err、保护、清理证据和日志不进入时长。
	elapsed := time.Since(started)
	outcome := ConnectionAcquireOK
	if err != nil {
		outcome = ConnectionAcquireOther
		contextErr = ctx.Err()
		switch contextErr {
		case context.DeadlineExceeded:
			outcome = ConnectionAcquireTimeout
		case context.Canceled:
			outcome = ConnectionAcquireCancelled
		}
	}
	if report != nil {
		report.Duration, report.Outcome = elapsed, outcome
	}
	if cell != nil {
		finishConnectionWaitObservation(cell, outcome, elapsed)
	}
	finished = true
	if alert != nil && outcome == ConnectionAcquireTimeout {
		// 完整等待事实先发布，再非阻塞生产通知；队列拥塞或停机不能改变原SDK错误或来源清理责任。
		alert.notifyAcquireTimeout(purpose, elapsed)
	}
	return conn, err, contextErr
}
