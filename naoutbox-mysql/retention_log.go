package naoutbox_mysql

import (
	"errors"

	"github.com/go-sql-driver/mysql"
	"nasa/naoutbox-core"
	"nasa/natx"
)

type retentionError struct {
	cause   error
	outcome int
}

// retentionFailure 业务作用：保存原证据并阻止默认诊断遍历任意宿主错误，不展开业务材料。
// 参数说明：
// - cause：原数据库、归档、控制权或真实关闭证据。
// 返回：安全未确认摘要，不遍历宿主归档错误的方法，不提供自动重试许可。
func retentionFailure(cause error) error {
	return &retentionError{cause: cause}
}

// retentionPersistenceFailure 业务作用：仅在内部删除事务收尾中分类受信SQL证据，保留未知提交与明确行锁竞争的差异。
// 参数说明：
// - cause：内部Session.Transaction的原裁决，不接受归档或宿主回调错误。
// 返回：携带固定分类的安全摘要；外层会话及观察只传递分类，不再次遍历任意错误链。
func retentionPersistenceFailure(cause error) *retentionError {
	failure := &retentionError{cause: cause}
	var transaction *natx.RunError
	if errors.As(cause, &transaction) && transaction.CommitOutcome == natx.CommitUnknown {
		failure.outcome = 1
	} else {
		var database *mysql.MySQLError
		if errors.As(cause, &database) && (database.Number == 1205 || database.Number == 1213) {
			failure.outcome = 2
			if transaction != nil && transaction.RollbackError != nil {
				failure.outcome = 3
			}
		}
	}
	return failure
}

// Error 业务作用：普通错误输出不包含SQL、批准、归档端或原驱动材料。
// 参数说明: 无。
// 返回：固定保留未确认摘要。
func (e *retentionError) Error() string {
	return ErrRetentionBackend.Error()
}

// Unwrap 业务作用：仅供授权宿主显式读取原证据，不主动格式化错误材料。
// 参数说明: 无。
// 返回：原cause，空句柄为nil。
func (e *retentionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：提供保留后端未确认的固定错误分类。
// 参数说明：
// - target：待识别的稳定分类。
// 返回：ErrRetentionBackend时true，其它证据沿原链继续匹配。
func (e *retentionError) Is(target error) bool {
	return target == ErrRetentionBackend || e != nil && (e.outcome == 1 && target == ErrRetentionCommitUnknown || (e.outcome == 2 || e.outcome == 3) && target == ErrRetentionContention)
}

// GoString 业务作用：详细诊断同样不展开原错误材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e retentionError) GoString() string {
	return ErrRetentionBackend.Error()
}

// observe 业务作用：在真实责任仍被占用时记录保留完成、有限拒绝与恢复，日志不持控制锁。
// 参数说明：
// - cause：原轮次裁决，禁止输出正文。
// - category：固定失败、繁忙、调用前取消或争锁类别。
// - report：已确认数量，不含事件、租户或批准材料。
// 返回：完成与争锁INFO，繁忙和锁竞争WARN，未确认ERROR，后续健康INFO恢复；不改变持久事实。
func (s *retentionState) observe(cause error, category int, report naoutbox_core.RetentionRoundReport) {
	if cause == nil && !report.ClaimContended {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				outboxLogger.Info("MySQL retention recovered", "operation", "retention_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Info("MySQL retention round completed", "operation", "retention_complete", "archived", report.Archived, "deleted_dispatched", report.DeletedDispatched, "deleted_dead", report.DeletedDead, "budget_exhausted", report.BudgetExhausted)
		return
	}
	if failure, ok := cause.(*retentionError); ok && failure != nil && failure.outcome == 2 {
		category = 4
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1, 4:
			outboxLogger.Warn("MySQL retention deferred", "operation", "retention_reject", "category", category, "suppressed", event.Suppressed)
		case 2, 3:
			outboxLogger.Info("MySQL retention deferred", "operation", "retention_reject", "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("MySQL retention unconfirmed", "operation", "retention_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
