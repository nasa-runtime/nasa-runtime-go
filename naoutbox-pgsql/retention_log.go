package naoutbox_pgsql

import (
	"errors"
	"reflect"

	"nasa/naoutbox-core"
	"nasa/natx"
)

type retentionError struct {
	cause   error
	outcome int
}
type retentionSQLState interface {
	// SQLState 业务作用：读取受信原生驱动的结构化服务端分类，不解析本地化错误正文。
	// 参数说明: 无。
	// 返回：五字符SQLSTATE，不单独声明事务已撤销。
	SQLState() string
}

// retentionFailure 业务作用：保存宿主归档或控制拒绝证据，不遍历任意错误方法或展开原材料。
// 参数说明：
// - cause：原宿主或控制原因。
// 返回：安全摘要及原证据，不提供自动重试许可。
func retentionFailure(cause error) error {
	return &retentionError{cause: cause}
}

// retentionPersistenceFailure 业务作用：仅对内部SQL事务裁决分类未知提交、真实锁拒绝与回滚未确认，避免遍历宿主错误。
// 参数说明：
// - driver：已冻结原生来源类型。
// - cause：内部SQL控制事务的原裁决，不接受归档回调错误。
// 返回：安全固定分类；Unknown优先，锁拒绝伴随回滚或SDK清理未确认仍保留ERROR资格。
func retentionPersistenceFailure(driver string, cause error) *retentionError {
	failure := &retentionError{cause: cause}
	var transaction *natx.RunError
	if errors.As(cause, &transaction) && transaction.CommitOutcome == natx.CommitUnknown {
		failure.outcome = 1
		return failure
	}
	var state retentionSQLState
	if !errors.As(cause, &state) || state == nil {
		return failure
	}
	value := reflect.ValueOf(state)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return failure
	}
	typeOf := reflect.TypeOf(state)
	for typeOf.Kind() == reflect.Pointer {
		typeOf = typeOf.Elem()
	}
	expected := "github.com/lib/pq.Error"
	if driver == "github.com/jackc/pgx/v5/stdlib.Driver" {
		expected = "github.com/jackc/pgx/v5/pgconn.PgError"
	} else if driver != "github.com/lib/pq.Driver" {
		return failure
	}
	if typeOf.PkgPath()+"."+typeOf.Name() != expected {
		return failure
	}
	switch state.SQLState() {
	case "55P03", "40P01", "57014":
		failure.outcome = 2
		if transaction != nil && transaction.RollbackError != nil || errors.Is(cause, natx.ErrDriverCleanup) {
			failure.outcome = 3
		}
	}
	return failure
}

// joinRetentionErrors 业务作用：同时保存正文与释放失败，错误分类只读取已知私有标签，不遍历任意宿主原因。
// 参数说明：
// - first：原轮次结果，可为nil。
// - cleanup：原权威释放结果，可为nil。
// 返回：原失败及释放证据，Unknown保持优先，不撤销任何已确认批次。
func joinRetentionErrors(first, cleanup error) error {
	if first == nil {
		return cleanup
	}
	if cleanup == nil {
		return first
	}
	outcome := 0
	for _, cause := range []error{
		first,
		cleanup,
	} {
		if failure, ok := cause.(*retentionError); ok && failure != nil {
			if failure.outcome == 1 {
				outcome = 1
				break
			}
			if failure.outcome > outcome {
				outcome = failure.outcome
			}
		}
	}
	return &retentionError{
		cause:   errors.Join(first, cleanup),
		outcome: outcome,
	}
}

// Error 业务作用：默认错误输出保持批准、事件、SQL与原驱动材料私有。
// 参数说明: 无。
// 返回：固定未确认摘要。
func (e *retentionError) Error() string {
	return ErrRetentionBackend.Error()
}

// Unwrap 业务作用：只向授权宿主显式暴露原失败，不主动读取其方法。
// 参数说明: 无。
// 返回：原证据，空值为nil。
func (e *retentionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 业务作用：识别保留未确认、提交未知和真实SQL锁拒绝标签。
// 参数说明：
// - target：固定目标分类。
// 返回：匹配标签为true，其它证据由宿主自行沿原链核对。
func (e *retentionError) Is(target error) bool {
	return target == ErrRetentionBackend || e != nil && (e.outcome == 1 && target == ErrRetentionCommitUnknown || (e.outcome == 2 || e.outcome == 3) && target == ErrRetentionContention)
}

// GoString 业务作用：详细格式化不展开原材料。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e retentionError) GoString() string {
	return ErrRetentionBackend.Error()
}

// observe 业务作用：在唯一轮次责任仍保留时记录确认计数、固定拒绝及恢复，日志不持控制锁。
// 参数说明：
// - cause：原裁决，不能格式化宿主错误。
// - category：固定基础设施、繁忙、调用前取消或有效owner竞争类别。
// - report：已确认数量及预算标志，不含业务材料。
// 返回：完成与竞争INFO，可控锁拒绝和繁忙WARN，未知或失权ERROR，健康后INFO恢复。
func (s *retentionState) observe(cause error, category int, report naoutbox_core.RetentionRoundReport) {
	if cause == nil && !report.ClaimContended {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				outboxLogger.Info("PostgreSQL retention recovered", "operation", "retention_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		outboxLogger.Info("PostgreSQL retention round completed", "operation", "retention_complete", "archived", report.Archived, "deleted_dispatched", report.DeletedDispatched, "deleted_dead", report.DeletedDead, "budget_exhausted", report.BudgetExhausted)
		return
	}
	if failure, ok := cause.(*retentionError); ok && failure != nil && failure.outcome == 2 {
		category = 4
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1, 4:
			outboxLogger.Warn("PostgreSQL retention deferred", "operation", "retention_reject", "category", category, "suppressed", event.Suppressed)
		case 2, 3:
			outboxLogger.Info("PostgreSQL retention deferred", "operation", "retention_reject", "category", category, "suppressed", event.Suppressed)
		default:
			outboxLogger.Error("PostgreSQL retention unconfirmed", "operation", "retention_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
