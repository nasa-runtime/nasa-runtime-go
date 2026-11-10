package nainbox_mysql

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"reflect"
	"sync/atomic"
	"time"

	core "nasa/nainbox-core"
	"nasa/nalog"
	"nasa/natx"
)

var (
	ErrRetentionBusy      = errors.New("nainbox-mysql: retention round already active")
	ErrRetentionAuthority = errors.New("nainbox-mysql: retention authority unconfirmed")
	ErrRetentionReceipt   = errors.New("nainbox-mysql: retention deletion unconfirmed")
)

// SessionSource必须保持原natx独占物理会话、同步执行及始终退役连接的合同。
type SessionSource interface {
	// WithSession 业务作用：借用独占原生会话并监督全部SQL、物理关闭与观察的实际退出。
	// 参数说明：
	// - ctx：整轮固定预算，不能携带已有SQL作用域。
	// - action：同步完成的会话动作，不得改用其它连接或重复调用。
	// 返回：动作和首次实际关闭均确认时nil；失败不得将可能持锁的连接归还池。
	WithSession(ctx context.Context, action func(context.Context, *natx.Session) error) error
	// Identity 业务作用：证明会话与结构核验使用同一原生来源代际。
	// 参数说明: 无。
	// 返回：不含连接材料的固定来源描述。
	Identity() natx.SourceIdentity
}

type RetentionConfig struct {
	Source   TransactionSource
	Sessions SessionSource
}

// MySQLInboxRetention显式清理单个消费者的过期标记，值副本共享一个真实轮次额度。
type MySQLInboxRetention struct {
	state *inboxRetentionState
}

type inboxRetentionState struct {
	sessions SessionSource
	identity natx.SourceIdentity
	active   atomic.Bool
	faults   [5]nalog.EventGate
}

const inboxRetentionLock = "SHA2(CONCAT('nainbox:retention:', DATABASE(), ':', ?), 256)"

// NewMySQLInboxRetention 业务作用：开放清理前核对固定同源事务与独占会话，以及标记表和完整保留索引。
// 参数说明：
// - ctx：独立准备预算，已有SQL作用域拒绝并撤销原提交资格。
// - config：同一原生MySQL来源代际的事务和独占会话能力。
// 返回：显式单轮执行器；非法来源、取消或结构不符拒绝，不迁移DDL、启动后台任务或关闭宿主池。
func NewMySQLInboxRetention(ctx context.Context, config RetentionConfig) (*MySQLInboxRetention, error) {
	// 清理独立提交，不能借用可回滚的业务事务来批准随后不可回滚的删除。
	if err := natx.RequireIndependentContext(ctx); err != nil {
		if err == context.Canceled || err == context.DeadlineExceeded {
			observePreparationCancellation()
		} else {
			observeConfiguration(false)
		}
		return nil, core.NewInboxStoreError(err)
	}
	if nilSource(config.Source) || nilSessionSource(config.Sessions) {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/go-sql-driver/mysql.MySQLDriver" || config.Sessions.Identity() != identity {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	err := config.Source.Run(ctx, func(txCtx context.Context) error {
		conn, err := config.Source.Conn(txCtx)
		if err != nil {
			return err
		}
		if err := validateSchema(txCtx, conn); err != nil {
			return err
		}
		return validateInboxRetentionIndex(txCtx, conn)
	})
	if err != nil {
		observeConfiguration(false)
		return nil, core.NewInboxStoreError(err)
	}
	observeConfiguration(true)
	inboxLogger.InfoContext(ctx, "MySQL inbox retention prepared", "operation", "retention_prepared")
	if err := ctx.Err(); err != nil {
		observePreparationCancellation()
		return nil, core.NewInboxStoreError(err)
	}
	return &MySQLInboxRetention{state: &inboxRetentionState{
		sessions: config.Sessions,
		identity: identity,
	}}, nil
}

// nilSessionSource 业务作用：在来源方法调用前拒绝接口中的类型化空能力。
// 参数说明：
// - source：宿主提供的独占会话能力。
// 返回：空接口或可空动态值为nil时true，不调用宿主方法。
func nilSessionSource(source SessionSource) bool {
	if source == nil {
		return true
	}
	v := reflect.ValueOf(source)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// RetentionRound 业务作用：独占同一数据库与消费者的原物理会话，按冻结截止逐批清理已提交标记。
// 参数说明：
// - ctx：取池、取锁、SQL、解锁与实际收尾共用的原预算，不得携带SQL作用域。
// - consumerName：与Claim相同的稳定消费命名空间。
// - policy：本轮复制并冻结的重投视界、保留年龄、批次与总预算声明。
// 返回：竞争或已确认删除账目；当前批次响应未知时不计数且不重试，此前已确认删除保留，错误须与报告共同检查。
func (r *MySQLInboxRetention) RetentionRound(ctx context.Context, consumerName string, policy *core.InboxRetentionPolicy) (report core.InboxRetentionRoundReport, err error) {
	started := time.Now()
	var frozen core.InboxRetentionPolicy
	if policy != nil {
		frozen = *policy
	}
	if r == nil || r.state == nil {
		return report, core.NewInboxStoreError(reject(ctx, ErrInvalid))
	}
	s := r.state
	accepted, category := false, 0
	err = natx.ErrSessionInterrupted
	defer func() {
		if accepted {
			defer s.active.Store(false)
		}
		s.observeRetention(ctx, err, category, report)
	}()
	// 即使调用者忽略拒绝，也不能继续提交混入独立清理的原业务作用域。
	if cause := natx.RequireIndependentContext(ctx); cause != nil {
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			category = 2
		}
		return report, core.NewInboxStoreError(cause)
	}
	p := frozen.Snapshot()
	if !p.Valid || core.ValidateKey(consumerName, "retention") != nil || s.sessions.Identity() != s.identity {
		return report, core.NewInboxStoreError(ErrInvalid)
	}
	budget, cause := frozen.RoundTimeBudget()
	if cause != nil {
		return report, core.NewInboxStoreError(cause)
	}
	roundCtx, cancel := context.WithDeadline(ctx, started.Add(budget))
	defer cancel()
	if cause := roundCtx.Err(); cause != nil {
		category = 2
		report.BudgetExhausted = cause == context.DeadlineExceeded
		return report, core.NewInboxStoreError(cause)
	}
	// 日志及物理关闭尚未实际结束时，副本也不能取得替代轮次额度。
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return report, core.NewInboxStoreError(ErrRetentionBusy)
	}
	accepted = true
	var called, replay atomic.Bool
	err = s.sessions.WithSession(roundCtx, func(scopeCtx context.Context, session *natx.Session) error {
		if !called.CompareAndSwap(false, true) {
			replay.Store(true)
			return ErrRetentionReceipt
		}
		return retentionSessionRound(scopeCtx, session, consumerName, p, &report)
	})
	if !called.Load() && err == nil || replay.Load() {
		err = ErrRetentionReceipt
	}
	if roundCtx.Err() == context.DeadlineExceeded {
		report.BudgetExhausted = true
	}
	if !called.Load() && roundCtx.Err() != nil {
		category = 2
	}
	if err != nil {
		return report, core.NewInboxStoreError(err)
	}
	return report, nil
}

// retentionSessionRound 业务作用：在一个可确认autocommit的物理会话中持锁、冻结数据库截止并执行有界批次。
// 参数说明：
// - ctx：唯一原轮次预算。
// - session：结束后始终实际退役的原会话。
// - consumerName：目标消费命名空间，仅绑定SQL参数。
// - policy：已冻结且有效的声明快照。
// - report：只追加已收到成功响应的删除数。
// 返回：争锁或步骤间预算耗尽可正常返回；SQL、权威、行数或解锁不确认立即停止，不换连接或重试。
func retentionSessionRound(ctx context.Context, session *natx.Session, consumerName string, policy core.InboxRetentionPolicySnapshot, report *core.InboxRetentionRoundReport) error {
	var autocommit int
	var client, connection, results string
	if err := session.Scan("SELECT @@autocommit,@@character_set_client,@@character_set_connection,@@character_set_results", nil, &autocommit, &client, &connection, &results); err != nil {
		return err
	}
	if autocommit != 1 || client != "utf8mb4" || connection != "utf8mb4" || results != "utf8mb4" {
		// 未提交的DELETE不能计为已删除；字符转换也不能改变消费者对应的控制锁身份。
		return ErrSchema
	}
	var claim sql.NullInt64
	if err := session.Scan("SELECT GET_LOCK("+inboxRetentionLock+", 0)", []any{consumerName}, &claim); err != nil {
		return err
	}
	if !claim.Valid || claim.Int64 != 0 && claim.Int64 != 1 {
		return ErrRetentionAuthority
	}
	if claim.Int64 == 0 {
		report.ClaimContended = true
		return nil
	}
	var cutoff sql.NullString
	// 极大年龄不能乘法溢出或变成较新的截止；超出数据库日期下界时只统计，不删除。
	if policy.ProcessedMinAgeMS <= math.MaxInt64/1000 {
		if err := session.Scan("SELECT DATE_FORMAT(CURRENT_TIMESTAMP(6) - INTERVAL ? MICROSECOND, '%Y-%m-%d %H:%i:%s.%f')", []any{policy.ProcessedMinAgeMS * 1000}, &cutoff); err != nil {
			return err
		}
	}
	if cutoff.Valid {
		for {
			if cause := ctx.Err(); cause != nil {
				return cause
			}
			var owner sql.NullInt64
			if err := session.Scan("SELECT IS_USED_LOCK("+inboxRetentionLock+")=CONNECTION_ID(),@@autocommit", []any{consumerName}, &owner, &autocommit); err != nil {
				return err
			}
			if !owner.Valid || owner.Int64 != 1 || autocommit != 1 {
				// 每批副作用前复验同会话控制权，失权或事务模式变化立即停止后续删除。
				return ErrRetentionAuthority
			}
			result, err := session.Exec("DELETE FROM inbox_message WHERE consumer_name = ? AND processed_at < ? ORDER BY processed_at LIMIT ?", consumerName, cutoff.String, policy.BatchLimit)
			if err != nil {
				return err
			}
			deleted, err := result.RowsAffected()
			if err != nil {
				return errors.Join(ErrRetentionReceipt, err)
			}
			if deleted < 0 || deleted > int64(policy.BatchLimit) {
				return ErrRetentionReceipt
			}
			// autocommit成功回包才证明本批持久删除，响应未知不计数，也不能据此重放SQL。
			if uint64(deleted) > math.MaxUint64-report.Deleted {
				report.Deleted = math.MaxUint64
			} else {
				report.Deleted += uint64(deleted)
			}
			if deleted < int64(policy.BatchLimit) {
				break
			}
		}
	}
	var oldest sql.NullInt64
	if err := session.Scan("SELECT TIMESTAMPDIFF(MICROSECOND, MIN(processed_at), CURRENT_TIMESTAMP(6)) DIV 1000 FROM inbox_message WHERE consumer_name = ?", []any{consumerName}, &oldest); err != nil {
		return err
	}
	if oldest.Valid {
		value := oldest.Int64
		report.OldestCandidateAgeMS = &value
	}
	var released sql.NullInt64
	if err := session.Scan("SELECT RELEASE_LOCK("+inboxRetentionLock+")", []any{consumerName}, &released); err != nil {
		return err
	}
	if !released.Valid || released.Int64 != 1 {
		// 不确认解锁时不能续接新工作，外层必须等待原物理连接退役而非将其回池。
		return ErrRetentionAuthority
	}
	return nil
}

// InFlight 业务作用：观察本执行器及值副本尚未实际结束的会话、物理关闭及最终日志责任。
// 参数说明: 无。
// 返回：真实轮次为1，空值或已实际结束为0；不授予后续清理资格。
func (r *MySQLInboxRetention) InFlight() int {
	if r != nil && r.state != nil && r.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：防止默认诊断展开消费者、来源或私有会话状态。
// 参数说明: 无。
// 返回：固定执行器类型摘要。
func (r MySQLInboxRetention) String() string {
	return "nainbox_mysql.MySQLInboxRetention"
}

// GoString 业务作用：详细格式化同样隐藏原会话能力和控制状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MySQLInboxRetention) GoString() string {
	return r.String()
}
