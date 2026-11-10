package nainbox_pgsql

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
	ErrRetentionBusy      = errors.New("nainbox-pgsql: retention round already active")
	ErrRetentionAuthority = errors.New("nainbox-pgsql: retention authority unconfirmed")
	ErrRetentionReceipt   = errors.New("nainbox-pgsql: retention deletion unconfirmed")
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

// PostgreSQLInboxRetention显式清理单个消费者的过期标记，值副本共享一个真实轮次额度。
type PostgreSQLInboxRetention struct {
	state *inboxRetentionState
}

type inboxRetentionState struct {
	sessions SessionSource
	identity natx.SourceIdentity
	active   atomic.Bool
	faults   [5]nalog.EventGate
}

const inboxRetentionLock = "pg_catalog.hashtextextended('nainbox:retention:' || pg_catalog.current_database() || ':' || pg_catalog.current_schema() || ':' || $1, 0)"
const inboxRetentionDelete = `DELETE FROM public.inbox_message
 WHERE consumer_name=$1 AND processed_at_ms<$2 AND ctid IN(
 SELECT ctid FROM public.inbox_message WHERE consumer_name=$1 AND processed_at_ms<$2
 ORDER BY processed_at_ms LIMIT $3)`
const inboxRetentionOwner = `WITH owner_key AS (SELECT ` + inboxRetentionLock + ` AS value)
 SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks p,owner_key k
 WHERE p.locktype='advisory' AND p.granted AND p.mode='ExclusiveLock'
 AND p.pid=pg_catalog.pg_backend_pid() AND p.objsubid=1
 AND p.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
 AND p.classid::BIGINT=((k.value>>32)&4294967295) AND p.objid::BIGINT=(k.value&4294967295))`

// NewPostgreSQLInboxRetention 业务作用：开放清理前核对固定同源事务与独占会话，以及标记表和完整保留索引。
// 参数说明：
// - ctx：独立准备预算，已有SQL作用域拒绝并撤销原提交资格。
// - config：同一原生PostgreSQL来源代际的事务和独占会话能力。
// 返回：显式单轮执行器；非法来源、取消或结构不符拒绝，不迁移DDL、启动后台任务或关闭宿主池。
func NewPostgreSQLInboxRetention(ctx context.Context, config RetentionConfig) (*PostgreSQLInboxRetention, error) {
	// 清理独立提交，不能借用可回滚的业务事务来批准随后不可回滚的删除。
	if err := natx.RequireIndependentContext(ctx); err != nil {
		if err == context.Canceled || err == context.DeadlineExceeded {
			observePreparationCancellation(ctx)
		} else {
			observeConfiguration(ctx, false)
		}
		return nil, core.NewInboxStoreError(err)
	}
	if nilSource(config.Source) || nilSessionSource(config.Sessions) {
		observeConfiguration(ctx, false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" || config.Sessions.Identity() != identity {
		observeConfiguration(ctx, false)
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
		observeConfiguration(ctx, false)
		return nil, core.NewInboxStoreError(err)
	}
	observeConfiguration(ctx, true)
	inboxLogger.InfoContext(ctx, "PostgreSQL inbox retention prepared", "operation", "retention_prepared")
	if err := ctx.Err(); err != nil {
		observePreparationCancellation(ctx)
		return nil, core.NewInboxStoreError(err)
	}
	return &PostgreSQLInboxRetention{state: &inboxRetentionState{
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
func (r *PostgreSQLInboxRetention) RetentionRound(ctx context.Context, consumerName string, policy *core.InboxRetentionPolicy) (report core.InboxRetentionRoundReport, err error) {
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

// retentionSessionRound 业务作用：在独占原生会话中持锁并冻结数据库毫秒截止，以独立提交的有界批次清理。
// 参数说明：
// - ctx：唯一原轮次预算。
// - session：结束后始终实际退役的原会话。
// - consumerName：目标消费命名空间，仅绑定SQL参数。
// - policy：已经冻结且有效的声明快照。
// - report：只追加原驱动已确认完成的删除数。
// 返回：争锁正常返回；SQL、权威、行数或解锁不确认立即停止，不换连接、不重试且保留此前确认数。
func retentionSessionRound(ctx context.Context, session *natx.Session, consumerName string, policy core.InboxRetentionPolicySnapshot, report *core.InboxRetentionRoundReport) error {
	var scopeValid bool
	if err := session.Scan(inboxRetentionScope, nil, &scopeValid); err != nil {
		return err
	}
	if !scopeValid {
		// 固定public表只能使用public的共享锁域，不能因search_path改变而与其它同表清理者错开控制权。
		return ErrSchema
	}
	var claim sql.NullBool
	if err := session.Scan("SELECT pg_catalog.pg_try_advisory_lock("+inboxRetentionLock+")", []any{consumerName}, &claim); err != nil {
		return err
	}
	if !claim.Valid {
		return ErrRetentionAuthority
	}
	if !claim.Bool {
		report.ClaimContended = true
		return nil
	}
	var nowMS int64
	if err := session.Scan("SELECT pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())*1000)::BIGINT", nil, &nowMS); err != nil {
		return err
	}
	if nowMS < 0 {
		return ErrSchema
	}
	// 正保留年龄从非负数据库时钟扣除不会溢出；截止固定后批间推进不得扩大删除集合。
	cutoff := nowMS - policy.ProcessedMinAgeMS
	if cutoff > 0 {
		for {
			if cause := ctx.Err(); cause != nil {
				return cause
			}
			var owned bool
			if err := session.Scan(inboxRetentionOwner, []any{consumerName}, &owned); err != nil {
				return err
			}
			if !owned {
				// 只允许原物理会话的已授予排他锁继续产生副作用，失权不能按别名另取连接。
				return ErrRetentionAuthority
			}
			// 外层再次约束消费身份和年龄，等待行锁期间被更新的标记也不能绕过保留窗口。
			result, err := session.Exec(inboxRetentionDelete, consumerName, cutoff, policy.BatchLimit)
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
			// 原驱动完成autocommit命令及协议收尾才计数；成功回包未知时不重发当前批次。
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
	if err := session.Scan("SELECT pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())*1000)::BIGINT-MIN(processed_at_ms) FROM public.inbox_message WHERE consumer_name=$1", []any{consumerName}, &oldest); err != nil {
		return err
	}
	if oldest.Valid {
		value := oldest.Int64
		report.OldestCandidateAgeMS = &value
	}
	var released bool
	if err := session.Scan("SELECT pg_catalog.pg_advisory_unlock("+inboxRetentionLock+")", []any{consumerName}, &released); err != nil {
		return err
	}
	if !released {
		// 解锁未确认不能继续复用权威，外层必须等原物理连接和驱动清理全部实际退出。
		return ErrRetentionAuthority
	}
	return nil
}

// InFlight 业务作用：观察本执行器及值副本尚未实际结束的会话、物理关闭及最终日志责任。
// 参数说明: 无。
// 返回：真实轮次为1，空值或已实际结束为0；不授予后续清理资格。
func (r *PostgreSQLInboxRetention) InFlight() int {
	if r != nil && r.state != nil && r.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：防止默认诊断展开消费者、来源或私有会话状态。
// 参数说明: 无。
// 返回：固定执行器类型摘要。
func (r PostgreSQLInboxRetention) String() string {
	return "nainbox_pgsql.PostgreSQLInboxRetention"
}

// GoString 业务作用：详细格式化同样隐藏原会话能力和控制状态。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r PostgreSQLInboxRetention) GoString() string {
	return r.String()
}
