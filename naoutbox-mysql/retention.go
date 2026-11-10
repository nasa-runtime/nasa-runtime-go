package naoutbox_mysql

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"time"

	"nasa/nalog"
	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrRetentionBusy          = errors.New("naoutbox-mysql: retention round already active")
	ErrRetentionBackend       = errors.New("naoutbox-mysql: retention unconfirmed")
	ErrRetentionAuthority     = errors.New("naoutbox-mysql: retention authority absent")
	ErrRetentionChanged       = errors.New("naoutbox-mysql: retention candidate changed")
	ErrRetentionContention    = errors.New("naoutbox-mysql: retention storage lock contention")
	ErrRetentionCommitUnknown = errors.New("naoutbox-mysql: retention commit acknowledgement uncertain")
)

type RetentionConfig struct {
	Source          TransactionSource
	Sessions        SessionSource
	Policy          *naoutbox_core.OutboxRetentionPolicy
	Archive         naoutbox_core.OutboxArchive
	MaxBatchBytes   int64
	MaxPayloadBytes int
}

// MySQLRetention逐批清理到龄终态，独立持有retention会话锁，不取得投递权威或启动后台工作。
type MySQLRetention struct {
	state *retentionState
}

type retentionState struct {
	sessions     SessionSource
	identity     natx.SourceIdentity
	policy       naoutbox_core.OutboxRetentionPolicy
	archive      naoutbox_core.OutboxArchive
	routing      *channelPolicy
	quotas       *tenantQuotaPolicy
	byteLimit    int64
	payloadLimit int
	active       atomic.Bool
	faults       [5]nalog.EventGate
}

// NewMySQLRetention 业务作用：冻结同源保留执行角色，开放删除前核对完整事件、索引及死信处置事实结构。
// 参数说明：
// - ctx：独立准备预算，不接受SQL作用域。
// - config：原生同代事务与会话来源、不可变策略、借入归档端及1至256MiB批字节和0至1MiB正文上限。
// 返回：只提供显式单轮的执行器；需收据但未配置归档、结构或来源不符均拒绝，不迁移DDL或关闭宿主池。
func NewMySQLRetention(ctx context.Context, config RetentionConfig) (*MySQLRetention, error) {
	// 准备角色不能混入可回滚业务作用域，拒绝也撤销原提交资格，避免形成独立治理的半完成状态。
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observeConfiguration(false)
		return nil, err
	}
	var policy naoutbox_core.OutboxRetentionPolicy
	if config.Policy != nil {
		policy = *config.Policy
	}
	p := policy.Snapshot()
	if !p.Valid || nilSource(config.Source) || dispatchNil(config.Sessions) || config.MaxBatchBytes < 1 || config.MaxBatchBytes > 256<<20 || config.MaxPayloadBytes < 0 || config.MaxPayloadBytes > naoutbox_core.MaxPayloadBytes || (p.ArchiveRequired || p.DeleteDead) && dispatchNil(config.Archive) {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	// 事务与持锁会话必须属于同一原生来源代际，不能按同名来源换池取得独立提交权。
	if identity.Generation == 0 || identity.Driver != "github.com/go-sql-driver/mysql.MySQLDriver" || config.Sessions.Identity() != identity {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	routing, err := frozenChannelRoutes(ctx)
	if err != nil {
		return nil, err
	}
	quotas, err := frozenTenantQuotas(ctx)
	if err != nil {
		return nil, err
	}
	err = config.Source.Run(ctx, func(txCtx context.Context) error {
		conn, err := config.Source.Conn(txCtx)
		if err != nil {
			return err
		}
		if err := validateSchemaWithPolicies(txCtx, conn, routing, quotas, true); err != nil {
			return err
		}
		return validateRetentionSchema(txCtx, conn, p.DeleteDead)
	})
	if err != nil {
		return nil, retentionFailure(err)
	}
	err = config.Sessions.WithSession(ctx, func(_ context.Context, session *natx.Session) error {
		return validateDispatchSessionMode(session, routing.laneMode, quotas)
	})
	if err != nil {
		return nil, retentionFailure(err)
	}
	outboxLogger.Info("MySQL outbox retention prepared", "operation", "retention_prepared", "batch_limit", p.BatchLimit, "archive_required", p.ArchiveRequired, "delete_dead", p.DeleteDead)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &MySQLRetention{state: &retentionState{
		sessions:     config.Sessions,
		identity:     identity,
		policy:       policy,
		archive:      config.Archive,
		routing:      routing,
		quotas:       quotas,
		byteLimit:    config.MaxBatchBytes,
		payloadLimit: config.MaxPayloadBytes,
	}}, nil
}

// RetentionRound 业务作用：在独立原会话中按保留窗口、收据与批准逐批清理，待投递行永不进入候选。
// 参数说明：
// - ctx：本轮原预算，策略上限只会收紧，不延长原期限；须监督完整归档及实际驱动退出。
// - nowMS：本轮统一非负Unix毫秒，所有生命周期窗口均使用同一时刻。
// 返回：已确认归档与删除报告；正常争锁无副作用，错误或Unknown保留此前批次，当前未确认提交不计数且不自动重执。
func (r *MySQLRetention) RetentionRound(ctx context.Context, nowMS int64) (report naoutbox_core.RetentionRoundReport, err error) {
	if r == nil || r.state == nil {
		return report, ErrInvalid
	}
	s := r.state
	started := time.Now()
	err = naoutbox_core.ErrInterrupted
	accepted, category := false, 0
	defer func() {
		if accepted {
			defer s.active.Store(false)
		}
		s.observe(err, category, report)
	}()
	// 独立治理不能加入业务SQL作用域；拒绝必须保留原作用域的撤权，不能以忽略错误继续提交。
	if cause := natx.RequireIndependentContext(ctx); cause != nil {
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			category = 2
		}
		return report, retentionFailure(cause)
	}
	if nowMS < 0 || s.sessions.Identity() != s.identity {
		return report, ErrInvalid
	}
	budget, cause := s.policy.RoundTimeBudget()
	if cause != nil {
		return report, ErrInvalid
	}
	roundCtx, cancel := context.WithDeadline(ctx, started.Add(budget))
	defer cancel()
	// 原归档、SQL或收尾尚未真正结束时拒绝替代轮次，防止同一实例重叠执行治理副作用。
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return report, ErrRetentionBusy
	}
	accepted = true
	persistenceOutcome := 0
	err = s.sessions.WithSession(roundCtx, func(scopeCtx context.Context, session *natx.Session) error {
		if err := validateDispatchSessionMode(session, s.routing.laneMode, s.quotas); err != nil {
			return err
		}
		var claim sql.NullInt64
		// retention与dispatcher使用不同锁域，竞争为0立即让路；请求未知也必须由原会话物理退役收口。
		if err := session.Scan(claimRetention, nil, &claim); err != nil {
			return err
		}
		if !claim.Valid || claim.Int64 != 0 && claim.Int64 != 1 {
			return ErrRetentionAuthority
		}
		if claim.Int64 == 0 {
			report.ClaimContended = true
			category = 3
			return nil
		}
		// 原会话始终弃置，不会把收紧的锁等待配置或控制锁带回业务池。
		if _, err := session.Exec("SET SESSION innodb_lock_wait_timeout=5"); err != nil {
			return err
		}
		cause := s.round(scopeCtx, session, nowMS, &report)
		if failure, ok := cause.(*retentionError); ok && failure != nil {
			persistenceOutcome = failure.outcome
		}
		return cause
	})
	if roundCtx.Err() == context.DeadlineExceeded {
		report.BudgetExhausted = true
	}
	if err != nil {
		// 仅内部删除事务的受信SQL证据可继续核对关闭分类，归档或宿主任意错误不会进入此分支。
		if persistenceOutcome == 2 && errors.Is(err, natx.ErrSessionCleanup) {
			persistenceOutcome = 3
		}
		return report, &retentionError{
			cause:   err,
			outcome: persistenceOutcome,
		}
	}
	return report, nil
}

// round 业务作用：固定本轮时钟与期限，先清理已投递批次，再按独立批准处理死信，收据失败立即停止。
// 参数说明：
// - ctx：原会话总预算。
// - session：已持有retention锁的原连接。
// - nowMS：统一Unix毫秒时刻。
// - report：只登记真实确认的阶段事实。
// 返回：候选清空或步骤间预算耗尽时nil；错误不撤回此前已提交批次，Unknown不能证明当前源行仍在。
func (s *retentionState) round(ctx context.Context, session *natx.Session, nowMS int64, report *naoutbox_core.RetentionRoundReport) error {
	p := s.policy.Snapshot()
	// 两种生命周期先统一观察，再推进删除，防止早期失败掩盖更老的另一类候选。
	for _, dead := range []bool{
		false,
		true,
	} {
		if dead && !p.DeleteDead {
			break
		}
		age := p.DispatchedMinAgeMS
		if dead {
			age = p.DeadMinAgeMS
		}
		// 年龄大于统一时钟意味着没有到龄事件，不能减到负数后交给数据库日期转换。
		if age > nowMS {
			continue
		}
		cutoff := nowMS - age
		var oldest sql.NullInt64
		if err := session.Scan(retentionOldestSQL(dead), []any{
			nowMS,
			cutoff,
		}, &oldest); err != nil {
			return err
		}
		if oldest.Valid {
			if oldest.Int64 < 0 {
				return ErrDispatchCorrupt
			}
			if report.OldestCandidateAgeMS == nil || oldest.Int64 > *report.OldestCandidateAgeMS {
				value := oldest.Int64
				report.OldestCandidateAgeMS = &value
			}
		}
	}
	for _, dead := range []bool{
		false,
		true,
	} {
		if dead && !p.DeleteDead {
			break
		}
		age := p.DispatchedMinAgeMS
		if dead {
			age = p.DeadMinAgeMS
		}
		if age > nowMS {
			continue
		}
		cutoff := nowMS - age
		for {
			if cause := ctx.Err(); cause != nil {
				if cause == context.DeadlineExceeded {
					report.BudgetExhausted = true
					return nil
				}
				return cause
			}
			if err := checkRetentionAuthority(session); err != nil {
				return err
			}
			candidates, err := s.candidates(session, cutoff, dead, p.BatchLimit)
			if err != nil {
				return err
			}
			if len(candidates) == 0 {
				break
			}
			if p.ArchiveRequired || dead {
				for _, candidate := range candidates {
					// 网络归档在SQL事务之外，仍保持原会话权威；每条必须先重查再决定是否幂等写入。
					if err := checkRetentionAuthority(session); err != nil {
						return err
					}
					if _, err := naoutbox_core.ConfirmArchiveReceipt(ctx, candidate.event, s.archive); err != nil {
						return err
					}
					report.Archived++
				}
			}
			if cause := ctx.Err(); cause != nil {
				if cause == context.DeadlineExceeded {
					report.BudgetExhausted = true
					return nil
				}
				return cause
			}
			deleted, err := s.deleteBatch(session, candidates, cutoff, dead)
			if err != nil {
				return err
			}
			// 只有原COMMIT已确认才发布计数；Unknown、回滚或最终观察异常不能凭语句行数冒充已删除。
			if dead {
				report.DeletedDead += uint64(deleted)
			} else {
				report.DeletedDispatched += uint64(deleted)
			}
		}
	}
	return nil
}

// InFlight 业务作用：观察包含真实归档、事务、物理关闭与最终日志的唯一轮次责任。
// 参数说明: 无。
// 返回：当前执行为1，完成或零值为0，不预留后续控制权。
func (r *MySQLRetention) InFlight() int {
	if r != nil && r.state != nil && r.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：默认诊断不展开批准标识、归档端、策略或连接材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MySQLRetention) String() string {
	return "naoutbox_mysql.MySQLRetention"
}

// GoString 业务作用：详细格式化同样保持保留角色材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r MySQLRetention) GoString() string {
	return r.String()
}
