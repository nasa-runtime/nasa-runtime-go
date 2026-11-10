package naoutbox_pgsql

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"sync/atomic"
	"time"

	"nasa/nalog"
	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrRetentionBusy          = errors.New("naoutbox-pgsql: retention round already active")
	ErrRetentionBackend       = errors.New("naoutbox-pgsql: retention unconfirmed")
	ErrRetentionAuthority     = errors.New("naoutbox-pgsql: retention authority absent")
	ErrRetentionChanged       = errors.New("naoutbox-pgsql: retention candidate changed")
	ErrRetentionContention    = errors.New("naoutbox-pgsql: retention storage lock contention")
	ErrRetentionCommitUnknown = errors.New("naoutbox-pgsql: retention commit acknowledgement uncertain")
	ErrRetentionEntropy       = errors.New("naoutbox-pgsql: retention owner identity unavailable")
	ErrRetentionExhausted     = errors.New("naoutbox-pgsql: retention fencing token exhausted")
)

type RetentionConfig struct {
	Source          TransactionSource
	Policy          *naoutbox_core.OutboxRetentionPolicy
	Archive         naoutbox_core.OutboxArchive
	MaxBatchBytes   int64
	MaxPayloadBytes int
}

// PostgreSQLRetention在独立retention角色下推进终态归档及删除，不持有投递owner或启动后台工作。
type PostgreSQLRetention struct{ state *retentionState }

type retentionState struct {
	source       TransactionSource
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

// NewPostgreSQLRetention 业务作用：冻结原生来源、保留声明与归档端，开放清理前核对事件、独立owner及处置事实结构。
// 参数说明：
// - ctx：独立准备的原预算，不接纳普通事务或会话context。
// - config：原生pq或pgx来源、不可变策略、借入归档和1至256MiB批字节及0至1MiB正文上限。
// 返回：无后台工作的显式执行器；结构、初始化、来源或归档不自洽拒绝，不DDL或取得池关闭权。
func NewPostgreSQLRetention(ctx context.Context, config RetentionConfig) (*PostgreSQLRetention, error) {
	// 准备角色不能混入业务事务，拒绝也撤销原活跃作用域，避免回滚后留下独立治理资格。
	if err := natx.RequireIndependentContext(ctx); err != nil {
		observeConfiguration(false)
		return nil, err
	}
	var policy naoutbox_core.OutboxRetentionPolicy
	if config.Policy != nil {
		policy = *config.Policy
	}
	p := policy.Snapshot()
	if nilSource(config.Source) || !p.Valid || config.MaxBatchBytes < 1 || config.MaxBatchBytes > 256<<20 || config.MaxPayloadBytes < 0 || config.MaxPayloadBytes > naoutbox_core.MaxPayloadBytes || (p.ArchiveRequired || p.DeleteDead) && nilRetentionArchive(config.Archive) {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	// 来源代际与原生方言共同约束本角色，不能按同名来源回退到另一数据库事务域。
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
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
	s := &retentionState{
		source:       config.Source,
		identity:     identity,
		policy:       policy,
		archive:      config.Archive,
		routing:      routing,
		quotas:       quotas,
		byteLimit:    config.MaxBatchBytes,
		payloadLimit: config.MaxPayloadBytes,
	}
	if err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validateSchemaWithPolicies(txCtx, conn, routing, quotas, true); err != nil {
			return err
		}
		if err := validateOwnerSchema(txCtx, conn); err != nil {
			return err
		}
		return validateRetentionSchema(txCtx, conn, p.DeleteDead)
	}); err != nil {
		return nil, err
	}
	outboxLogger.Info("PostgreSQL outbox retention prepared", "operation", "retention_prepared", "batch_limit", p.BatchLimit, "archive_required", p.ArchiveRequired, "delete_dead", p.DeleteDead)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &PostgreSQLRetention{state: s}, nil
}

// nilRetentionArchive 业务作用：在任何材料移交前拒绝空归档接口及类型化空实例。
// 参数说明：
// - archive：宿主借入归档端。
// 返回：空值为true，不调用宿主方法。
func nilRetentionArchive(archive naoutbox_core.OutboxArchive) bool {
	if archive == nil {
		return true
	}
	value := reflect.ValueOf(archive)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

// run 业务作用：把内部SQL控制动作放在原来源事务，收紧实际语句和行锁期限，提交确认前不交付控制事实。
// 参数说明：
// - ctx：原轮次剩余预算或独立准备期限。
// - action：只包含内部SQL及实际结果关闭，不接收归档或任意宿主回调。
// 返回：原事务裁决与固定安全分类；不会重新取其它来源或重试未知提交。
func (s *retentionState) run(ctx context.Context, action func(context.Context, natx.DBTX) error) error {
	if s.source.Identity() != s.identity {
		return ErrInvalid
	}
	err := s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		if err := boundRetentionTransaction(txCtx, conn); err != nil {
			return err
		}
		return action(txCtx, conn)
	})
	if err != nil {
		return retentionPersistenceFailure(s.identity.Driver, err)
	}
	return nil
}

// boundRetentionTransaction 业务作用：只收紧当前事务的锁和语句预算，保留宿主已有更严格期限，避免清理反压业务。
// 参数说明：
// - ctx：当前原事务预算。
// - conn：原来源事务连接。
// 返回：本地设置确认才nil；期限耗尽拒绝新语句，所有配置随原提交或回滚解除。
func boundRetentionTransaction(ctx context.Context, conn natx.DBTX) error {
	remaining := int64(5000)
	if deadline, ok := ctx.Deadline(); ok {
		left := time.Until(deadline)
		if left <= 0 {
			return context.DeadlineExceeded
		}
		remaining = left.Milliseconds()
		if left%time.Millisecond != 0 {
			remaining++
		}
		if remaining > 2147483647 {
			remaining = 2147483647
		}
	}
	lock := min(remaining, int64(5000))
	_, err := conn.ExecContext(ctx, `SELECT set_config('lock_timeout',LEAST(NULLIF((EXTRACT(EPOCH FROM current_setting('lock_timeout')::interval)*1000)::BIGINT,0),$1::BIGINT)::TEXT||'ms',true),
 set_config('statement_timeout',LEAST(NULLIF((EXTRACT(EPOCH FROM current_setting('statement_timeout')::interval)*1000)::BIGINT,0),$2::BIGINT)::TEXT||'ms',true)`, strconv.FormatInt(lock, 10), strconv.FormatInt(remaining, 10))
	return err
}

// RetentionRound 业务作用：以独立retention角色及原fencing token逐批处理到龄终态，只计已确认归档与删除。
// 参数说明：
// - ctx：完整单轮原预算，策略只会收紧期限，调用者须监督真实归档与驱动收尾。
// - nowMS：统一非负Unix毫秒时钟，不随批次重新采样。
// 返回：正常竞争及步骤间期限耗尽报告；失败保留此前提交事实，Unknown不计当前批次，不盲目重执。
func (r *PostgreSQLRetention) RetentionRound(ctx context.Context, nowMS int64) (report naoutbox_core.RetentionRoundReport, err error) {
	if r == nil || r.state == nil {
		return report, ErrInvalid
	}
	s := r.state
	started := time.Now()
	accepted, category := false, 0
	err = naoutbox_core.ErrInterrupted
	defer func() {
		if accepted {
			defer s.active.Store(false)
		}
		s.observe(err, category, report)
	}()
	// 治理必须独立于业务事务，作用域拒绝同时撤销原提交资格，不能在忽略错误后提交局部意图。
	if cause := natx.RequireIndependentContext(ctx); cause != nil {
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			category = 2
		}
		return report, retentionFailure(cause)
	}
	if nowMS < 0 || s.source.Identity() != s.identity {
		return report, ErrInvalid
	}
	budget, cause := s.policy.RoundTimeBudget()
	if cause != nil {
		return report, ErrInvalid
	}
	roundCtx, cancel := context.WithDeadline(ctx, started.Add(budget))
	defer cancel()
	// 原轮次未真实退出时拒绝替代执行，防止归档、删除与仍在途的收尾责任重叠。
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return report, ErrRetentionBusy
	}
	accepted = true
	claim, cause := s.claim(roundCtx)
	if cause != nil {
		if roundCtx.Err() == context.DeadlineExceeded {
			report.BudgetExhausted = true
		}
		return report, cause
	}
	if claim.token == 0 {
		category = 3
		report.ClaimContended = true
		return report, nil
	}
	finished := false
	defer func() {
		// 原轮次结束后仅释放已确认授予的自身token；预算耗尽保留租约到期门禁，不建立额外清理期限。
		// panic或Goexit不再启动新的SQL释放，防止收尾异常掩盖原异常；原租约到期仍会封闭旧权威。
		if finished && roundCtx.Err() == nil {
			if releaseErr := s.release(roundCtx, claim); releaseErr != nil {
				err = joinRetentionErrors(err, releaseErr)
			}
		}
		if roundCtx.Err() == context.DeadlineExceeded {
			report.BudgetExhausted = true
		}
	}()
	err = s.round(roundCtx, claim, nowMS, &report)
	finished = true
	return report, err
}

// round 业务作用：在每次归档前复验原owner，以短事务领取有界生命周期前缀，再原子提交对应删除与处置事实。
// 参数说明：
// - ctx：本轮固定期限。
// - claim：已经确认提交的原retention权威。
// - nowMS：统一时钟。
// - report：只累计真实确认事实的目标。
// 返回：候选清空或步骤间deadline耗尽时nil；其它拒绝停止推进，不能从错误推断源行仍在。
func (s *retentionState) round(ctx context.Context, claim retentionClaim, nowMS int64, report *naoutbox_core.RetentionRoundReport) error {
	p := s.policy.Snapshot()
	dispatchedBefore, deadBefore := int64(-1), int64(-1)
	if p.DispatchedMinAgeMS <= nowMS {
		dispatchedBefore = nowMS - p.DispatchedMinAgeMS
	}
	if p.DeleteDead && p.DeadMinAgeMS <= nowMS {
		deadBefore = nowMS - p.DeadMinAgeMS
	}
	oldest, err := s.oldest(ctx, claim, dispatchedBefore, deadBefore)
	if err != nil {
		return err
	}
	if oldest.Valid {
		if oldest.Int64 < 0 || oldest.Int64 > nowMS {
			return ErrDispatchCorrupt
		}
		age := nowMS - oldest.Int64
		report.OldestCandidateAgeMS = &age
	}
	for {
		if cause := ctx.Err(); cause != nil {
			if cause == context.DeadlineExceeded {
				report.BudgetExhausted = true
				return nil
			}
			return retentionFailure(cause)
		}
		items, err := s.candidates(ctx, claim, dispatchedBefore, deadBefore, p.BatchLimit)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}
		for _, row := range items {
			if !p.ArchiveRequired && !row.dead {
				continue
			}
			// 外部归档不持数据库行锁，只有原权威复验事务已确认提交才允许移交这一事件。
			if err := s.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
				return ensureRetentionOwner(txCtx, conn, claim)
			}); err != nil {
				return err
			}
			if _, err := naoutbox_core.ConfirmArchiveReceipt(ctx, row.event, s.archive); err != nil {
				return retentionFailure(err)
			}
			report.Archived++
		}
		if cause := ctx.Err(); cause != nil {
			if cause == context.DeadlineExceeded {
				report.BudgetExhausted = true
				return nil
			}
			return retentionFailure(cause)
		}
		dispatched, dead, err := s.deleteBatch(ctx, claim, items, dispatchedBefore, deadBefore, nowMS)
		if err != nil {
			return err
		}
		// 短事务COMMIT确认先于计数发布；后续释放失败、取消或日志异常不能撤销既有批次。
		report.DeletedDispatched += uint64(dispatched)
		report.DeletedDead += uint64(dead)
	}
}

// InFlight 业务作用：观察包含真实归档、SQL提交回滚、原owner释放及最终日志的唯一轮次责任。
// 参数说明: 无。
// 返回：执行中为1，实际退出或零值为0，不预留下一轮权威。
func (r *PostgreSQLRetention) InFlight() int {
	if r != nil && r.state != nil && r.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：默认格式化不展开owner、批准、归档端或来源材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r PostgreSQLRetention) String() string {
	return "naoutbox_pgsql.PostgreSQLRetention"
}

// GoString 业务作用：详细格式化保持相同材料边界。
// 参数说明: 无。
// 返回：固定安全摘要。
func (r PostgreSQLRetention) GoString() string {
	return r.String()
}
