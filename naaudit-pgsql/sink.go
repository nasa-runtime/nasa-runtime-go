// Package naaudit_pgsql 把结构化审计与业务写加入固定同源PostgreSQL事务，提交与投递由原Source及Outbox承担。
package naaudit_pgsql

import (
	"context"
	"sync/atomic"

	"nasa/naaudit"
	"nasa/nalog"
	outbox "nasa/naoutbox-core"
	store "nasa/naoutbox-pgsql"
	"nasa/natx"
)

var (
	ErrInvalid  = naaudit.ErrInvalid
	ErrCapacity = naaudit.ErrCapacity
)

type Config struct {
	Outbox        *store.PostgreSQLOutbox
	MaxOperations int
}

// PostgreSQLOutboxAuditSink只持有原Outbox的固定副本，所有值副本共享真实审计追加额度。
type PostgreSQLOutboxAuditSink struct {
	state *auditState
}

type auditState struct {
	outbox   store.PostgreSQLOutbox
	identity natx.SourceIdentity
	limit    int64
	active   atomic.Int64
	faults   [3]nalog.EventGate
}

// NewPostgreSQLOutboxAuditSink 业务作用：在接流前冻结已准备的原生Outbox及审计额度，组合现有事务与持久追加责任。
// 参数说明：
// - ctx：独立准备原预算，不接受已有SQL作用域。
// - config：已准备的原PostgreSQL Outbox与1至1024真实并发操作。
// 返回：固定同源审计端；非法、空、取消或已有作用域拒绝，不迁移DDL、创建dispatcher、重取池或关闭借入资源。
func NewPostgreSQLOutboxAuditSink(ctx context.Context, config Config) (*PostgreSQLOutboxAuditSink, error) {
	// 准备与句柄交付须在接流前完成，已有SQL作用域的拒绝也保留原撤权证据。
	if err := natx.RequireIndependentContext(ctx); err != nil {
		if err == context.Canceled || err == context.DeadlineExceeded {
			observePreparation(ctx, 1)
		} else {
			observePreparation(ctx, 0)
		}
		return nil, naaudit.NewAuditWriteError(err)
	}
	if config.Outbox == nil || config.MaxOperations < 1 || config.MaxOperations > 1024 {
		observePreparation(ctx, 0)
		return nil, ErrInvalid
	}
	frozen := *config.Outbox
	identity := frozen.SourceIdentity()
	// 零句柄或其它驱动没有原生同事务追加证据，不能仅按接口形状进入业务写域。
	if identity.Generation == 0 || (identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver") {
		observePreparation(ctx, 0)
		return nil, ErrInvalid
	}
	sink := &PostgreSQLOutboxAuditSink{state: &auditState{
		outbox:   frozen,
		identity: identity,
		limit:    int64(config.MaxOperations),
	}}
	observePreparation(ctx, -1)
	auditLogger.InfoContext(ctx, "PostgreSQL transactional audit prepared", "operation", "prepared", "source_generation", identity.Generation, "max_operations", config.MaxOperations)
	if err := ctx.Err(); err != nil {
		observePreparation(ctx, 1)
		return nil, naaudit.NewAuditWriteError(err)
	}
	return sink, nil
}

// RecordTransactional 业务作用：在原业务事务中追加固定system归因的结构化审计，禁止独立提交回退。
// 参数说明：
// - ctx：已经活跃的原同源业务事务与原总预算。
// - event：已核实并脱敏的不可变审计事实。
// 返回：追加及必要提交通知登记完成为nil，外层仍须提交；任一失败撤销原提交资格，不自动重试或确认输入。
func (s *PostgreSQLOutboxAuditSink) RecordTransactional(ctx context.Context, event *naaudit.AuditEvent) error {
	return s.record(ctx, event, nil)
}

// RecordTransactionalWithContext 业务作用：用宿主已认证的固定租户归因将审计加入同源业务事务。
// 参数说明：
// - ctx：原同源业务事务预算。
// - writeContext：入口已经认证并冻结的租户，不从审计Context推导权限。
// - event：与业务共同提交或回滚的不可变审计事实。
// 返回：本事务内追加完成为nil；零租户声明、非法事件、容量或写入失败使原事务rollback-only。
func (s *PostgreSQLOutboxAuditSink) RecordTransactionalWithContext(ctx context.Context, writeContext outbox.OutboxWriteContext, event *naaudit.AuditEvent) error {
	return s.record(ctx, event, &writeContext)
}

// record 业务作用：共用同源预检、一次映射和真实额度，避免审计失败被忽略后提交缺少事实的局部业务。
// 参数说明：
// - ctx：原业务事务预算。
// - event：调用期间不得改写句柄的冻结审计事件。
// - writeContext：为空使用system，否则使用已经复制的受信租户声明。
// 返回：仅事务内完成结果；原错显式保留，异常退出先锁存原事务失败并保持原panic或Goexit。
func (s *PostgreSQLOutboxAuditSink) record(ctx context.Context, event *naaudit.AuditEvent, writeContext *outbox.OutboxWriteContext) (err error) {
	if s == nil || s.state == nil {
		return naaudit.NewAuditWriteError(reject(ctx, ErrInvalid))
	}
	state := s.state
	accepted, category := false, 0
	interrupted := naaudit.NewAuditWriteError(naaudit.ErrInterrupted)
	err = interrupted
	defer func() {
		if accepted {
			defer state.active.Add(-1)
		}
		if err == interrupted {
			// 映射或原写入异常即使被外层恢复，也不能让先前业务在缺少完整审计时继续提交。
			err = naaudit.NewAuditWriteError(reject(ctx, naaudit.ErrInterrupted))
		}
		state.observe(ctx, err, category)
	}()
	// 非法声明也锁存失败，不能让调用方忽略返回值后提交已经修改的业务。
	if ctx == nil || event == nil || writeContext != nil && writeContext.Tenant() == "" {
		return naaudit.NewAuditWriteError(reject(ctx, ErrInvalid))
	}
	frozen := *event
	// 取消后的审计不开始新的写入，已有业务仍须失去缺少审计时的提交资格。
	if cause := ctx.Err(); cause != nil {
		category = 2
		return naaudit.NewAuditWriteError(reject(ctx, cause))
	}
	// 生成事件身份前即证明原同源事务存在，不能由后续REQUIRED路径另开事务替代业务原子域。
	if cause := state.outbox.RequireTransaction(ctx); cause != nil {
		return naaudit.NewAuditWriteError(reject(ctx, cause))
	}
	// 满额拒绝同样撤销原提交资格，防止容量不足被降格为可以遗漏的关键审计。
	if !state.acquire() {
		category = 1
		return naaudit.NewAuditWriteError(reject(ctx, ErrCapacity))
	}
	accepted = true
	mapped, cause := frozen.IntoOutboxEvent()
	if cause != nil {
		return naaudit.NewAuditWriteError(reject(ctx, cause))
	}
	if cause := ctx.Err(); cause != nil {
		// 随机身份生成仍受原预算约束，取消后不启动新的审计INSERT。
		category = 2
		return naaudit.NewAuditWriteError(reject(ctx, cause))
	}
	if writeContext == nil {
		cause = state.outbox.AppendTransactional(ctx, mapped)
	} else {
		cause = state.outbox.AppendTransactionalWithContext(ctx, *writeContext, mapped)
	}
	if cause != nil {
		return naaudit.NewAuditWriteError(reject(ctx, cause))
	}
	return nil
}

// acquire 业务作用：为实际映射、原SQL、defer和最终日志预留共享审计额度，满额立即拒绝。
// 参数说明: 无。
// 返回：成功预留为true，不建立内部等待者或独立执行者。
func (s *auditState) acquire() bool {
	for {
		active := s.active.Load()
		if active >= s.limit {
			return false
		}
		if s.active.CompareAndSwap(active, active+1) {
			return true
		}
	}
}

// reject 业务作用：在未执行SQL的失败路径也撤销原环境事务提交资格，防止关键审计拒绝被忽略。
// 参数说明：
// - ctx：可能携带活跃事务或独占会话的原context。
// - cause：原拒绝原因，不读取其文本。
// 返回：原原因或同事务rollback-only证据，不取得替代池或创建新根事务。
func reject(ctx context.Context, cause error) error {
	if ctx != nil {
		if _, err := natx.MandatoryConn(ctx); err == nil {
			// 只借原作用域锁存失败；关键审计无法完成时已有业务写也必须失去提交资格。
			return natx.Run(ctx, func(context.Context) error {
				return cause
			})
		}
	}
	return cause
}

// SourceIdentity 业务作用：交付审计端构造时冻结的原Outbox来源身份，供宿主复验固定业务资源。
// 参数说明: 无。
// 返回：原来源描述；空或零值为无效身份，不授予连接或提交控制权。
func (s *PostgreSQLOutboxAuditSink) SourceIdentity() natx.SourceIdentity {
	if s == nil || s.state == nil {
		return natx.SourceIdentity{}
	}
	return s.state.identity
}

// InFlight 业务作用：观察本层尚未实际退出的映射、原追加和最终日志责任，不把内层完成视为外层提交。
// 参数说明: 无。
// 返回：本对象及副本共享的真实操作数；外层业务和COMMIT继续由原Source承担。
func (s *PostgreSQLOutboxAuditSink) InFlight() int64 {
	if s == nil || s.state == nil {
		return 0
	}
	return s.state.active.Load()
}

// String 业务作用：防止普通诊断展开Outbox、来源或审计材料。
// 参数说明: 无。
// 返回：固定审计端类型摘要。
func (s PostgreSQLOutboxAuditSink) String() string {
	return "naaudit_pgsql.PostgreSQLOutboxAuditSink"
}

// GoString 业务作用：详细格式化同样保持原资源和私有运行状态不可见。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s PostgreSQLOutboxAuditSink) GoString() string {
	return s.String()
}

var _ naaudit.TransactionalAuditSink = (*PostgreSQLOutboxAuditSink)(nil)
