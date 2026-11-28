package napp

import (
	"context"

	"nasa/naaudit"
	mysql "nasa/naaudit-mysql"
	pgsql "nasa/naaudit-pgsql"
	outbox "nasa/naoutbox-core"
	mysqlbox "nasa/naoutbox-mysql"
	pgsqlbox "nasa/naoutbox-pgsql"
	"nasa/natx"
)

// AuditSinksInitializer 是应用事务审计资源的固定初始化器名称。
const AuditSinksInitializer = "audit-sinks"

const defaultAuditOperations = 64

type namedAuditSink interface {
	naaudit.TransactionalAuditSink
	RecordTransactionalWithContext(context.Context, outbox.OutboxWriteContext, *naaudit.AuditEvent) error
}

// ManagedAuditSink 可在固定应用的同源业务事务中记录审计，原 SQL 来源仍由宿主持有。
type ManagedAuditSink struct {
	gate   *Gate
	handle Handle[namedAuditSink]
}

// installAuditSinks 业务作用：在接流前校验各原 SQL 来源及其 Outbox 结构，然后登记可排干的审计资源。
// 参数说明：
// - ctx：本应用的完整启动预算。
// - scope：初始化器的资源登记和原 SQL 依赖权限。
// - plans：已经验证的启用目录。
// 返回：全部登记才成功。原来源、表结构或资源不匹配时中止启动，已登记资源随原应用回收。
func installAuditSinks(ctx context.Context, scope *Scope, plans []auditSinkSpec) error {
	for _, plan := range plans {
		handle, err := Lookup[SQLTransactions](scope, plan.source, SQLTransactionsResource)
		if err != nil {
			return err
		}
		source, err := BindSQLTransactions(ctx, handle)
		if err != nil {
			return err
		}
		if source.Identity().Name != plan.source {
			// 名称相同的目录声明不能替换实际 SQL 事务域，避免把审计追加到错误来源。
			return ErrAuditSinkPlan
		}
		sink, err := plan.prepare(ctx, source)
		if err != nil {
			return err
		}
		if err := RegisterInitializerResource(scope, plan.name, sink); err != nil {
			return err
		}
	}
	return nil
}

// prepare 业务作用：为原 SQL 事务域建立对应驱动的原生 Outbox 和事务审计适配器。
// 参数说明：
// - ctx：只读表结构校验及审计准备的启动预算。
// - source：已经绑定的原名 SQL 事务能力。
// 返回：可登记的写入能力。构造会验证实际 schema，失败不发布句柄，不创建表或启动 dispatcher。
func (p auditSinkSpec) prepare(ctx context.Context, source *SQLTransactionBinding) (namedAuditSink, error) {
	switch p.driver {
	case "mysql":
		store, err := mysqlbox.NewMySQLOutbox(ctx, mysqlbox.Config{
			Source:          source,
			MaxOperations:   defaultAuditOperations,
			MaxPayloadBytes: outbox.MaxPayloadBytes,
		})
		if err != nil {
			return nil, err
		}
		return mysql.NewMySQLOutboxAuditSink(ctx, mysql.Config{
			Outbox:        store,
			MaxOperations: defaultAuditOperations,
		})
	case "pgsql":
		store, err := pgsqlbox.NewPostgreSQLOutbox(ctx, pgsqlbox.Config{
			Source:          source,
			MaxOperations:   defaultAuditOperations,
			MaxPayloadBytes: outbox.MaxPayloadBytes,
		})
		if err != nil {
			return nil, err
		}
		return pgsql.NewPostgreSQLOutboxAuditSink(ctx, pgsql.Config{
			Outbox:        store,
			MaxOperations: defaultAuditOperations,
		})
	default:
		return nil, ErrAuditSinkPlan
	}
}

// AuditSink 业务作用：在已开放应用中取得指定名称的同源事务审计入口。
// 参数说明：
// - name：启动时启用的确切名称。
// 返回：固定原应用与原资源的业务句柄，关闭或名称不匹配时拒绝。
func (a *Application) AuditSink(name string) (*ManagedAuditSink, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := lookupReadyInitializerHandle[namedAuditSink](a, AuditSinksInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedAuditSink{
		gate:   a.gate,
		handle: handle,
	}, nil
}

// LookupAuditSink 业务作用：为声明审计依赖的初始化器绑定其原应用的事务审计。
// 参数说明：
// - scope：当前初始化阶段，必须显式依赖 AuditSinksInitializer。
// - name：启动时启用的确切名称。
// 返回：可在应用接流后使用的句柄，未声明依赖或名称未登记时拒绝。
func LookupAuditSink(scope *Scope, name string) (*ManagedAuditSink, error) {
	if !validNamedStoreName(name) {
		return nil, ErrResourceInvalid
	}
	handle, err := LookupInitializerResource[namedAuditSink](scope, AuditSinksInitializer, name)
	if err != nil {
		return nil, err
	}
	return &ManagedAuditSink{
		gate:   scope.gate,
		handle: handle,
	}, nil
}

// RecordTransactional 业务作用：将当前审计事实追加到原同源业务事务，归因采用审计适配器的系统身份。
// 参数说明：
// - ctx：原同源事务的上下文和总预算。
// - event：已经核实与脱敏的审计事实。
// 返回：成功表示事务内完成追加。外层决定提交；无法审计时锁存原事务失败，禁止留下缺审计的部分写入。
func (s *ManagedAuditSink) RecordTransactional(ctx context.Context, event *naaudit.AuditEvent) error {
	return s.record(ctx, func(sink namedAuditSink) error {
		return sink.RecordTransactional(ctx, event)
	})
}

// RecordTransactionalWithContext 业务作用：让已经认证的租户在原同源事务记录审计事实。
// 参数说明：
// - ctx：原同源事务的上下文和总预算。
// - writeContext：宿主认证并冻结的租户归因。
// - event：已经核实与脱敏的审计事实。
// 返回：成功表示事务内追加，失败或缺少审计资格使原事务不能提交。
func (s *ManagedAuditSink) RecordTransactionalWithContext(ctx context.Context, writeContext outbox.OutboxWriteContext, event *naaudit.AuditEvent) error {
	return s.record(ctx, func(sink namedAuditSink) error {
		return sink.RecordTransactionalWithContext(ctx, writeContext, event)
	})
}

// record 业务作用：将审计写入整个过程留在原应用可排干的调用范围，保留实际 SQL 后端裁决。
// 参数说明：
// - ctx：正在进行的业务事务与原操作预算。
// - action：同步调用原审计适配器的方法，不取得来源关闭权。
// 返回：沿原审计结果；应用或资源拒绝时，记入已有事务的失败原因。
func (s *ManagedAuditSink) record(ctx context.Context, action func(namedAuditSink) error) error {
	if s == nil || s.gate == nil {
		return rejectManagedAudit(ctx, ErrClosed)
	}
	admitted := false
	err := s.handle.Use(ctx, func(sink namedAuditSink) error {
		// 先保留清理链可追踪的原借用，再在停机门禁内裁决是否允许开始事务审计。
		if err := s.gate.Admit(func() error {
			return nil
		}); err != nil {
			return err
		}
		admitted = true
		return action(sink)
	})
	if err != nil && !admitted {
		return rejectManagedAudit(ctx, err)
	}
	return err
}

// rejectManagedAudit 业务作用：在尚未进入 SQL 适配器的拒绝路径，也撤销已有事务的提交资格。
// 参数说明：
// - ctx：可能携带原业务事务的上下文。
// - cause：本次拒绝的固定原因。
// 返回：保留原失败和现有事务裁决，不打开替代来源或使用独立事务。
func rejectManagedAudit(ctx context.Context, cause error) error {
	if ctx != nil {
		if _, err := natx.MandatoryConn(ctx); err == nil {
			// 原写入端未能记录审计，借用原事务锁存失败，即使调用方忽略返回值也不能提交。
			cause = natx.Run(ctx, func(context.Context) error {
				return cause
			})
		}
	}
	return naaudit.NewAuditWriteError(cause)
}
