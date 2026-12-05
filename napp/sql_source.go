package napp

import (
	"context"
	"errors"
	"strings"

	"nasa/nalog"
	"nasa/natx"
)

const SQLTransactionsResource = "transactions"

var (
	ErrSQLSourcePoolPanic = errors.New("napp: SQL pool close panicked")
	ErrSQLSourcePoolExit  = errors.New("napp: SQL pool close exited abnormally")
	sqlSourcePlanFault    nalog.EventGate
)

// SQLSourceOptions绑定宿主已经配置的独立池，CloseDB仅在明确移交独占池所有权时启用。
type SQLSourceOptions struct {
	Source           natx.SourceConfig
	CloseDB          bool
	AcquireAlertPlan *ConnectionAcquireAlertPlan
}

// SQLTransactions只提供固定命名事务域的业务操作，不暴露来源撤权或池关闭权。
type SQLTransactions interface {
	// Run 业务作用：在固定来源内执行REQUIRED事务，不自动重放提交未知的业务。
	// 参数说明：
	// - ctx：业务总期限或同源事务context。
	// - action：等待全部子操作的事务闭包。
	// 返回：原事务裁决，成功仅表示外层提交已确认或内层正常返回。
	Run(ctx context.Context, action func(context.Context) error) error
	// Conn 业务作用：DAO只加入本来源的活跃事务，禁止跨源及隐式autocommit回退。
	// 参数说明：
	// - ctx：本来源Run传播的事务context。
	// 返回：精确同源DBTX，缺失、已结束或代际不同均拒绝。
	Conn(ctx context.Context) (natx.DBTX, error)
	// Identity 业务作用：交付来源描述，不授予按名称重新绑定的权限。
	// 参数说明: 无。
	// 返回：原名称、驱动类型与进程内代际副本。
	Identity() natx.SourceIdentity
	// InFlight 业务作用：观察包括提交、回滚、通知、独占会话与普通借用的真实来源责任。
	// 参数说明: 无。
	// 返回：当前外层事务、独占会话与普通借用之和，不重复计费同源嵌套，也不预留后续空闲资格。
	InFlight() int
}

type sqlSourceOwner struct {
	options        SQLSourceOptions
	source         *natx.Source
	prepared       bool
	closeAttempted bool
	closeErr       error
}

type sqlTransactions struct {
	source          *natx.Source
	mapperAuthority *sqlMapperSourceAuthority
}

type sqlMapperSourceAuthority struct {
	source  *natx.Source
	config  natx.SourceConfig
	gate    *Gate
	owner   *resourceOwner
	acquire *connectionAcquireAlertPlanState
}

type sqlSourceFailure struct {
	cause error
}

// SQLTransactionBinding保留受管句柄而非原资源值，每次事务使用都重新进入真实借用作用域。
type SQLTransactionBinding struct {
	handle   Handle[SQLTransactions]
	identity natx.SourceIdentity
}

// BindSQLTransactions 业务作用：为下游事务适配器冻结来源描述，同时保留应用借用和退役门禁。
// 参数说明：
// - ctx：当前准备预算。
// - handle：经显式组件依赖查找的精确SQLTransactions句柄。
// 返回：可供DAO或存储适配器持有的绑定；不保存Handle.Use中的原值，不取得池关闭权。
func BindSQLTransactions(ctx context.Context, handle Handle[SQLTransactions]) (*SQLTransactionBinding, error) {
	var identity natx.SourceIdentity
	if err := handle.Use(ctx, func(source SQLTransactions) error {
		identity = source.Identity()
		return nil
	}); err != nil {
		return nil, err
	}
	if identity.Generation == 0 {
		return nil, natx.ErrSourceInvalid
	}
	return &SQLTransactionBinding{
		handle:   handle,
		identity: identity,
	}, nil
}

// Run 业务作用：在一次真实资源借用内执行固定来源事务，最终日志和事务责任退出前保留组件依赖。
// 参数说明：
// - ctx：原业务预算或同源事务context。
// - action：同步等待所有SQL及子操作的闭包。
// 返回：原事务裁决；退役句柄、无效绑定和来源不符时拒绝，不回退到全局池。
func (b *SQLTransactionBinding) Run(ctx context.Context, action func(context.Context) error) error {
	if b == nil {
		return natx.ErrSourceInvalid
	}
	if action == nil {
		return natx.ErrInvalidCall
	}
	return b.handle.Use(ctx, func(source SQLTransactions) error {
		return source.Run(ctx, action)
	})
}

// Conn 业务作用：在受管借用内复验活跃同源事务，不把绑定扩展成独立autocommit入口。
// 参数说明：
// - ctx：本来源Run传播的事务context。
// 返回：原DBTX，只能在原事务作用域同步使用；借用或事务失效时不交付连接。
func (b *SQLTransactionBinding) Conn(ctx context.Context) (natx.DBTX, error) {
	if b == nil {
		return nil, natx.ErrSourceInvalid
	}
	var conn natx.DBTX
	err := b.handle.Use(ctx, func(source SQLTransactions) error {
		var err error
		conn, err = source.Conn(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// Identity 业务作用：读取准备时冻结的来源描述，不重新获取资源或赋予旧句柄新应用权限。
// 参数说明: 无。
// 返回：原来源代际副本；空绑定返回空描述，实际运行始终重新借用句柄。
func (b *SQLTransactionBinding) Identity() natx.SourceIdentity {
	if b == nil {
		return natx.SourceIdentity{}
	}
	return b.identity
}

// NewSQLSourceComponent 业务作用：把命名SQL来源接入应用准备、撤权、真实排干与池关闭顺序。
// 参数说明：
// - options：固定原池与容量、可选取池通知配置计划及独占池关闭权；启用计划须在Prepare取得原Service路由，返回描述不得由多个应用共享。
// 返回：尚未探测连接的组件，固定发布transactions，按显式容量额外发布sessions与connections；非法绑定拒绝且不关闭宿主池。
func NewSQLSourceComponent(options SQLSourceOptions) (component Component, err error) {
	defer func() {
		if err != nil {
			if decision := sqlSourcePlanFault.Failure(); decision.Emit {
				applicationLogger.Error("SQL source component rejected", "operation", "sql_source_plan_reject", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		} else if decision := sqlSourcePlanFault.Recovery(); decision.Emit {
			applicationLogger.Info("SQL source component binding recovered", "operation", "sql_source_plan_recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}()
	if err := natx.ValidateSourceConfig(options.Source); err != nil {
		return Component{}, err
	}
	if options.AcquireAlertPlan != nil {
		// 配置计划在构造时固定，公开句柄重赋不能切换后续Prepare所用的池绑定或通知声明。
		plan := *options.AcquireAlertPlan
		if _, err := plan.sourceRule(options.Source); err != nil {
			return Component{}, err
		}
		options.AcquireAlertPlan = &plan
	}
	options.Source.Name = strings.Clone(options.Source.Name)
	owner := &sqlSourceOwner{options: options}
	return Component{
		Name:          options.Source.Name,
		Prepare:       owner.prepare,
		StopAdmission: owner.stop,
		Drain:         owner.drain,
		Close:         owner.close,
	}, nil
}

// prepare 业务作用：在原启动预算内探测池并创建新事务代际，先接管来源再发布业务接口。
// 参数说明：
// - ctx：原应用启动context。
// - scope：当前命名来源的资源作用域。
// 返回：计划、原路由资格与连接探测及发布均成功时nil；资格拒绝先于Ping，失败保留已取得来源和显式池所有权供原组件回收。
func (o *sqlSourceOwner) prepare(ctx context.Context, scope *Scope) error {
	o.prepared = true
	config := o.options.Source
	if o.options.AcquireAlertPlan != nil {
		// 启动资格以调用方冻结的完整来源声明为准，须在派生运行配置和探测连接池之前复验。
		policy, err := o.options.AcquireAlertPlan.bindSourcePolicy(ctx, scope, config)
		if err != nil {
			return &sqlSourceFailure{cause: err}
		}
		config.AcquireAlert = policy
	}
	// 同一来源的事务、连接、会话与 Mapper 共享取池统计，停用通知时也要记录等待。
	config.ObserveConnectionWaits = true
	source, err := natx.NewSource(ctx, config)
	if err != nil {
		return &sqlSourceFailure{cause: err}
	}
	// 发布日志失败也不能遗失来源责任；后续消费者只得到不含Close的私有实现。
	o.source = source
	var authority *sqlMapperSourceAuthority
	if validResourceScope(scope) {
		authority = &sqlMapperSourceAuthority{
			source: source,
			config: o.options.Source,
			gate:   scope.gate,
			owner:  scope.owner,
		}
		if o.options.AcquireAlertPlan != nil {
			authority.acquire = o.options.AcquireAlertPlan.state
		}
	}
	if err := Provide[SQLTransactions](scope, SQLTransactionsResource, sqlTransactions{
		source:          source,
		mapperAuthority: authority,
	}); err != nil {
		return err
	}
	if o.options.Source.MaxSessions > 0 {
		if err := Provide[SQLSessions](scope, SQLSessionsResource, sqlSessions{source: source}); err != nil {
			return err
		}
	}
	if o.options.Source.MaxConnections > 0 {
		return Provide[SQLConnections](scope, SQLConnectionsResource, sqlConnections{source: source})
	}
	return nil
}

// stop 业务作用：先撤销命名来源的新外层事务、独占会话与普通借用，不等待正在执行或通知的调用。
// 参数说明: 无。
// 返回：无I/O、不关闭池；部分准备失败尚无来源时不执行动作。
func (o *sqlSourceOwner) stop() {
	if o.source != nil {
		o.source.StopAdmission()
	}
}

// drain 业务作用：等待来源的连接借用、物理事务、通知、独占会话退役及普通借用收尾真实退出。
// 参数说明：
// - ctx：首次停止的共享期限，重试不续期。
// 返回：实际责任归零后nil；超时或未结束保留来源及池，不把取消当作清理完成。
func (o *sqlSourceOwner) drain(ctx context.Context) error {
	if o.source == nil {
		return nil
	}
	return o.source.Close(ctx)
}

// close 业务作用：资源目录已撤新借用并排干后，按显式所有权关闭池且保留首次未确认关闭的证据。
// 参数说明: 无。
// 返回：借入池无关闭副作用；独占池只尝试一次真实Close，失败永久保留，不能用sql.DB后续重复Close的nil掩盖首次错误。
func (o *sqlSourceOwner) close() error {
	if !o.prepared || !o.options.CloseDB {
		return nil
	}
	if o.closeAttempted {
		return o.closeErr
	}
	o.closeAttempted = true
	done := make(chan struct{})
	go func() {
		normal := false
		defer close(done)
		defer func() {
			if recover() != nil {
				o.closeErr = ErrSQLSourcePoolPanic
			} else if !normal {
				o.closeErr = ErrSQLSourcePoolExit
			}
		}()
		if err := o.options.Source.DB.Close(); err != nil {
			o.closeErr = &sqlSourceFailure{cause: err}
		}
		normal = true
	}()
	// 观察超时不释放实际池关闭责任，驱动Close及其defer结束后才允许应用确认后续顺序。
	<-done
	return o.closeErr
}

// Run 业务作用：在固定来源内执行REQUIRED事务，沿原提交未知和回滚证据合同。
// 参数说明：
// - ctx：业务总期限或同源嵌套事务context。
// - action：顺序组织且等待全部子操作的业务闭包。
// 返回：原来源的事务裁决；不允许从业务接口撤销整个来源或关闭池。
func (s sqlTransactions) Run(ctx context.Context, action func(context.Context) error) error {
	return s.source.Run(ctx, action)
}

// Conn 业务作用：DAO只加入当前来源的活跃事务，防止跨源写入或隐式autocommit。
// 参数说明：
// - ctx：由本来源Run传播的事务context。
// 返回：精确同源DBTX；缺少事务、已结束或代际不符时拒绝，不回退到全局池。
func (s sqlTransactions) Conn(ctx context.Context) (natx.DBTX, error) {
	return s.source.Conn(ctx)
}

// Identity 业务作用：向业务交付固定来源的进程内描述，不授予按名称重绑定的能力。
// 参数说明: 无。
// 返回：来源名称、驱动类型和原代际副本。
func (s sqlTransactions) Identity() natx.SourceIdentity {
	return s.source.Identity()
}

// InFlight 业务作用：观察包含取池、提交、回滚、通知、独占会话退役及普通借用收尾的真实来源责任。
// 参数说明: 无。
// 返回：当前外层事务、独占会话与普通借用之和，嵌套同源事务不重复计费，不代替后续排干观察。
func (s sqlTransactions) InFlight() int {
	return s.source.InFlight()
}

// Error 业务作用：以固定分类报告SQL组件失败，不格式化驱动连接或业务错误正文。
// 参数说明: 无。
// 返回：固定安全摘要，原错误只经Unwrap交给授权调用者。
func (e *sqlSourceFailure) Error() string {
	return "napp: SQL source lifecycle operation failed"
}

// Unwrap 业务作用：允许授权宿主识别原探测或关闭原因，同时保持默认诊断安全。
// 参数说明: 无。
// 返回：原始错误引用，可能包含敏感驱动材料，nil错误返回nil。
func (e *sqlSourceFailure) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// GoString 业务作用：避免详细格式化SQL失败时展开原驱动错误。
// 参数说明: 无。
// 返回：固定安全摘要。
func (e *sqlSourceFailure) GoString() string {
	return e.Error()
}
