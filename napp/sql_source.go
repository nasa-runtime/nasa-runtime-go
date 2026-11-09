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
	Source  natx.SourceConfig
	CloseDB bool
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
	// InFlight 业务作用：观察包括提交、回滚及通知的真实外层责任。
	// 参数说明: 无。
	// 返回：当前外层数量，不重复计费同源嵌套，也不预留后续空闲资格。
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
	source *natx.Source
}

type sqlSourceFailure struct {
	cause error
}

// NewSQLSourceComponent 业务作用：把命名事务源接入应用准备、撤权、真实排干与池关闭顺序。
// 参数说明：
// - options：固定名称、已配置池、正事务容量及可选独占池关闭权；返回描述不得由多个应用共享。
// 返回：尚未探测连接的组件，业务资源名固定transactions；非法绑定拒绝且不关闭宿主池，不安装全局默认事务源。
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
// 返回：连接探测及业务接口发布成功时nil；失败也保留已取得来源和显式池所有权供原组件回收。
func (o *sqlSourceOwner) prepare(ctx context.Context, scope *Scope) error {
	o.prepared = true
	source, err := natx.NewSource(ctx, o.options.Source)
	if err != nil {
		return &sqlSourceFailure{cause: err}
	}
	// 发布日志失败也不能遗失来源责任；后续消费者只得到不含Close的私有实现。
	o.source = source
	return Provide[SQLTransactions](scope, SQLTransactionsResource, sqlTransactions{source: source})
}

// stop 业务作用：先撤销命名来源的新外层事务，不等待正在提交或通知的调用。
// 参数说明: 无。
// 返回：无I/O、不关闭池；部分准备失败尚无来源时不执行动作。
func (o *sqlSourceOwner) stop() {
	if o.source != nil {
		o.source.StopAdmission()
	}
}

// drain 业务作用：等待来源的连接借用、物理事务、回滚及提交后通知真实退出。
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

// InFlight 业务作用：观察包含取池、提交、回滚及通知的真实外层事务责任。
// 参数说明: 无。
// 返回：当前外层数量，嵌套同源事务不重复计费，不代替后续排干观察。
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
