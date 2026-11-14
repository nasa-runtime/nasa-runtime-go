package napp

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"

	"nasa/nalog"
	core "nasa/namigrate-core"
	migration "nasa/namigrate-sqlite"
	"nasa/natx"
	sqlite "nasa/natx-sqlite"
)

const SQLiteSourceResource = "sqlite_source"

var ErrSQLiteSourceOptions = errors.New("napp: invalid SQLite source component declaration")
var ErrSQLiteSourceUsed = errors.New("napp: SQLite source component already prepared")
var sqliteSourcePlanFault nalog.EventGate

// SQLiteMigrationOptions只声明启动门禁，脚本与设置须预先冻结，不从文件或环境自动发现迁移。
type SQLiteMigrationOptions struct {
	Plan               *migration.MigrationPlan
	Settings           *core.MigrationSettings
	ExecutionTimeoutMS uint64
}

// SQLiteSourceOptions显式移交已准备的原owner；构造或独立Prepare资格失败时仍由宿主负责关闭。
type SQLiteSourceOptions struct {
	Owner     *sqlite.DataSourceOwner
	Migration *SQLiteMigrationOptions
}

// SQLiteSource提供原来源的业务与观察入口；必须在Handle.Use内同步使用，不含Source、owner或维护控制权。
type SQLiteSource interface {
	// Identity 业务作用：读取原来源固定身份，不按名称重新绑定。
	// 参数说明: 无。
	// 返回：原名称、Source及文件owner进程身份，不授予SQL或关闭权限。
	Identity() (sqlite.DataSourceIdentity, error)
	// Snapshot 业务作用：读取原来源真实责任与保护状态，不执行诊断SQL。
	// 参数说明: 无。
	// 返回：独立历史快照；Physical或ActiveCalls为零不能代替完整应用及文件关闭确认。
	Snapshot() (sqlite.DataSourceSnapshot, error)
	// MigrationReport 业务作用：读取本组件实际完成的启动迁移摘要，停用不能冒充已验证历史。
	// 参数说明: 无。
	// 返回：独立完整报告与是否配置并通过启动门禁；false表示未配置，均不证明未来历史仍一致。
	MigrationReport() (core.MigrationReport, bool)
	// Run 业务作用：在原Source执行受检SQL，保留原环境事务、结果预算及真实收口。
	// 参数说明：
	// - ctx：原取消、期限及SQL身份。
	// - statement：原冻结单语句与显式参数、读写及结果预算。
	// 返回：完整独立结果或原固定错误，不重放SQL，不取得维护或历史写权限。
	Run(ctx context.Context, statement *sqlite.Statement) (*sqlite.SQLResult, error)
	// Stream 业务作用：在原Source真实游标内同步消费只读行，整个回调和defer退出前保持原生责任。
	// 参数说明：
	// - ctx：原SQL身份及总预算。
	// - statement：原冻结只读查询及累计结果预算。
	// - consume：同步消费者，行令牌只在当前回调有效。
	// 返回：全部行及真实finalize成功后的统计；失败可能已有消费副作用，不自动重试。
	Stream(ctx context.Context, statement *sqlite.Statement, consume func(context.Context, sqlite.StreamRow) error) (*sqlite.SQLStreamResult, error)
	// Transaction 业务作用：在固定来源组织原生环境事务，拒绝跨源或其它后端身份。
	// 参数说明：
	// - ctx：原业务总预算或同源环境事务context。
	// - mode：Default、Deferred或Immediate，嵌套不得改变原模式。
	// - action：同步等待全部业务子工作的事务闭包。
	// 返回：原提交/回滚及通知证据，不把错误返回解释为已回滚，不重放业务。
	Transaction(ctx context.Context, mode sqlite.TransactionMode, action func(context.Context) error) error
	// WithConnection 业务作用：在原来源借用单个物理连接，不隐式开启事务或开放裸连接。
	// 参数说明：
	// - ctx：独立原预算，不得携带业务借用或事务域。
	// - action：同步等待全部SQL、消费和defer的闭包。
	// 返回：真实借用及终态全部成功才nil；连接令牌回调退出后封闭，不假排干。
	WithConnection(ctx context.Context, action func(context.Context, *sqlite.Connection) error) error
	// WithExecution 业务作用：按事务传播声明在原Source保留受检SQL、结果消费与同步观察。
	// 参数说明：
	// - ctx：原预算和SQL身份。
	// - requirement：Optional、Required或Forbidden，不授予创建新事务权。
	// - action：同步持有本回调连接许可的业务闭包。
	// 返回：原资格与真实收口结果；拒绝保留原域失败，旧许可不影响后来借用者。
	WithExecution(ctx context.Context, requirement sqlite.TransactionRequirement, action func(context.Context, *sqlite.Connection) error) error
	// WithTransactionConnection 业务作用：在原环境事务内独占整段连接使用，防止其它业务回调插入物理事务。
	// 参数说明：
	// - ctx：必须携带活跃原同源事务。
	// - action：同步等待全部SQL、结果和defer的闭包。
	// 返回：独占许可及真实收口均成立才nil；不创建事务或授予外层提交权。
	WithTransactionConnection(ctx context.Context, action func(context.Context, *sqlite.Connection) error) error
	// AfterCommit 业务作用：在原事务登记有界提交后动作，确认物理提交后才执行。
	// 参数说明：
	// - ctx：活跃原同源事务身份。
	// - callback：确认提交及归还原物理连接后同步等待的独立动作。
	// 返回：独立通知结果；登记失败保留rollback-only，不提供持久投递或重试。
	AfterCommit(ctx context.Context, callback func(context.Context) error) (*sqlite.Notification, error)
	// AfterCommitOnce 业务作用：在原事务按稳定对象身份去重登记，避免同一意图重复占用动作容量。
	// 参数说明：
	// - ctx：活跃原同源事务身份。
	// - key：稳定非零大小对象指针，首次登记身份固定。
	// - callback：首次登记的提交后动作，重复身份不替换。
	// 返回：原通知或新通知；非法身份及新动作超量撤销原提交资格，不授予重放权。
	AfterCommitOnce(ctx context.Context, key any, callback func(context.Context) error) (*sqlite.Notification, error)
}

type sqliteSourceOwner struct {
	owner     sqlite.DataSourceOwner
	source    sqlite.DataSource
	name      string
	migration *sqliteMigrationState
	claimed   atomic.Bool
	managed   bool
	resources *resourceOwner
	pin       *sqlite.LifecyclePin
	drained   bool
}

type sqliteMigrationState struct {
	plan               migration.MigrationPlan
	settings           core.MigrationSettings
	executionTimeoutMS uint64
}

type sqliteSourceResource struct {
	source    sqlite.DataSource
	report    core.MigrationReport
	migrated  bool
	authority *sqliteSourceAuthority
}

type sqliteSourceAuthority struct {
	gate     *Gate
	owner    *resourceOwner
	source   sqlite.DataSource
	identity sqlite.DataSourceIdentity
}

// NewSQLiteSourceComponent 业务作用：冻结已准备SQLite owner的独占移交与可选启动门禁，使业务发布及真实文件关闭纳入应用生命周期。
// 参数说明：
// - options：已准备且仍开放的原Owner及可选冻结迁移计划/设置，执行预算零取30秒；同一owner及组件描述不得在多个应用共享。
// 返回：以原Source名称命名的单次组件；纯声明失败不关闭宿主资源，独立Prepare资格成立后接管原owner，门禁成功才发布窄资源，不自动打开文件或安装全局来源。
func NewSQLiteSourceComponent(options SQLiteSourceOptions) (component Component, err error) {
	defer func() {
		if err != nil {
			if decision := sqliteSourcePlanFault.Failure(); decision.Emit {
				applicationLogger.Warn("SQLite source component declaration rejected", "operation", "sqlite_source_plan_rejected", "suppressed", decision.Suppressed)
			}
		} else if decision := sqliteSourcePlanFault.Recovery(); decision.Emit {
			applicationLogger.Info("SQLite source component declaration accepted", "operation", "sqlite_source_plan_recovered", "suppressed", decision.Suppressed)
		}
	}()
	if options.Owner == nil {
		return Component{}, ErrSQLiteSourceOptions
	}
	owner := *options.Owner
	source, err := owner.DataSource()
	if err != nil {
		return Component{}, err
	}
	identity, err := source.Identity()
	if err != nil {
		return Component{}, err
	}
	snapshot, err := source.Snapshot()
	if err != nil {
		return Component{}, err
	}
	if !validResourceName(identity.Name) || !snapshot.Prepared || snapshot.Stopping || snapshot.Closed {
		return Component{}, ErrSQLiteSourceOptions
	}
	state := &sqliteSourceOwner{
		owner:  owner,
		source: *source,
		name:   strings.Clone(identity.Name),
	}
	if options.Migration != nil {
		config := *options.Migration
		settings := config.Settings.Snapshot()
		if config.Plan == nil || !settings.Valid || settings.LockTimeoutMS < 1 || settings.LockTimeoutMS > migration.MaxMigrationTimeoutMS {
			return Component{}, ErrSQLiteSourceOptions
		}
		if _, err := config.Plan.Metadata(); err != nil {
			return Component{}, err
		}
		if config.ExecutionTimeoutMS == 0 {
			config.ExecutionTimeoutMS = migration.DefaultMigrationExecutionTimeoutMS
		}
		if config.ExecutionTimeoutMS > migration.MaxMigrationTimeoutMS {
			return Component{}, ErrSQLiteSourceOptions
		}
		capabilities, err := source.Capabilities()
		if err != nil {
			return Component{}, err
		}
		if capabilities.ReadOnly && settings.Mode == core.Apply {
			return Component{}, sqlite.ErrStatementAuthority
		}
		state.migration = &sqliteMigrationState{
			plan:               *config.Plan,
			settings:           *config.Settings,
			executionTimeoutMS: config.ExecutionTimeoutMS,
		}
	}
	return Component{
		Name:          state.name,
		Prepare:       state.prepare,
		StopAdmission: state.stop,
		Drain:         state.drain,
		Close:         state.close,
	}, nil
}

// NewSQLiteSourceResource 业务作用：将同一显式SQLite owner移交协议接入有限Batch资源，在工作负载前完成可选迁移并保留真实关闭责任。
// 参数说明：
// - options：与组件入口相同的独占已准备owner及可选冻结门禁，不能在多个应用或Batch共享。
// 返回：尚未接管宿主owner的资源声明；配置失败不关闭宿主资源，运行使用同一Prepare、停止、排干和关闭协议。
func NewSQLiteSourceResource(options SQLiteSourceOptions) (BatchResource, error) {
	component, err := NewSQLiteSourceComponent(options)
	if err != nil {
		return BatchResource{}, err
	}
	return BatchResource{
		Name:          component.Name,
		Prepare:       component.Prepare,
		StopAdmission: component.StopAdmission,
		Drain:         component.Drain,
		Close:         component.Close,
	}, nil
}

// prepare 业务作用：只在本组件原准备窗口接管既有owner，先保留外部生命周期，再在同源运行门禁成功后发布业务资源。
// 参数说明：
// - ctx：原应用启动预算及独立SQL身份。
// - scope：必须为同名称、未封口的应用实际Prepare对象，不接受值副本或其它组件转授。
// 返回：原Source健康、门禁及资源发布全部成功才nil；移交前资格失败仍由宿主关闭，移交后失败保留原owner和pin供同组件真实回收，不交付半份业务能力。
func (o *sqliteSourceOwner) prepare(ctx context.Context, scope *Scope) error {
	if !validResourceScope(scope) {
		return ErrResourceInvalid
	}
	scope.mu.Lock()
	prepared := sqlNotificationPrepareScope{
		scope:     scope,
		gate:      scope.gate,
		owner:     scope.owner,
		directory: scope.directory,
		name:      scope.name,
	}
	scope.mu.Unlock()
	if prepared.name != o.name {
		return ErrResourceInvalid
	}
	if err := prepared.validate(); err != nil {
		return err
	}
	// 原业务事务不能在其正文中把自己的关闭端移交给启动清理，否则失败清理会等待尚未返回的原事务形成循环责任。
	if _, err := o.source.CheckTransactionScope(ctx, sqlite.TransactionForbidden); err != nil {
		return err
	}
	if err := prepared.validate(); err != nil {
		return err
	}
	if !o.claimed.CompareAndSwap(false, true) {
		return ErrSQLiteSourceUsed
	}
	// 从本次Prepare接管原关闭端；后续context或发布异常也必须沿本组件回收，不能把已取得责任还给不再知情的宿主。
	o.managed = true
	o.resources = prepared.owner
	pin, err := o.owner.RetainLifecycle()
	if err != nil {
		return err
	}
	o.pin = pin
	if err := prepared.validate(); err != nil {
		return err
	}
	var report core.MigrationReport
	if o.migration != nil {
		// 门禁使用与后续业务完全相同的原Source；脚本与历史共同提交成功前不发布任何窄资源。
		report, err = migration.RunGateWithTimeout(ctx, &o.source, &o.migration.plan, &o.migration.settings, o.migration.executionTimeoutMS)
		if err != nil {
			return err
		}
	} else if _, err := o.source.CheckTransactionScope(ctx, sqlite.TransactionForbidden); err != nil {
		return err
	}
	if err := prepared.validate(); err != nil {
		return err
	}
	identity, err := o.source.Identity()
	if err != nil {
		return err
	}
	if err := Provide[SQLiteSource](scope, SQLiteSourceResource, sqliteSourceResource{
		source:   o.source,
		report:   report,
		migrated: o.migration != nil,
		authority: &sqliteSourceAuthority{
			gate:     prepared.gate,
			owner:    prepared.owner,
			source:   o.source,
			identity: identity,
		},
	}); err != nil {
		return err
	}
	return prepared.validate()
}

// stop 业务作用：先撤销原SQLite来源与文件准入，自动原生收口仍由外部pin保留文件到资源借用全部结束。
// 参数说明: 无。
// 返回：无IO、不等待回调；尚未进入Prepare时不触碰宿主仍拥有的来源，重复停止不重新取得权威。
func (o *sqliteSourceOwner) stop() {
	if o.managed {
		o.owner.StopAdmission()
	}
}

// drain 业务作用：先真实排干应用资源回调和终态日志，再归还外部保活并等待原Native及文件关闭，避免零Native计数误报应用完成。
// 参数说明：
// - ctx：原应用共享停机观察预算，不以等待取消解除仍运行的资源或文件责任。
// 返回：全部实际责任及Native.Close确认才nil；未知物理关闭保留原owner和Pending，部分准备失败同样收口。
func (o *sqliteSourceOwner) drain(ctx context.Context) error {
	if !o.managed {
		return nil
	}
	o.owner.StopAdmission()
	// Source停止会自行关闭原生并尝试释放文件，必须先让资源owner真实排干，再归还阻止提前放锁的独立pin。
	if o.resources != nil {
		o.resources.retire()
	}
	if o.pin != nil {
		o.pin.Release()
	}
	if err := o.owner.Close(ctx); err != nil {
		return err
	}
	o.drained = true
	return nil
}

// close 业务作用：只在原资源与文件已真实排干后确认组件释放，不绕过失败的Drain或再次尝试未知Native关闭。
// 参数说明: 无。
// 返回：未接管宿主或已经确认排干时nil；其它状态拒绝，不释放其它应用或同名新来源。
func (o *sqliteSourceOwner) close() error {
	if !o.managed || o.drained {
		return nil
	}
	return sqlite.ErrDataSourceClose
}

// Identity 业务作用：读取原受管SQLite来源身份，不转授可执行或关闭对象。
// 参数说明: 无。
// 返回：原进程内Source与文件身份及名称，关闭后仅保留历史。
func (s sqliteSourceResource) Identity() (sqlite.DataSourceIdentity, error) {
	return s.source.Identity()
}

// Snapshot 业务作用：观察原来源的保护与真实排干事实，不访问数据库或文件。
// 参数说明: 无。
// 返回：独立Native快照，不能代替应用资源回调或文件关闭证据。
func (s sqliteSourceResource) Snapshot() (sqlite.DataSourceSnapshot, error) {
	return s.source.Snapshot()
}

// MigrationReport 业务作用：交付本组件已成功完成的冻结启动门禁摘要。
// 参数说明: 无。
// 返回：报告值副本及是否配置门禁；Disabled只表示明确跳过，不能当作已验证历史。
func (s sqliteSourceResource) MigrationReport() (core.MigrationReport, bool) {
	return s.report, s.migrated
}

// Run 业务作用：在原来源执行受检SQL并保留原事务与真实结果收口。
// 参数说明：
// - ctx：原取消、期限及SQL身份。
// - statement：原受检单语句计划。
// 返回：完整独立结果或原错误；不重放或换源。
func (s sqliteSourceResource) Run(ctx context.Context, statement *sqlite.Statement) (*sqlite.SQLResult, error) {
	return s.source.Run(ctx, statement)
}

// Stream 业务作用：以原Native游标同步交付只读行，消费者退出前不归还真实责任。
// 参数说明：
// - ctx：原SQL身份和总预算。
// - statement：原只读计划及累计预算。
// - consume：同步行消费者。
// 返回：完整统计或原错误，可能已有消费副作用且不重试。
func (s sqliteSourceResource) Stream(ctx context.Context, statement *sqlite.Statement, consume func(context.Context, sqlite.StreamRow) error) (*sqlite.SQLStreamResult, error) {
	return s.source.Stream(ctx, statement, consume)
}

// Transaction 业务作用：在原SQLite来源组织受管环境事务，不授外层物理提交或关闭权。
// 参数说明：
// - ctx：原业务预算与事务身份。
// - mode：原生事务模式，嵌套不得改变。
// - action：同步等待全部子工作的业务闭包。
// 返回：原提交、回滚及通知结果，不推断错误返回已经回滚。
func (s sqliteSourceResource) Transaction(ctx context.Context, mode sqlite.TransactionMode, action func(context.Context) error) error {
	return s.source.Transaction(ctx, mode, action)
}

// WithConnection 业务作用：在原来源独立借用同一物理连接，不隐式开启事务。
// 参数说明：
// - ctx：独立原预算及SQL身份。
// - action：同步使用本回调连接许可的闭包。
// 返回：原借用及真实终态结果，不开放裸连接或重复SQL。
func (s sqliteSourceResource) WithConnection(ctx context.Context, action func(context.Context, *sqlite.Connection) error) error {
	return s.source.WithConnection(ctx, action)
}

// WithExecution 业务作用：按原事务传播声明保留SQL、映射及同步消费责任。
// 参数说明：
// - ctx：原预算及SQL身份。
// - requirement：原Optional、Required或Forbidden声明。
// - action：同步使用受管连接许可的闭包。
// 返回：原资格及真实收口结果；旧许可不能转授后来借用者。
func (s sqliteSourceResource) WithExecution(ctx context.Context, requirement sqlite.TransactionRequirement, action func(context.Context, *sqlite.Connection) error) error {
	return s.source.WithExecution(ctx, requirement, action)
}

// WithTransactionConnection 业务作用：在原环境事务中独占整段连接使用，拒绝竞争及缺失原事务。
// 参数说明：
// - ctx：原同源事务身份。
// - action：同步独占使用连接的闭包。
// 返回：原独占及事务结果，不创建独立事务。
func (s sqliteSourceResource) WithTransactionConnection(ctx context.Context, action func(context.Context, *sqlite.Connection) error) error {
	return s.source.WithTransactionConnection(ctx, action)
}

// AfterCommit 业务作用：登记原环境事务的有界提交后动作，物理提交确认后才执行。
// 参数说明：
// - ctx：活跃原同源事务身份。
// - callback：提交后同步等待的独立动作。
// 返回：原独立通知或登记错误，不改变真实提交或自动重放。
func (s sqliteSourceResource) AfterCommit(ctx context.Context, callback func(context.Context) error) (*sqlite.Notification, error) {
	return s.source.AfterCommit(ctx, callback)
}

// AfterCommitOnce 业务作用：按原事务稳定对象指针去重提交后动作，不替换首次登记意图。
// 参数说明：
// - ctx：活跃原同源事务身份。
// - key：原稳定非零大小对象指针。
// - callback：首次登记的动作。
// 返回：原共享通知或原登记错误，拒绝保留原事务失败。
func (s sqliteSourceResource) AfterCommitOnce(ctx context.Context, key any, callback func(context.Context) error) (*sqlite.Notification, error) {
	return s.source.AfterCommitOnce(ctx, key, callback)
}

// sqliteResourceCancellation 业务作用：只读取确定SQLite框架错误中的明确取消，未知提交或回滚必须保留失败级别。
// 参数说明：
// - cause：资源正文直接返回的错误，不遍历任意业务包装。
// 返回：明确标准取消、期限或nil；nil不证明未取消，也不解除原错误的提交证据。
func sqliteResourceCancellation(cause error) error {
	switch failure := cause.(type) {
	case *sqlite.BorrowError:
		if failure == nil || failure.MayHaveWritten {
			return nil
		}
		return failure.Cancellation()
	case *sqlite.TransactionError:
		if failure == nil || failure.CommitOutcome != sqlite.CommitNotAttempted || failure.RollbackOutcome == sqlite.RollbackUnconfirmed {
			return nil
		}
		return natx.CancellationCause(failure.Unwrap())
	}
	return nil
}

// String 业务作用：窄资源默认格式不展开原来源、脚本或应用内部权威。
// 参数说明: 无。
// 返回：固定类型摘要，不代表来源仍开放。
func (s sqliteSourceResource) String() string {
	return "napp.SQLiteSource"
}

// GoString 业务作用：详细格式同样保持窄资源内部状态封闭。
// 参数说明: 无。
// 返回：固定类型摘要。
func (s sqliteSourceResource) GoString() string {
	return s.String()
}

// LogValue 业务作用：结构日志不自动读取来源、迁移或应用权威。
// 参数说明: 无。
// 返回：固定摘要值。
func (s sqliteSourceResource) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
