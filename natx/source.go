package natx

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"nasa/nalog"
)

var (
	ErrSourceInvalid  = errors.New("natx: invalid datasource configuration")
	ErrSourceMismatch = errors.New("natx: transaction datasource identity mismatch")
	ErrSourceClosed   = errors.New("natx: datasource admission is closed")
	ErrCapacity       = errors.New("natx: datasource transaction capacity exhausted")
	sourceGeneration  atomic.Uint64
)

// SourceConfig固定命名事务域及独立连接容量；MaxSessions和MaxConnections为0时分别停用对应入口，池仍由宿主配置和关闭。
type SourceConfig struct {
	Name            string
	DB              *sql.DB
	MaxTransactions int
	MaxSessions     int
	MaxConnections  int
	AcquireAlert    ConnectionAcquireAlertPolicy
	// ObserveConnectionWaits 使原来源的普通连接、会话、事务与 Mapper 共用固定等待域。
	ObserveConnectionWaits bool
}

// SourceIdentity 是来源的只读描述；Driver 是实际驱动类型，Generation 仅在当前进程内有效。
// 描述值不授予事务资格，也不表示跨进程、跨数据库的同一物理资源。
type SourceIdentity struct {
	Name       string
	Driver     string
	Generation uint64
}

// Source 拥有命名事务、独占会话及普通连接的准入和排干责任；值复制共享同一代际与关闭状态。
type Source struct {
	state *sourceState
}

type sourceState struct {
	identity     SourceIdentity
	db           *sql.DB
	limit        int
	mu           sync.Mutex
	closed       bool
	active       int
	done         chan struct{}
	sessions     sessionAccounting
	connections  connectionAccounting
	cleanupErr   error
	cleanupWaits nalog.EventGate
	acquireAlert *connectionAcquireAlertState
	waitObserver *connectionWaitObserverState
}

// NewSource 的业务作用：在开放命名事务准入前校验配置、探测连接并建立独立来源身份。
// 参数说明:
//   - ctx: 启动探测的 context，应由宿主设置明确期限。
//   - config: 来源名称、已配置的池、事务及连接容量，并可选择冻结取池超时通知和完整等待观测；构造后修改不改变此来源。
//
// 返回: 成功返回可使用的来源；配置、探测、期限或代际耗尽失败返回错误，不关闭宿主的池。
func NewSource(ctx context.Context, config SourceConfig) (*Source, error) {
	if ctx == nil || ValidateSourceConfig(config) != nil {
		return nil, ErrSourceInvalid
	}
	driver := driverDescription(config.DB)
	if driver == "" {
		return nil, ErrSourceInvalid
	}
	// 失败连接退役需要驱动允许关闭后再次Close；未建立这一合同的驱动不能开启独立连接入口。
	if (config.MaxSessions > 0 || config.MaxConnections > 0) && !validSessionDriver(driver) {
		return nil, ErrSourceInvalid
	}
	alert, err := bindConnectionAcquireAlert(config.AcquireAlert, SourceIdentity{
		Name:   config.Name,
		Driver: driver,
	})
	if err != nil {
		return nil, err
	}
	if err := config.DB.PingContext(ctx); err != nil {
		return nil, &RunError{
			Kind:          InfrastructureFailure,
			CommitOutcome: CommitNotAttempted,
			Cause:         err,
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var generation uint64
	for {
		previous := sourceGeneration.Load()
		if previous == ^uint64(0) {
			return nil, ErrSourceInvalid
		}
		if sourceGeneration.CompareAndSwap(previous, previous+1) {
			generation = previous + 1
			break
		}
	}
	source := &Source{state: &sourceState{
		identity: SourceIdentity{
			Name:       strings.Clone(config.Name),
			Driver:     driver,
			Generation: generation,
		},
		db:           config.DB,
		limit:        config.MaxTransactions,
		done:         make(chan struct{}),
		sessions:     sessionAccounting{limit: config.MaxSessions},
		connections:  connectionAccounting{limit: config.MaxConnections},
		acquireAlert: alert,
	}}
	if alert != nil {
		alert.source = source.state.identity
		alert.facts.Source = source.state.identity
	}
	if config.ObserveConnectionWaits {
		// 在来源交付前固定唯一共享等待域，真实取池与事务槽只能向同一原域累计一次。
		source.state.waitObserver = &connectionWaitObserverState{source: source.state}
	}
	if config.MaxSessions > 0 || config.MaxConnections > 0 || alert != nil {
		delivered := false
		defer func() {
			if !delivered {
				source.StopAdmission()
			}
		}()
		if config.MaxSessions > 0 {
			transactionLogger.Info("SQL dedicated sessions prepared", "operation", "sessions_prepared", "source_generation", generation, "max_sessions", config.MaxSessions)
		}
		if config.MaxConnections > 0 {
			transactionLogger.InfoContext(ctx, "SQL pooled connections prepared", "operation", "connections_prepared", "source_generation", generation, "max_connections", config.MaxConnections)
		}
		if alert != nil {
			transactionLogger.InfoContext(ctx, "SQL acquire timeout alert prepared", "operation", "acquire_alert_prepared", "source_generation", generation)
		}
		// 观察也消耗原启动预算，过期候选不交付给业务入口，日志异常同样撤销未交付资格。
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		delivered = true
	}
	return source, nil
}

// driverDescription 业务作用：读取实际SQL驱动类型的固定描述，供来源冻结与受限后端裁决使用。
// 参数说明：
// - db：宿主已经配置的池，不取得或探测物理连接。
// 返回：实际驱动包路径与类型名；空池或空驱动返回空描述，不代表远端能力或连接权限。
func driverDescription(db *sql.DB) string {
	if db == nil {
		return ""
	}
	driverType := reflect.TypeOf(db.Driver())
	if driverType == nil {
		return ""
	}
	for driverType.Kind() == reflect.Pointer {
		driverType = driverType.Elem()
	}
	return driverType.PkgPath() + "." + driverType.Name()
}

// ValidateSourceConfig 业务作用：在资源准备之前校验命名事务域的基本绑定，不提前发起连接或驱动探测。
// 参数说明：
// - config：固定来源名称、宿主池、正事务容量及各0至1024的独占会话和普通连接容量，0停用对应入口。
// 返回：名称、非nil池和容量有效时nil；错误不执行SQL、不检查远端能力或关闭宿主池。
func ValidateSourceConfig(config SourceConfig) error {
	if !validSourceName(config.Name) || config.DB == nil || config.MaxTransactions < 1 || config.MaxSessions < 0 || config.MaxSessions > 1024 || config.MaxConnections < 0 || config.MaxConnections > 1024 {
		return ErrSourceInvalid
	}
	return nil
}

// validSourceName 的业务作用：使配置名称有界且不会携带控制字符或路径分隔语义。
// 参数说明:
//   - name: 区分大小写的来源名称。
//
// 返回: 名称由字母、数字、下划线、点或连字符构成且长度为 1 至 128 时为 true。
func validSourceName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, value := range name {
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '_' || value == '.' || value == '-') {
			return false
		}
	}
	return true
}

// Identity 的业务作用：交付用于配置匹配与观测的来源描述，不暴露池或内部控制状态。
// 参数说明: 无。
// 返回: 独立描述值；零值或空来源返回空描述。
func (s *Source) Identity() SourceIdentity {
	if s == nil || s.state == nil {
		return SourceIdentity{}
	}
	return s.state.identity
}

// Run 的业务作用：在固定来源执行 REQUIRED 事务，跨源或跨代际嵌套在业务执行前拒绝。
// 参数说明:
//   - ctx: 带总期限的 context；嵌套必须传递事务 context。
//   - fn: 顺序组织并等待全部事务操作的业务闭包。
//
// 返回: nil 仅确认外层提交或内层正常返回；新外层调用超容量、来源关闭或身份不匹配时拒绝。
func (s *Source) Run(ctx context.Context, fn func(context.Context) error) error {
	return s.runWithAcquireReport(ctx, ConnectionPurposeDirect, nil, nil, nil, fn)
}

// Conn 的业务作用：使 DAO 必须加入此来源的活跃事务，防止跨源或隐式 autocommit 写入。
// 参数说明:
//   - ctx: 本来源 Run 传播的事务 context。
//
// 返回: 同来源事务连接；普通借用、会话、其它受管后端、缺少事务、作用域关闭或身份不符时拒绝，不访问其它池。
func (s *Source) Conn(ctx context.Context) (DBTX, error) {
	if s == nil || s.state == nil {
		return nil, ErrSourceInvalid
	}
	// 不同后端的原域必须先受保护，不能静默退回独立池或事务。
	if cause := rejectForeignSQLContext(ctx); cause != nil {
		return nil, cause
	}
	if connection := fromConnection(ctx); connection != nil {
		return nil, connection.refuse(ErrConnectionInScope)
	}
	if session := fromSession(ctx); session != nil {
		// 独占会话及其结构化事务只使用原交付句柄，不能经DAO入口借出另一个事务域。
		return nil, session.refuse(ErrSessionInScope)
	}
	state := fromCtx(ctx)
	if state == nil {
		return nil, ErrNoTx
	}
	if err := state.checkSource(s.state); err != nil {
		return nil, err
	}
	return state.tx, nil
}

// checkSource 的业务作用：在取连接或执行嵌套闭包之前复验不可伪造的来源身份。
// 参数说明:
//   - source: 调用入口绑定的来源代际。
//
// 返回: 身份相同且事务活跃时为 nil；跨源拒绝并撤销外层提交资格。
func (s *txState) checkSource(source *sourceState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrTxClosed
	}
	if s.source != source {
		// 不能把不匹配的 DAO 退回自己的池，否则局部写入会脱离外层回滚边界。
		if s.cause == nil {
			s.cause = ErrSourceMismatch
		}
		return ErrSourceMismatch
	}
	return nil
}

// acquire 的业务作用：在等待池连接之前计入真实事务容量，关闭后拒绝新的外层责任。
// 参数说明:
//   - ctx: 用于发送前检查的调用 context。
//
// 返回: 获得名额时为 nil；取消、来源关闭或容量不足立即返回，不排队累积等待者。
func (s *sourceState) acquire(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return ErrSourceClosed
	}
	if s.active >= s.limit {
		return ErrCapacity
	}
	s.active++
	return nil
}

// release 的业务作用：在物理事务与连接借用退出后归还名额并完成关闭等待。
// 参数说明: 无。
// 返回: 活跃责任减少；关闭中的最后一个责任结束时通知全部等待者。
func (s *sourceState) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.closed && s.active == 0 && s.sessions.active == 0 && s.connections.active == 0 {
		close(s.done)
	}
}

// Close 的业务作用：关闭全部新SQL域准入，等待真实驱动清理退出并保留首次未确认关闭证据。
// 参数说明:
//   - ctx: 本次等待的总期限；取消等待不会恢复准入，也不会归还尚未完成的名额。
//
// 返回: 全部责任结束且清理证据有效时nil；超时可再次观察，未确认关闭永久保留，不主动取消业务或关闭宿主池。
func (s *Source) Close(ctx context.Context) error {
	if s == nil || s.state == nil {
		return ErrSourceInvalid
	}
	if ctx == nil {
		return ErrInvalidCall
	}
	state := s.state
	s.StopAdmission()
	select {
	case <-state.done:
		return state.completedCloseResult()
	default:
	}
	select {
	case <-state.done:
		return state.completedCloseResult()
	case <-ctx.Done():
		if pgxDriver(state.identity.Driver) {
			state.observeDriverCleanupWait(true)
		}
		if state.sessions.limit > 0 {
			state.observeSessionWait(true)
		}
		if state.connections.limit > 0 {
			state.observeConnectionWait(true)
		}
		return ctx.Err()
	}
}

// StopAdmission 业务作用：无I/O撤销新的外层事务、独占会话和普通借用资格，让应用先保护入口再等待实际责任排干。
// 参数说明: 无。
// 返回：取消不可逆，已有同源事务仍可嵌套完成；不取消业务、等待驱动或关闭池，空来源无副作用。
func (s *Source) StopAdmission() {
	if s == nil || s.state == nil {
		return
	}
	state := s.state
	state.mu.Lock()
	if !state.closed {
		// 停止新准入后才观察排干，已受理事务仍允许同来源嵌套完成既有责任。
		state.closed = true
		if state.active == 0 && state.sessions.active == 0 && state.connections.active == 0 {
			close(state.done)
		}
	}
	state.mu.Unlock()
}

// InFlight 的业务作用：观察事务、独占会话和普通借用的真实外层责任，包含实际取池、驱动、关闭及最终观察。
// 参数说明: 无。
// 返回: 当前责任数；同源嵌套不重复计费，零值来源返回 0。
func (s *Source) InFlight() int {
	if s == nil || s.state == nil {
		return 0
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return s.state.active + s.state.sessions.active + s.state.connections.active
}
