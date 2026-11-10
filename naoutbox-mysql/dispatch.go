package naoutbox_mysql

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sync/atomic"

	"nasa/nalog"
	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrDispatchBusy      = errors.New("naoutbox-mysql: dispatcher already active")
	ErrDispatchBackend   = errors.New("naoutbox-mysql: dispatch persistence unconfirmed")
	ErrDispatchAuthority = errors.New("naoutbox-mysql: dispatch authority absent")
	ErrDispatchCorrupt   = errors.New("naoutbox-mysql: invalid persisted event")
	ErrDispatchBudget    = errors.New("naoutbox-mysql: first event exceeds batch budget")
	ErrDispatchAck       = errors.New("naoutbox-mysql: exact event acknowledgement unconfirmed")
)

type SessionSource interface {
	// WithSession 业务作用：保留固定物理会话直到发布、SQL和实际退役全部结束。
	// 参数说明：
	// - ctx：原轮次总期限。
	// - action：同步等待全部会话工作的闭包。
	// 返回：原会话和关闭证据；不能把作用域取消当作物理关闭确认。
	WithSession(ctx context.Context, action func(context.Context, *natx.Session) error) error
	// Identity 业务作用：复验会话与启动检查属于同一来源代际。
	// 参数说明: 无。
	// 返回：固定来源描述，不授予按名称换池的权力。
	Identity() natx.SourceIdentity
}

type DispatcherConfig struct {
	Source          TransactionSource
	Sessions        SessionSource
	MaxBatch        int
	MaxBatchBytes   int64
	MaxPayloadBytes int
}

// DispatchResult区分下游接纳与数据库确认；错误或进程退出后未确认部分可能重复投递。
type DispatchResult struct {
	Report         naoutbox_core.DispatchReport
	Acknowledged   int
	Claimed        bool
	FailedAttempts int
	DeadLettered   bool
}

// MySQLDispatcher只运行宿主显式调用的有界单轮，副本共享唯一轮次资格，不创建后台任务。
type MySQLDispatcher struct {
	state *dispatchState
}

type dispatchState struct {
	sessions     SessionSource
	identity     natx.SourceIdentity
	channel      string
	routing      *channelPolicy
	batchLimit   int
	byteLimit    int64
	payloadLimit int
	active       atomic.Bool
	faults       [4]nalog.EventGate
}

// NewMySQLDispatcher 业务作用：冻结同源事务与会话入口，开放投递前只读核对global无配额合同。
// 参数说明：
// - ctx：原准备期限，不接受业务事务context。
// - config：同代际原生来源或分别受管的事务与会话绑定，批次1至1024、字节1至256MiB、正文0至1MiB。
// 返回：无后台任务的单轮dispatcher；配置、模式、来源或连接检查失败拒绝，不迁移表或取得池关闭权。
func NewMySQLDispatcher(ctx context.Context, config DispatcherConfig) (*MySQLDispatcher, error) {
	return newMySQLDispatcher(ctx, config, "")
}

// newMySQLDispatcher 业务作用：共用来源与预算检查，按冻结通道协议准备唯一轮次执行器。
// 参数说明：
// - ctx：独立准备的原预算。
// - config：同代际事务与会话入口及有界批次配置。
// - channel：空串选择未分片协议，合法非空名称选择独立lane协议。
// 返回：完成只读模式及实际会话核对的执行器；模式不符在开放发布前拒绝。
func newMySQLDispatcher(ctx context.Context, config DispatcherConfig, channel string) (*MySQLDispatcher, error) {
	if ctx == nil || nilSource(config.Source) || dispatchNil(config.Sessions) || config.MaxBatch < 1 || config.MaxBatch > 1024 || config.MaxBatchBytes < 1 || config.MaxBatchBytes > 256<<20 || config.MaxPayloadBytes < 0 || config.MaxPayloadBytes > naoutbox_core.MaxPayloadBytes {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/go-sql-driver/mysql.MySQLDriver" || config.Sessions.Identity() != identity {
		observeConfiguration(false)
		return nil, reject(ctx, ErrInvalid)
	}
	if _, err := natx.MandatoryConn(ctx); err == nil {
		// 准备不能借业务事务伪装为独立会话，拒绝同时撤销原事务的提交资格。
		return nil, reject(ctx, natx.ErrSessionInTransaction)
	}
	routing, err := frozenChannelRoutes(ctx)
	if err != nil {
		return nil, err
	}
	if routing.laneMode != (channel != "") {
		// 两种claim锁名不同，必须由同一冻结声明确定协议，包含lane模式下的global回退通道。
		observeConfiguration(false)
		return nil, ErrMode
	}
	err = config.Source.Run(ctx, func(txCtx context.Context) error {
		conn, err := config.Source.Conn(txCtx)
		if err != nil {
			return err
		}
		return validateSchemaWithRouting(txCtx, conn, routing)
	})
	if err != nil {
		return nil, dispatchFailure(err)
	}
	dispatcher := &MySQLDispatcher{state: &dispatchState{
		sessions:     config.Sessions,
		identity:     identity,
		channel:      channel,
		routing:      routing,
		batchLimit:   config.MaxBatch,
		byteLimit:    config.MaxBatchBytes,
		payloadLimit: config.MaxPayloadBytes,
	}}
	// 启动时实际借用一次原会话，确认容量已启用、连接字符集和自动提交满足确认语句的持久语义。
	if err := config.Sessions.WithSession(ctx, func(_ context.Context, session *natx.Session) error {
		return validateDispatchSessionMode(session, channel != "")
	}); err != nil {
		return nil, dispatchFailure(err)
	}
	observeConfiguration(true)
	outboxLogger.Info("MySQL outbox dispatcher prepared", "operation", "dispatch_prepared", "lane_mode", channel != "", "max_batch", config.MaxBatch, "max_batch_bytes", config.MaxBatchBytes, "max_payload_bytes", config.MaxPayloadBytes)
	if err := ctx.Err(); err != nil {
		return nil, dispatchFailure(err)
	}
	return dispatcher, nil
}

// dispatchNil 业务作用：在SQL或发布之前拒绝接口内类型化空值，避免伪造有效入口。
// 参数说明：
// - value：会话入口或发布端。
// 返回：空接口或空动态值为true，不调用任意业务方法。
func dispatchNil(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// DispatchBatch 业务作用：取得跨进程唯一会话锁后保序发布有限前缀，只为真实下游确认更新精确持久身份。
// 参数说明：
// - ctx：整轮原总期限，覆盖取池、claim、读取、发布和确认，不为单事件续期。
// - publisher：同步发布端，只有下游已接纳或已去重才能返回nil。
// - limit：本轮最大事件数，1至构造时MaxBatch。
// 返回：Report保留下游成功前缀，Acknowledged仅计已确认的数据库更新；锁未取得时Claimed=false且无副作用，存储或关闭未确认另返error。
func (d *MySQLDispatcher) DispatchBatch(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int) (result DispatchResult, err error) {
	return d.dispatch(ctx, publisher, limit, 0, false)
}

// DispatchBatchWithDLT 业务作用：显式允许确定性失败累计预算并进入本地死信，达到阈值后后续事件可以继续投递。
// 参数说明：
// - ctx：原轮次总期限。
// - publisher：同步发布端，未知或瞬态结果必须声明Transient。
// - limit：本轮最多候选数，1至构造时MaxBatch。
// - maxAttempts：1至2147483647的确定性失败轮次阈值，启用前须接受该位置不再阻塞后续事件的业务取舍。
// 返回：原成功前缀与首错；FailedAttempts和DeadLettered仅在失败行的原子更新已确认时交付，Transient不消耗预算。
func (d *MySQLDispatcher) DispatchBatchWithDLT(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int, maxAttempts int) (DispatchResult, error) {
	return d.dispatch(ctx, publisher, limit, maxAttempts, true)
}

// dispatch 业务作用：共用唯一会话claim与保序投递，普通入口不改变失败预算，显式死信入口只处理确定性首失败。
// 参数说明：
// - ctx：整轮原总期限。
// - publisher：同步接纳确认入口。
// - limit：本轮最大候选数。
// - maxAttempts：显式死信模式的失败阈值，普通模式为0。
// - dlt：是否明确启用确定性失败预算。
// 返回：已接纳、持久确认与失败预算分别保留证据，存储、关闭或权威未确认返回脱敏错误。
func (d *MySQLDispatcher) dispatch(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int, maxAttempts int, dlt bool) (result DispatchResult, err error) {
	if d == nil || d.state == nil {
		return result, ErrInvalid
	}
	s := d.state
	err = naoutbox_core.ErrInterrupted
	accepted, category := false, 0
	defer func() {
		if accepted {
			defer s.active.Store(false)
		}
		cause := err
		if cause == nil {
			cause = result.Report.FirstError
		}
		s.observe(cause, category)
	}()
	if ctx == nil || dispatchNil(publisher) || limit < 1 || limit > s.batchLimit || dlt && (maxAttempts < 1 || maxAttempts > 2147483647 || s.channel != "") {
		return result, reject(ctx, ErrInvalid)
	}
	if cause := ctx.Err(); cause != nil {
		category = 2
		return result, dispatchFailure(reject(ctx, cause))
	}
	if s.sessions.Identity() != s.identity {
		return result, reject(ctx, ErrInvalid)
	}
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return result, reject(ctx, ErrDispatchBusy)
	}
	accepted = true
	err = s.sessions.WithSession(ctx, func(scopeCtx context.Context, session *natx.Session) error {
		if err := validateDispatchSessionMode(session, s.channel != ""); err != nil {
			return err
		}
		var claimed sql.NullInt64
		claimSQL := `SELECT GET_LOCK(SHA2(CONCAT('nasa-outbox:',DATABASE()),256),0)`
		var claimArgs []any
		if s.channel != "" {
			claimSQL = claimChannelDispatch
			claimArgs = []any{s.channel}
		}
		// 请求发出后即可能已在服务端持锁；作用域始终真实弃置原会话，取消不等同于锁未取得。
		if err := session.Scan(claimSQL, claimArgs, &claimed); err != nil {
			return err
		}
		if !claimed.Valid {
			// NULL不是其它owner正常持锁的证据，不能把数据库拒绝当作空批次成功。
			return ErrDispatchAuthority
		}
		if claimed.Int64 == 0 {
			category = 3
			return nil
		}
		if claimed.Int64 != 1 {
			return ErrDispatchAuthority
		}
		result.Claimed = true
		pending, err := s.poll(session, limit)
		if err != nil {
			return err
		}
		events := make([]naoutbox_core.OutboxEvent, len(pending))
		for i := range pending {
			events[i] = pending[i].event
		}
		publisher := &dispatchPublisher{
			session:   session,
			publisher: publisher,
			channel:   s.channel,
		}
		result.Report = naoutbox_core.DispatchInOrder(scopeCtx, events, publisher)
		if publisher.backendErr != nil {
			return publisher.backendErr
		}
		// 发布端接纳先于本地确认；更新或回包丢失后仍可能重投，不能把未确认后缀标为成功。
		for _, row := range pending[:result.Report.Published] {
			if err := checkDispatchAuthorityMode(session, s.channel); err != nil {
				return err
			}
			statement := markDispatched
			args := []any{row.id, row.event.EventID}
			if s.channel != "" {
				statement = markChannelDispatched
				args = append(args, s.channel, s.channel)
			}
			update, err := session.Exec(statement, args...)
			if err != nil {
				return err
			}
			count, err := update.RowsAffected()
			if err != nil {
				return err
			}
			if count != 1 {
				return ErrDispatchAck
			}
			result.Acknowledged++
		}
		if dlt && naoutbox_core.PublishClass(result.Report.FirstError) == naoutbox_core.Terminal && result.Report.Published < len(pending) {
			// 只有发布端直接声明确定性拒绝才累计首失败；取消、网络未知与失权不能借死信放弃收敛。
			attempts, dead, err := recordDispatchFailure(session, pending[result.Report.Published], maxAttempts)
			if err != nil {
				return err
			}
			result.FailedAttempts = attempts
			result.DeadLettered = dead
			if dead {
				// 持久离流状态先于诊断生效，日志异常不能把已进入死信的事件重新解释成待投。
				outboxLogger.Warn("MySQL outbox event left dispatch flow", "operation", "dispatch_dead", "source_generation", s.identity.Generation, "attempts", attempts)
			} else {
				outboxLogger.Debug("MySQL outbox terminal attempt recorded", "operation", "dispatch_failed_attempt", "source_generation", s.identity.Generation, "attempts", attempts)
			}
		}
		return nil
	})
	if err != nil {
		// 未取得锁的正常竞争也必须完成真实退役；关闭失败不能沿用竞争INFO而掩盖未知责任。
		category = 0
		return result, dispatchFailure(reject(ctx, err))
	}
	return result, nil
}

// InFlight 业务作用：观察本dispatcher的实际轮次责任，包括最终日志，不预留后续claim资格。
// 参数说明: 无。
// 返回：当前无轮次为0，取池、发布、确认、退役或日志尚未结束为1；零值为0。
func (d *MySQLDispatcher) InFlight() int {
	if d != nil && d.state != nil && d.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：防止默认诊断展开固定来源、发布端或数据库材料。
// 参数说明: 无。
// 返回：固定dispatcher类型摘要。
func (d MySQLDispatcher) String() string {
	return "naoutbox_mysql.MySQLDispatcher"
}

// GoString 业务作用：详细格式化同样不展开原来源与事件内容。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d MySQLDispatcher) GoString() string {
	return d.String()
}
