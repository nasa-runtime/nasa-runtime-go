// Package naoutbox_pgsql 提供同事务Outbox追加、持久租约fencing投递、聚合根轮转与显式确定性死信预算。
// 写侧支持冻结lane路由、租户配额与提交唤醒；独立fencing保留角色按窗口、收据和批准清理终态，不提供后台调度。
package naoutbox_pgsql

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"

	"nasa/nalog"
	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrInvalid  = errors.New("naoutbox-pgsql: invalid configuration or event")
	ErrCapacity = errors.New("naoutbox-pgsql: operation capacity exhausted")
	ErrBackend  = errors.New("naoutbox-pgsql: append unconfirmed")
	ErrSchema   = errors.New("naoutbox-pgsql: incompatible schema")
	ErrMode     = errors.New("naoutbox-pgsql: incompatible accounting or channel mode")
	ErrConflict = errors.New("naoutbox-pgsql: stable event identity conflicts")
	ErrCorrupt  = errors.New("naoutbox-pgsql: corrupt stored event")
)

type TransactionSource interface {
	// Run 业务作用：加入固定来源的REQUIRED事务，嵌套错误撤销原提交资格。
	// 参数说明：
	// - ctx：原同源事务或独立操作预算。
	// - action：必须同步完成的数据库动作。
	// 返回：原事务裁决；最外层nil只表示提交确认。
	Run(ctx context.Context, action func(context.Context) error) error
	// Conn 业务作用：取得该来源的当前事务连接，不允许回退到独立池。
	// 参数说明：
	// - ctx：原Run交付的事务context。
	// 返回：活跃同源DBTX；来源或寿命不符时拒绝。
	Conn(ctx context.Context) (natx.DBTX, error)
	// Identity 业务作用：复验固定来源代际，避免同名换池越过原事务域。
	// 参数说明: 无。
	// 返回：不包含连接材料的只读来源描述。
	Identity() natx.SourceIdentity
}

type Config struct {
	Source          TransactionSource
	MaxOperations   int
	MaxPayloadBytes int
	CommitWakeup    *naoutbox_core.CommitWakeup
	ChannelWakeups  map[string]*naoutbox_core.CommitWakeup
}

// PostgreSQLOutbox只借用原来源，值副本共享操作额度；事件行不进入进程内缓存。
type PostgreSQLOutbox struct {
	state *appendState
}

type appendState struct {
	source          TransactionSource
	identity        natx.SourceIdentity
	limit           int
	payloadLimit    int
	active          atomic.Int64
	faults          [3]nalog.EventGate
	backlogFaults   [3]nalog.EventGate
	wakeup          *naoutbox_core.CommitWakeup
	channelWakeups  map[string]*channelWakeup
	routing         *channelPolicy
	quotas          *tenantQuotaPolicy
	quotaFaults     [3]nalog.EventGate
	quotaRejectGate nalog.EventGate
}

// NewPostgreSQLOutbox 业务作用：冻结来源、路由、配额和正文额度，接流前核对持久结构及初始化证据。
// 参数说明：
// - ctx：原启动检查预算。
// - config：命名natx来源或受管SQL绑定、并行1至1024、正文0至1MiB及可选同代际global和有限lane提示。
// 返回：可追加的固定store；非法配置、schema、历史路由冲突或配额事实拒绝，不隐式DDL或接管池。
func NewPostgreSQLOutbox(ctx context.Context, config Config) (*PostgreSQLOutbox, error) {
	if ctx == nil || nilSource(config.Source) || config.MaxOperations < 1 || config.MaxOperations > 1024 || config.MaxPayloadBytes < 0 || config.MaxPayloadBytes > naoutbox_core.MaxPayloadBytes {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	wakeup, err := freezeCommitWakeup(config.CommitWakeup, identity.Generation)
	if err != nil {
		observeConfiguration(false)
		return nil, err
	}
	channelWakeups, err := freezeChannelWakeups(config.ChannelWakeups, identity.Generation)
	if err != nil {
		observeConfiguration(false)
		return nil, err
	}
	routing, err := frozenChannelRoutes(ctx)
	if err != nil {
		return nil, err
	}
	quotas, err := frozenTenantQuotas(ctx)
	if err != nil {
		return nil, err
	}
	outbox := &PostgreSQLOutbox{state: &appendState{
		source:         config.Source,
		identity:       identity,
		limit:          config.MaxOperations,
		payloadLimit:   config.MaxPayloadBytes,
		wakeup:         wakeup,
		channelWakeups: channelWakeups,
		routing:        routing,
		quotas:         quotas,
	}}
	if err := outbox.state.run(ctx, false, func(txCtx context.Context, conn natx.DBTX) error {
		return validateSchemaWithPolicies(txCtx, conn, routing, quotas, true)
	}); err != nil {
		return nil, err
	}
	observeConfiguration(true)
	outboxLogger.Info("PostgreSQL outbox append prepared", "operation", "prepared", "max_operations", config.MaxOperations, "max_payload_bytes", config.MaxPayloadBytes, "lane_mode", routing.laneMode, "routes", len(routing.keys), "channel_wakeups", len(channelWakeups))
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if wakeup != nil || len(channelWakeups) != 0 {
		// 准备期间停止的提示来源不能作为新store的可用配置交付；不接管或替换其所有者。
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if wakeup != nil && wakeup.Snapshot().Stopped || channelWakeupsStopped(channelWakeups) {
			observeConfiguration(false)
			return nil, ErrInvalid
		}
	}
	return outbox, nil
}

// nilSource 业务作用：拒绝接口中的类型化空来源，避免取得虚假的连接身份。
// 参数说明：
// - source：宿主提供的固定事务来源。
// 返回：空接口或可空动态值为nil时true。
func nilSource(source TransactionSource) bool {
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

// Append 业务作用：以system归因在原同源事务追加，事务外使用独立REQUIRED提交。
// 参数说明：
// - ctx：原业务事务或独立追加预算。
// - event：稳定UTF-8事件；自报Tenant不作为写入权威。
// 返回：环境事务内nil只表示语句成功，仍须外层提交；事务外nil表示本次提交确认，未知结果不自动重试。
func (o *PostgreSQLOutbox) Append(ctx context.Context, event naoutbox_core.OutboxEvent) error {
	return o.append(ctx, event, naoutbox_core.SystemTenant, false)
}

// AppendTransactional 业务作用：只在原业务事务内追加关键事件，缺失事务时禁止独立提交回退。
// 参数说明：
// - ctx：必须携带活跃同源事务的原context。
// - event：与业务共同提交的稳定事件，固定system归因。
// 返回：语句完成时nil，外层仍须提交；缺失、跨源、退役或SQL失败拒绝并保留原提交证据。
func (o *PostgreSQLOutbox) AppendTransactional(ctx context.Context, event naoutbox_core.OutboxEvent) error {
	return o.append(ctx, event, naoutbox_core.SystemTenant, true)
}

// AppendTransactionalWithContext 业务作用：在同业务事务持久保存受信租户归因，不接受正文或事件自报身份。
// 参数说明：
// - ctx：原活跃同源事务context。
// - writeContext：宿主已认证的固定租户；命中冻结上限时在原事务预留名额。
// - event：原稳定事件及正文。
// 返回：本事务内追加完成时nil；零上下文、参数、容量及SQL错误使已有事务rollback-only。
func (o *PostgreSQLOutbox) AppendTransactionalWithContext(ctx context.Context, writeContext naoutbox_core.OutboxWriteContext, event naoutbox_core.OutboxEvent) error {
	return o.append(ctx, event, writeContext.Tenant(), true)
}

// append 业务作用：共用同来源事务和冻结通道写入路径，先复验归因、路由与事件边界再发送INSERT。
// 参数说明：
// - ctx：原事务或操作预算。
// - event：调用期间不得并发修改的事件。
// - tenant：入口确定的受信归因。
// - mandatory：是否禁止事务外独立提交。
// 返回：语句及所需提交均确认时nil；任何失败保留原错误并撤销已有事务提交资格。
func (o *PostgreSQLOutbox) append(ctx context.Context, event naoutbox_core.OutboxEvent, tenant string, mandatory bool) error {
	if o == nil || o.state == nil {
		return ErrInvalid
	}
	event.Tenant = tenant
	return o.state.run(ctx, mandatory, func(txCtx context.Context, conn natx.DBTX) error {
		if naoutbox_core.ValidateEvent(event, o.state.payloadLimit) != nil {
			return ErrInvalid
		}
		if o.state.routing == nil {
			return ErrInvalid
		}
		channel, err := o.state.routing.routes.Resolve(event.AggregateType)
		if err != nil {
			return err
		}
		// 仅新增事实占用名额，精确重复在满额时仍须核对完整内容，不能仅凭相同ID免除审计。
		reserved, duplicate, err := o.state.reserveQuota(txCtx, conn, event, channel)
		if err != nil || duplicate {
			return err
		}
		var trace any
		if event.Traceparent != nil {
			trace = *event.Traceparent
		}
		body := event.Payload
		if body == nil {
			body = []byte{}
		}
		result, err := conn.ExecContext(txCtx, insertEvent, event.EventID, event.AggregateType, event.AggregateID, event.EventType, body, trace, tenant, channel)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count == 0 {
			// 同内容重复没有新增持久事件，不登记新提示；目标身份本身仍须完整复验。
			if err := verifyDuplicate(txCtx, conn, event, o.state.payloadLimit, channel); err != nil {
				return err
			}
			if reserved {
				// 并发INSERT使本轮成为重复时，必须在原事务撤回预留，不能让重放永久消耗名额。
				return releaseQuota(txCtx, conn, tenant, o.state.quotas)
			}
			return nil
		}
		if count != 1 {
			return ErrSchema
		}
		// 新行也只在原最外层明确提交后唤醒；登记失败交由原事务回滚，不能按语句成功提前通知。
		return o.state.registerCommitNotification(txCtx, channel)
	})
}

// reject 业务作用：在无SQL的拒绝路径也撤销原环境事务提交资格，防止忽略同源操作失败后提交业务。
// 参数说明：
// - ctx：可能带活跃事务的原context。
// - cause：原拒绝原因。
// 返回：原错误或带rollback-only证据的嵌套结果；不取得替代池或另开事务。
func reject(ctx context.Context, cause error) error {
	if ctx != nil {
		if _, err := natx.MandatoryConn(ctx); err == nil {
			// 已退役来源仍不能让业务忽略原同源操作失败；仅撤销原事务的提交权。
			return natx.Run(ctx, func(context.Context) error {
				return cause
			})
		}
	}
	return cause
}

// run 业务作用：保留真实SQL、提交或回滚和最终观察的操作额度，严格加入固定来源事务。
// 参数说明：
// - ctx：原事务或操作预算。
// - mandatory：是否要求当前已经存在同源事务。
// - action：同步SQL及所有行关闭责任。
// 返回：原失败保留为安全默认摘要；提交未知绝不转为接纳成功或自动重跑。
func (s *appendState) run(ctx context.Context, mandatory bool, action func(context.Context, natx.DBTX) error) (err error) {
	return s.runObserved(ctx, mandatory, action, s.observe)
}

// runObserved 业务作用：共用固定来源与真实操作额度，为追加和账本维护保留独立的最终诊断。
// 参数说明：
// - ctx：原预算或同源事务context。
// - mandatory：是否禁止事务外回退。
// - action：同步SQL动作及实际关闭责任。
// - observe：固定来源的结果观察，不得提前归还额度。
// 返回：原事务裁决及安全错误链；真实SQL、回滚、Close和日志结束前不释放操作责任。
func (s *appendState) runObserved(ctx context.Context, mandatory bool, action func(context.Context, natx.DBTX) error, observe func(error)) (err error) {
	err = ErrBackend
	accepted := false
	defer func() {
		if accepted {
			defer s.active.Add(-1)
		}
		observe(err)
	}()
	if ctx == nil {
		return ErrInvalid
	}
	if cause := ctx.Err(); cause != nil {
		return &appendFailure{
			cause:    reject(ctx, cause),
			canceled: true,
		}
	}
	if s.source.Identity() != s.identity {
		return reject(ctx, ErrInvalid)
	}
	for {
		active := s.active.Load()
		if active >= int64(s.limit) {
			return reject(ctx, ErrCapacity)
		}
		if s.active.CompareAndSwap(active, active+1) {
			accepted = true
			break
		}
	}
	if mandatory {
		// 先验证原事务，不能把关键业务事件悄悄转成另一个独立事务。
		if _, err := s.source.Conn(ctx); err != nil {
			return failure(reject(ctx, err))
		}
	}
	err = s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		return action(txCtx, conn)
	})
	if err != nil {
		return failure(reject(ctx, err))
	}
	return nil
}

// String 业务作用：避免普通诊断展开借入来源或连接材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o PostgreSQLOutbox) String() string {
	return "naoutbox_pgsql.PostgreSQLOutbox"
}

// GoString 业务作用：保持详细格式化不展开私有来源。
// 参数说明: 无。
// 返回：固定类型摘要。
func (o PostgreSQLOutbox) GoString() string {
	return o.String()
}
