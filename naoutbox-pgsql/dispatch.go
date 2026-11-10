package naoutbox_pgsql

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"time"

	"nasa/nalog"
	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrDispatchBusy      = errors.New("naoutbox-pgsql: dispatcher already active")
	ErrDispatchBackend   = errors.New("naoutbox-pgsql: dispatch persistence unconfirmed")
	ErrDispatchAuthority = errors.New("naoutbox-pgsql: dispatch authority absent")
	ErrDispatchCorrupt   = errors.New("naoutbox-pgsql: invalid persisted event or owner")
	ErrDispatchBudget    = errors.New("naoutbox-pgsql: first event exceeds batch budget")
	ErrDispatchAck       = errors.New("naoutbox-pgsql: exact event acknowledgement unconfirmed")
	ErrDispatchEntropy   = errors.New("naoutbox-pgsql: owner identity unavailable")
	ErrDispatchExhausted = errors.New("naoutbox-pgsql: owner fencing token exhausted")
)

type DispatcherConfig struct {
	Source          TransactionSource
	MaxBatch        int
	MaxBatchBytes   int64
	MaxPayloadBytes int
}

// DispatchResult区分外部接纳与整批本地事务确认；未确认结果可能已经落库，不能据错误重放业务。
type DispatchResult struct {
	Report         naoutbox_core.DispatchReport
	Acknowledged   int
	Claimed        bool
	FailedAttempts int
	DeadLettered   bool
}

// PostgreSQLDispatcher以持久租约与fencing协调显式单轮，副本共享资格，不创建后台续租或发布任务。
type PostgreSQLDispatcher struct {
	state *dispatchState
}

type dispatchState struct {
	source          TransactionSource
	identity        natx.SourceIdentity
	channel         string
	routing         *channelPolicy
	quotas          *tenantQuotaPolicy
	batchLimit      int
	byteLimit       int64
	payloadLimit    int
	active          atomic.Bool
	faults          [4]nalog.EventGate
	aggregateFaults [6]nalog.EventGate
}

type dispatchPublisher struct {
	state      *dispatchState
	claim      dispatchClaim
	publisher  naoutbox_core.OutboxPublisher
	backendErr error
	stopped    error
}

// NewPostgreSQLDispatcher 业务作用：冻结命名来源和批次预算，开放投递前核对事件表与租约权威合同。
// 参数说明：
// - ctx：原准备期限，不接受业务事务context。
// - config：原生pq、pgx或固定受管事务绑定，批次1至1024、字节1至256MiB、正文0至1MiB。
// 返回：global单轮dispatcher；配置、schema、初始化或模式不符拒绝，不执行DDL或取得池关闭权。
func NewPostgreSQLDispatcher(ctx context.Context, config DispatcherConfig) (*PostgreSQLDispatcher, error) {
	return newPostgreSQLDispatcher(ctx, config, "")
}

// newPostgreSQLDispatcher 业务作用：按冻结路由协议准备有界单轮，拒绝两种owner角色同时开放同一持久顺序域。
// 参数说明：
// - ctx：独立准备原预算。
// - config：同代际原生来源或受管事务绑定及有限批次配置。
// - channel：空串使用未分片协议，合法非空名称选择独立lane。
// 返回：完成事件与owner合同核对的执行器；配置、模式或SQL失败不开放发布。
func newPostgreSQLDispatcher(ctx context.Context, config DispatcherConfig, channel string) (*PostgreSQLDispatcher, error) {
	if ctx == nil || nilSource(config.Source) || config.MaxBatch < 1 || config.MaxBatch > 1024 || config.MaxBatchBytes < 1 || config.MaxBatchBytes > 256<<20 || config.MaxPayloadBytes < 0 || config.MaxPayloadBytes > naoutbox_core.MaxPayloadBytes {
		observeConfiguration(false)
		return nil, ErrInvalid
	}
	identity := config.Source.Identity()
	if identity.Generation == 0 || identity.Driver != "github.com/lib/pq.Driver" && identity.Driver != "github.com/jackc/pgx/v5/stdlib.Driver" {
		observeConfiguration(false)
		return nil, reject(ctx, ErrInvalid)
	}
	if _, err := natx.MandatoryConn(ctx); err == nil {
		// 准备不借用业务事务充当独立控制事务，拒绝也撤销原事务的提交资格。
		return nil, reject(ctx, natx.ErrSessionInTransaction)
	}
	routing, err := frozenChannelRoutes(ctx)
	if err != nil {
		return nil, err
	}
	if routing.laneMode != (channel != "") {
		// dispatch-global与dispatch-lane使用不同主键，冻结策略必须先确定协议，包含global回退lane。
		observeConfiguration(false)
		return nil, ErrMode
	}
	quotas, err := frozenTenantQuotas(ctx)
	if err != nil {
		return nil, err
	}
	d := &PostgreSQLDispatcher{state: &dispatchState{
		source:       config.Source,
		identity:     identity,
		channel:      channel,
		routing:      routing,
		quotas:       quotas,
		batchLimit:   config.MaxBatch,
		byteLimit:    config.MaxBatchBytes,
		payloadLimit: config.MaxPayloadBytes,
	}}
	if err := d.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validateSchemaWithPolicies(txCtx, conn, routing, quotas, true); err != nil {
			return err
		}
		return validateOwnerSchema(txCtx, conn)
	}); err != nil {
		return nil, dispatchFailure(err)
	}
	observeConfiguration(true)
	outboxLogger.Info("PostgreSQL outbox dispatcher prepared", "operation", "dispatch_prepared", "lane_mode", channel != "", "max_batch", config.MaxBatch, "max_batch_bytes", config.MaxBatchBytes, "max_payload_bytes", config.MaxPayloadBytes)
	if err := ctx.Err(); err != nil {
		return nil, dispatchFailure(err)
	}
	return d, nil
}

// DispatchBatch 业务作用：在持久global租约下保序发布有限批次，并以同一fenced事务原子确认成功前缀。
// 参数说明：
// - ctx：原轮次总期限，短事务及每条发布都不续期。
// - publisher：同步下游入口，只有接纳或业务去重确认才能返回nil。
// - limit：本轮最大候选数，1至构造时MaxBatch。
// 返回：Report保留外部确认；Acknowledged只在整前缀COMMIT确认后增加，失权、未知提交或未取得租约不冒充成功。
func (d *PostgreSQLDispatcher) DispatchBatch(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int) (result DispatchResult, err error) {
	return d.dispatch(ctx, publisher, limit, 0, false)
}

// DispatchBatchWithDLT 业务作用：显式累计确定性首失败预算，达到阈值时以原owner fencing事务原子写入死信事实。
// 参数说明：
// - ctx：原轮次总期限。
// - publisher：同步发布端，未知与瞬态结果必须保留Transient。
// - limit：本轮最大候选数，1至构造时MaxBatch。
// - maxAttempts：1至2147483647的失败轮次阈值，调用方须接受死信位置之后的事件可能先行落地。
// 返回：原成功前缀；失败计数和死信仅在整事务COMMIT确认后交付，提交未知不伪造确认。
func (d *PostgreSQLDispatcher) DispatchBatchWithDLT(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int, maxAttempts int) (DispatchResult, error) {
	return d.dispatch(ctx, publisher, limit, maxAttempts, true)
}

// dispatch 业务作用：共用持久owner及有界投递，普通入口不动预算，显式入口只为确定性首失败记账。
// 参数说明：
// - ctx：原轮次预算。
// - publisher：下游同步接纳入口。
// - limit：本轮最大候选数。
// - maxAttempts：显式死信阈值，普通模式为0。
// - dlt：是否明确启用确定性失败预算。
// 返回：接纳、成功前缀确认及失败记账独立保留证据，任何失权或未确认事务都不冒充成功。
func (d *PostgreSQLDispatcher) dispatch(ctx context.Context, publisher naoutbox_core.OutboxPublisher, limit int, maxAttempts int, dlt bool) (result DispatchResult, err error) {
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
	if ctx == nil || nilDispatchPublisher(publisher) || limit < 1 || limit > s.batchLimit || dlt && (maxAttempts < 1 || maxAttempts > 2147483647) {
		return result, reject(ctx, ErrInvalid)
	}
	if cause := ctx.Err(); cause != nil {
		category = 2
		return result, dispatchFailure(reject(ctx, cause))
	}
	if _, cause := natx.MandatoryConn(ctx); cause == nil {
		// 网络发布不能悬挂在业务事务中，也不能将控制事务隐式并入业务原子域。
		return result, reject(ctx, natx.ErrSessionInTransaction)
	}
	if s.source.Identity() != s.identity {
		return result, reject(ctx, ErrInvalid)
	}
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return result, reject(ctx, ErrDispatchBusy)
	}
	accepted = true
	claim, cause := s.claim(ctx)
	if cause != nil {
		return result, dispatchFailure(reject(ctx, cause))
	}
	if claim.token == 0 {
		category = 3
		return result, nil
	}
	result.Claimed = true
	pending, cause := s.poll(ctx, claim, limit)
	if cause != nil {
		return result, dispatchFailure(cause)
	}
	events := make([]naoutbox_core.OutboxEvent, len(pending))
	for i := range pending {
		events[i] = pending[i].event
	}
	fenced := &dispatchPublisher{
		state:     s,
		claim:     claim,
		publisher: publisher,
	}
	result.Report = naoutbox_core.DispatchInOrder(ctx, events, fenced)
	if fenced.backendErr != nil {
		return result, dispatchFailure(fenced.backendErr)
	}
	if result.Report.Published > 0 {
		// 接纳事实先于确认事务；整前缀COMMIT未知时不增加本地确认数，也不自动重新发布。
		if cause := s.acknowledge(ctx, claim, pending[:result.Report.Published]); cause != nil {
			return result, dispatchFailure(cause)
		}
		result.Acknowledged = result.Report.Published
	}
	if dlt && naoutbox_core.PublishClass(result.Report.FirstError) == naoutbox_core.Terminal && result.Report.Published < len(pending) {
		// 瞬态与未知结果不能以死信放弃收敛；只有直接确定性拒绝进入首失败的fenced记账事务。
		attempts, dead, cause := s.recordFailure(ctx, claim, pending[result.Report.Published], maxAttempts)
		if cause != nil {
			return result, dispatchFailure(cause)
		}
		result.FailedAttempts = attempts
		result.DeadLettered = dead
		if dead {
			// 持久死信事务先提交，诊断或释放失败不能撤销已确认的计数与离流时刻。
			outboxLogger.Warn("PostgreSQL outbox event left dispatch flow", "operation", "dispatch_dead", "source_generation", s.identity.Generation, "attempts", attempts)
		} else {
			outboxLogger.Debug("PostgreSQL outbox terminal attempt recorded", "operation", "dispatch_failed_attempt", "source_generation", s.identity.Generation, "attempts", attempts)
		}
	}
	// 只有本轮所有数据库结果均确认后才提前释放；异常、取消和失权保留租约到期门禁。
	if cause := s.release(ctx, claim); cause != nil {
		return result, dispatchFailure(cause)
	}
	return result, nil
}

// run 业务作用：在固定来源执行独立控制短事务，不把外部发布放入数据库事务，不丢失提交证据。
// 参数说明：
// - ctx：原预算。
// - action：同步SQL与结果流关闭责任。
// 返回：原Run裁决；来源代际变化拒绝，不按名称重新绑定。
func (s *dispatchState) run(ctx context.Context, action func(context.Context, natx.DBTX) error) error {
	if s.source.Identity() != s.identity {
		return ErrInvalid
	}
	return s.source.Run(ctx, func(txCtx context.Context) error {
		conn, err := s.source.Conn(txCtx)
		if err != nil {
			return err
		}
		if aggregate, _ := ctx.Value(aggregateExecutionKey{}).(bool); aggregate {
			// 独立聚合根轮转的所有控制事务共用原轮次期限，不能让锁等待占满发布资格。
			if err := boundAggregateTransaction(txCtx, conn); err != nil {
				return err
			}
		}
		return action(txCtx, conn)
	})
}

// nilDispatchPublisher 业务作用：在claim或SQL前拒绝类型化空发布端，不误认成成功接纳。
// 参数说明：
// - publisher：宿主提供的同步发布入口。
// 返回：空接口或空动态值为true，不调用任意业务方法。
func nilDispatchPublisher(publisher naoutbox_core.OutboxPublisher) bool {
	if publisher == nil {
		return true
	}
	v := reflect.ValueOf(publisher)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// Publish 业务作用：先确认原租约续租提交，再以原预算内最多25秒的子context同步发布，不遗弃迟到工作。
// 参数说明：
// - ctx：原轮次预算。
// - event：已验证并独立复制的持久事件。
// 返回：原接纳结果；失权禁止发布，子期限到期后仍等待真实返回，迟到nil保留接纳但停止新后缀。
func (p *dispatchPublisher) Publish(ctx context.Context, event naoutbox_core.OutboxEvent) error {
	if p.stopped != nil {
		return naoutbox_core.NewTransientPublishError(p.stopped)
	}
	if err := p.state.renew(ctx, p.claim); err != nil {
		p.backendErr = err
		return naoutbox_core.NewTransientPublishError(err)
	}
	sendCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	if err := sendCtx.Err(); err != nil {
		return naoutbox_core.NewTransientPublishError(err)
	}
	err := p.publisher.Publish(sendCtx, event)
	p.stopped = sendCtx.Err()
	return err
}

// InFlight 业务作用：观察当前实际轮次，包括发布、短事务、defer和最终日志，不预留后续资格。
// 参数说明: 无。
// 返回：有尚未退出的轮次为1，否则0；零值为0。
func (d *PostgreSQLDispatcher) InFlight() int {
	if d != nil && d.state != nil && d.state.active.Load() {
		return 1
	}
	return 0
}

// String 业务作用：防止默认诊断展开原来源、owner或事件材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d PostgreSQLDispatcher) String() string {
	return "naoutbox_pgsql.PostgreSQLDispatcher"
}

// GoString 业务作用：详细格式化同样不展开私有权威与连接材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (d PostgreSQLDispatcher) GoString() string {
	return d.String()
}
