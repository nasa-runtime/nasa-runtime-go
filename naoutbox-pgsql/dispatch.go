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
	Report       naoutbox_core.DispatchReport
	Acknowledged int
	Claimed      bool
}

// PostgreSQLDispatcher以持久租约与fencing协调显式单轮，副本共享资格，不创建后台续租或发布任务。
type PostgreSQLDispatcher struct {
	state *dispatchState
}

type dispatchState struct {
	source       TransactionSource
	identity     natx.SourceIdentity
	batchLimit   int
	byteLimit    int64
	payloadLimit int
	active       atomic.Bool
	faults       [4]nalog.EventGate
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
// 返回：global无配额的单轮dispatcher；配置、schema或模式不符拒绝，不执行DDL或取得池关闭权。
func NewPostgreSQLDispatcher(ctx context.Context, config DispatcherConfig) (*PostgreSQLDispatcher, error) {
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
	d := &PostgreSQLDispatcher{state: &dispatchState{
		source:       config.Source,
		identity:     identity,
		batchLimit:   config.MaxBatch,
		byteLimit:    config.MaxBatchBytes,
		payloadLimit: config.MaxPayloadBytes,
	}}
	if err := d.state.run(ctx, func(txCtx context.Context, conn natx.DBTX) error {
		if err := validateSchema(txCtx, conn); err != nil {
			return err
		}
		return validateOwnerSchema(txCtx, conn)
	}); err != nil {
		return nil, dispatchFailure(err)
	}
	observeConfiguration(true)
	outboxLogger.Info("PostgreSQL outbox dispatcher prepared", "operation", "dispatch_prepared", "max_batch", config.MaxBatch, "max_batch_bytes", config.MaxBatchBytes, "max_payload_bytes", config.MaxPayloadBytes)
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
	if ctx == nil || nilDispatchPublisher(publisher) || limit < 1 || limit > s.batchLimit {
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
