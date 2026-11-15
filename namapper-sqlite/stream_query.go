package namappersqlite

import (
	"context"
	"log/slog"

	core "nasa/namapper-core"
	sqlite "nasa/natx-sqlite"
)

type StreamQueryConfig[T any] QueryConfig[T]

// StreamQuery声明目录stream方法的只读游标，可同步消费或显式准备拥有型流，不提供缓存、完整缓冲、写返回或连接控制权。
type StreamQuery[T any] struct {
	state *queryState[T]
}

// StreamResult记录已经进入消费者的业务行，失败不撤销此前副作用，Exhausted仅在完整EOF及最终来源复验成功时成立。
type StreamResult struct {
	Rows      uint64
	Exhausted bool
}

// NewStreamQuery 业务作用：把静态stream目录身份与原SQLite来源、逐行映射和传播规则绑定，查询方法不能冒充独立流观察。
// 参数说明：
// - ctx：独立准备预算，不携带SQL执行域。
// - client：原固定来源与目录的client，不按名称更换实例。
// - config：Operation必须stream，精确模板与必填同步Decode，Write=false及完整原生预算；TxMode保持auto/mandatory/never规则。
// 返回：可同步消费或纯准备拥有型流的不可变声明，不prepare或执行SQL，不取得owner或自动创建事务。
func NewStreamQuery[T any](ctx context.Context, client *Client, config StreamQueryConfig[T]) (*StreamQuery[T], error) {
	query, err := newQuery(ctx, client, QueryConfig[T](config), queryPolicy{
		stream: true,
	})
	if err != nil {
		return nil, err
	}
	return &StreamQuery[T]{state: query.state}, nil
}

// Run 业务作用：在原来源执行stream方法并逐行同步交付，原生及消费全部实际退出后才归还借用和发布终态。
// 参数说明：
// - ctx：原总预算及方法传播资格，逐行消费另受来源StreamIdleTimeout约束。
// - args：原结构绑定顺序的稳定显式SQLite参数。
// - consume：必填同步消费者，Decode令牌封闭后接收独立T，须等待全部派生工作及defer。
// 返回：已经进入消费者的行数及完整EOF事实；失败仍保留部分行，不提供提前成功停止或拥有型异步迭代，不自动重放。
func (q *StreamQuery[T]) Run(ctx context.Context, args []sqlite.SQLValue, consume func(context.Context, T) error) (StreamResult, error) {
	if q == nil || q.state == nil || ctx == nil {
		observePreparation(false)
		return StreamResult{}, ErrInvalid
	}
	state := q.state
	var result StreamResult
	var deliver func(context.Context, T) error
	if consume != nil {
		deliver = func(ctx context.Context, value T) error {
			result.Rows++
			return consume(ctx, value)
		}
	}
	_, err := (&Query[T]{state: state}).run(ctx, args, queryDelivery[T]{
		each:    true,
		stream:  true,
		consume: deliver,
	})
	result.Exhausted = err == nil
	return result, err
}

// String 业务作用：默认流声明展示不展开模板、来源或宿主映射器。
// 参数说明: 无。
// 返回：固定类型摘要。
func (q StreamQuery[T]) String() string {
	return "namappersqlite.StreamQuery"
}

// GoString 业务作用：详细流声明展示同样保护原业务材料。
// 参数说明: 无。
// 返回：固定摘要。
func (q StreamQuery[T]) GoString() string {
	return q.String()
}

// LogValue 业务作用：结构日志不隐式展开流声明。
// 参数说明: 无。
// 返回：固定摘要值，不读取目录或来源。
func (q StreamQuery[T]) LogValue() slog.Value {
	return slog.StringValue(q.String())
}

// observeStream 业务作用：在取得原连接及完整参数后计量真正流读取、消费与finalize，连接等待不进入流活跃时间。
// 参数说明：
// - ctx：已接纳的原Source执行预算。
// - connection：当前唯一执行许可，不转授给观察者。
// - statement：本次完整冻结只读SQL与参数。
// - consume：原同步业务消费者，解码时间不进入消费者计费。
// - stage：当前固定失败阶段，分类不展开宿主原因。
// - mapped：已经正常完成消费的行数，与进入消费者的部分行事实分开。
// - report：原本次独占原生事实，不能用于提前归还资源。
// 返回：真实读取原原因；观测不能登记时仅累计跳过并在同一Source责任内降级诊断，不改变SQL与事务裁决。
func (s *queryState[T]) observeStream(ctx context.Context, connection *sqlite.Connection, statement *sqlite.Statement, consume func(context.Context, T) error, stage *FailureStage, mapped *int, report *sqlite.StatementReport) error {
	entered := false
	_, err := core.ObserveMapperStream(ctx, s.client.streams.observer, s.method, func(ctx context.Context, scope *core.MapperStreamScope) (struct{}, core.MapperStreamOutcome, error) {
		entered = true
		returned := false
		defer func() {
			if !returned {
				// 登记诊断或读取异常必须先撤销原连接资格，Core随后发布的异常终态不能先于控制域保护。
				connection.Reject()
			}
		}()
		s.client.streams.observeRegistration(true, s.client.identity.OwnerID)
		cause := s.streamRows(ctx, connection, statement, consume, scope, stage, mapped, report)
		outcome := core.MapperStreamCompleted
		if cause != nil {
			// 原Native流已先封闭失败资格，诊断只识别实际阶段及本包名义原生取消，不调用任意宿主错误方法。
			outcome = core.MapperStreamError
			if *stage == StageStatement {
				if execution, known := cause.(*sqlite.ExecutionError); known && execution != nil {
					if fixed := execution.Unwrap(); fixed == context.Canceled || fixed == context.DeadlineExceeded {
						outcome = core.MapperStreamCancelled
					}
				}
			}
		}
		returned = true
		return struct{}{}, outcome, cause
	})
	if entered {
		return err
	}
	s.client.streams.skip()
	s.client.streams.observeRegistration(false, s.client.identity.OwnerID)
	return s.streamRows(ctx, connection, statement, consume, nil, stage, mapped, report)
}
