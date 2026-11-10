package naoutbox_pgsql

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"nasa/naoutbox-core"
	"nasa/natx"
)

var (
	ErrAggregateHeadLocked = errors.New("naoutbox-pgsql: aggregate head locked")
	ErrAggregateBudget     = errors.New("naoutbox-pgsql: aggregate event exceeds budget")
)

type aggregateExecutionKey struct{}
type aggregateKey struct {
	typeName string
	id       string
}

// AggregateCursor仅保留一个任务的有界轮转位置，不持有正文或数据库权威；首次使用后不得复制。
// 游标绑定同一来源代际；切换来源须先Reset。多个副本的本地位置不构成分布式公平承诺。
type AggregateCursor struct {
	mu       sync.Mutex
	active   bool
	bound    bool
	identity natx.SourceIdentity
	last     aggregateKey
}

// Reset 业务作用：在任务停止后清除本地位置与来源绑定，使下一轮从当前待投递集合起点开始。
// 参数说明: 无。
// 返回：空游标拒绝，正在执行或输出日志时返回ErrDispatchBusy；成功不改变事件、租约或配额。
func (c *AggregateCursor) Reset() error {
	if c == nil {
		return ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active {
		// 位置在整轮结束前仍属于原任务，重置不能使另一执行者并发覆盖它。
		return ErrDispatchBusy
	}
	c.bound = false
	c.identity = natx.SourceIdentity{}
	c.last = aggregateKey{}
	return nil
}

// acquire 业务作用：在读取位置前独占游标并复验来源，避免跨任务位置竞争与隐式来源切换。
// 参数说明：
// - identity：当前执行器冻结的原来源代际。
// 返回：独立位置快照；忙或来源不一致时不改变原位置。
func (c *AggregateCursor) acquire(identity natx.SourceIdentity) (aggregateKey, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active {
		return aggregateKey{}, ErrDispatchBusy
	}
	if c.bound && c.identity != identity {
		// 游标不授予跨来源资格；调用方必须先结束原任务并明确重置。
		return aggregateKey{}, ErrInvalid
	}
	c.active = true
	c.bound = true
	c.identity = identity
	return c.last, nil
}

// advance 业务作用：在候选明确完成或头锁明确回滚后推进本地机会，不把发布失败根长期固定为首根。
// 参数说明：
// - key：已确认有界的聚合根身份。
// 返回：只更新原独占位置，克隆字段避免保留无关底层缓冲。
func (c *AggregateCursor) advance(key aggregateKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.last = aggregateKey{
		typeName: strings.Clone(key.typeName),
		id:       strings.Clone(key.id),
	}
}

// release 业务作用：在轮次及日志真实退出后归还游标的本地执行资格。
// 参数说明: 无。
// 返回：保留最近已确认位置，允许下一轮继续轮转。
func (c *AggregateCursor) release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active = false
}

// String 业务作用：避免普通诊断展开聚合根、来源或轮转位置。
// 参数说明: 无。
// 返回：固定游标类型摘要。
func (c *AggregateCursor) String() string {
	return "naoutbox_pgsql.AggregateCursor"
}

// GoString 业务作用：详细格式化保持聚合根身份私有且不复制内部互斥状态。
// 参数说明: 无。
// 返回：固定游标类型摘要。
func (c *AggregateCursor) GoString() string {
	return c.String()
}

// DispatchNextAggregate 业务作用：在原global租约下轮转聚合根，每轮至多发布该根最早的一个待确认事件。
// 参数说明：
// - ctx：独立轮次原期限，进一步收紧至30秒；到期仍等待实际发布、SQL和日志退出。
// - publisher：同步下游入口，只有真实接纳或去重确认才能返回nil。
// - cursor：同一派发任务独占的本地位置，零值可用，重启允许从头开始。
// 返回：发布与本地提交分别计数；锁住或超过构造预算的头事件以Transient暂缓且保留原行。
// 与global批次共用owner，不接受lane模式，不保证跨根顺序；同根生产者必须串行提交。
func (d *PostgreSQLDispatcher) DispatchNextAggregate(ctx context.Context, publisher naoutbox_core.OutboxPublisher, cursor *AggregateCursor) (result DispatchResult, err error) {
	if d == nil || d.state == nil {
		return result, ErrInvalid
	}
	started := time.Now()
	s := d.state
	accepted, cursorAccepted, category := false, false, 0
	err = naoutbox_core.ErrInterrupted
	defer func() {
		if accepted {
			defer s.active.Store(false)
		}
		if cursorAccepted {
			defer cursor.release()
		}
		cause := err
		if cause == nil {
			cause = result.Report.FirstError
		}
		s.observeAggregate(cause, category, result)
	}()
	// 控制SQL和网络发布必须独立于业务原子域，拒绝也撤销原业务提交资格。
	if cause := natx.RequireIndependentContext(ctx); cause != nil {
		if cause == context.Canceled || cause == context.DeadlineExceeded {
			category = 2
		}
		return result, dispatchFailure(cause)
	}
	if cursor == nil || nilDispatchPublisher(publisher) || s.source.Identity() != s.identity {
		return result, reject(ctx, ErrInvalid)
	}
	if s.channel != "" || s.routing != nil && s.routing.laneMode {
		// lane与global的owner主键不同，不能在另一权威域为同一聚合根发布。
		return result, reject(ctx, ErrMode)
	}
	if !s.active.CompareAndSwap(false, true) {
		category = 1
		return result, ErrDispatchBusy
	}
	accepted = true
	after, cause := cursor.acquire(s.identity)
	if cause != nil {
		if cause == ErrDispatchBusy {
			category = 1
		}
		return result, cause
	}
	cursorAccepted = true
	roundCtx, cancel := context.WithDeadline(ctx, started.Add(30*time.Second))
	defer cancel()
	roundCtx = context.WithValue(roundCtx, aggregateExecutionKey{}, true)
	claim, cause := s.claim(roundCtx)
	if cause != nil {
		return result, dispatchFailure(cause)
	}
	if claim.token == 0 {
		category = 3
		return result, nil
	}
	result.Claimed = true
	head, found, cause := s.nextAggregate(roundCtx, claim, after)
	if cause != nil {
		return result, dispatchFailure(cause)
	}
	if found {
		row, ready, deferred, cause := s.loadAggregate(roundCtx, claim, head)
		if cause != nil {
			return result, dispatchFailure(cause)
		}
		// 只有候选事务明确提交或头锁明确回滚才推进；未知提交不能交付候选或改变本地位置。
		cursor.advance(head.key)
		if deferred != nil {
			category = 4
			if deferred == ErrAggregateBudget {
				category = 5
			}
			result.Report = naoutbox_core.DispatchReport{
				Total:      1,
				FirstError: naoutbox_core.NewTransientPublishError(deferred),
			}
		} else if ready {
			fenced := &dispatchPublisher{
				state:     s,
				claim:     claim,
				publisher: publisher,
			}
			result.Report = naoutbox_core.DispatchInOrder(roundCtx, []naoutbox_core.OutboxEvent{row.event}, fenced)
			if fenced.backendErr != nil {
				return result, dispatchFailure(fenced.backendErr)
			}
			if result.Report.Published == 1 {
				// 外部接纳先于本地精确确认，原owner锁与配额释放共同提交；Unknown不计本地确认。
				if cause := s.acknowledge(roundCtx, claim, []dispatchRow{row}); cause != nil {
					return result, dispatchFailure(cause)
				}
				result.Acknowledged = 1
			}
		}
	}
	// 本轮所有控制结果明确后才按原token释放；异常或期限结束保留租约到期门禁。
	if cause := s.release(roundCtx, claim); cause != nil {
		return result, dispatchFailure(cause)
	}
	return result, nil
}
