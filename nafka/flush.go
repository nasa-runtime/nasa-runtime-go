package nafka

import (
	"context"
	"fmt"
)

type laneBarrier struct {
	name    string
	pending []*deliveryState
}

// Flush 业务作用：冻结此 Kafka 客户端当前尚未完成的投递责任，并等待真实回执。
// 参数说明：
// - ctx：本次屏障等待范围，取消不撤销已接管的记录。
// 返回：冻结范围全数确认时成功；还在等待时报告上下文错误，终态无回执时保留 ErrDeliveryUnknown。
func (p *Producer) Flush(ctx context.Context) error {
	if p == nil || p.state == nil {
		return ErrClosed
	}
	return awaitBarriers(ctx, []laneBarrier{p.state.captureBarrier()})
}

// Flush 业务作用：等待当前物理 lane 的既有投递，后续提交不会扩张等待范围。
// 参数说明：
// - ctx：本次屏障等待范围。
// 返回：冻结责任的真实交付结果或本次上下文错误。
func (l *ProducerLane) Flush(ctx context.Context) error {
	if l == nil {
		return ErrClosed
	}
	return l.producer.Flush(ctx)
}

// Flush 业务作用：先在各 lane 冻结已接管的投递，再用同一上下文等待整份来源的屏障。
// 参数说明：
// - ctx：该来源全部 lane 共用的等待范围。
// 返回：全部冻结责任确认时成功；返回实际未确认或等待结束的原因，保留对应 lane。
func (s *Source) Flush(ctx context.Context) error {
	if s == nil || s.state == nil {
		return ErrClosed
	}
	barriers := make([]laneBarrier, 0, len(s.state.names))
	// 在首次等待前取齐各 lane 的账本，避免慢 lane 把另一条 lane 之后接管的记录纳入屏障。
	for _, name := range s.state.names {
		barriers = append(barriers, s.state.lanes[name].state.captureBarrier())
	}
	return awaitBarriers(ctx, barriers)
}

// Flush 业务作用：在已经绑定的 Kafka 来源内等待既有投递责任，不改变来源或准入状态。
// 参数说明：
// - ctx：本次屏障等待范围。
// 返回：原来源全部冻结责任的真实结果或等待错误。
func (h *SourceHandle) Flush(ctx context.Context) error {
	if h == nil {
		return ErrClosed
	}
	return h.source.Flush(ctx)
}

// captureBarrier 业务作用：在同一接管门禁中冻结仍由本物理 lane 持有的收据集合。
// 参数说明: 无。
// 返回：有界的在途收据快照，调用后新入队的记录独立推进。
func (s *producerState) captureBarrier() laneBarrier {
	s.mu.Lock()
	defer s.mu.Unlock()
	barrier := laneBarrier{
		name:    s.status.Lane,
		pending: make([]*deliveryState, 0, len(s.pending)),
	}
	for delivery := range s.pending {
		barrier.pending = append(barrier.pending, delivery)
	}
	return barrier
}

// awaitBarriers 业务作用：只等待冻结的投递责任，在所有责任收口后判断是否已获真实确认。
// 参数说明：
// - ctx：所有冻结 lane 的共同等待范围。
// - barriers：各 lane 在第一次等待前捕获的账本。
// 返回：等待提前结束优先报告上下文错误；全部收口后优先保留远端结果未知。
func awaitBarriers(ctx context.Context, barriers []laneBarrier) error {
	if ctx == nil {
		return ErrConfig
	}
	var failure, unknown error
	for _, barrier := range barriers {
		for _, delivery := range barrier.pending {
			if err := waitDone(ctx, delivery.done); err != nil {
				return fmt.Errorf("Kafka lane %q: %w", barrier.name, err)
			}
			switch {
			case delivery.err == ErrDeliveryUnknown && unknown == nil:
				unknown = fmt.Errorf("Kafka lane %q: %w", barrier.name, delivery.err)
			case delivery.err != nil && failure == nil:
				failure = fmt.Errorf("Kafka lane %q: %w", barrier.name, delivery.err)
			}
		}
	}
	if unknown != nil {
		return unknown
	}
	return failure
}
