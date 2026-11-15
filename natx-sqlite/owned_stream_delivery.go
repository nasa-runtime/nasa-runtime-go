package natxsqlite

import (
	"context"
	"time"
)

// failure 业务作用：同步核对原借用首错及本行私有预算，不依赖取消监督及时调度才能阻止失权交付。
// 参数说明: 无。
// 返回：原期限到达先于普通撤权，未到期时保留原借用首错；不改变来源或计数。
func (p *ownedStreamPacket) failure() error {
	if !time.Now().Before(p.deadline) {
		return context.DeadlineExceeded
	}
	if p.scope != nil {
		p.scope.mu.Lock()
		cause, sealed := p.scope.failure, p.scope.sealed
		p.scope.mu.Unlock()
		if cause != nil {
			return cause
		}
		if sealed {
			return ErrBorrowClosed
		}
		select {
		case <-p.scope.source.stopped:
			return context.Canceled
		default:
		}
	}
	return p.ctx.Err()
}

// claim 业务作用：在同一短锁下复验本行并接纳真实处理责任，使取消不能越过已进入的处理。
// 参数说明: 无。
// 返回：只有尚未关闭且资格仍有效的唯一领取成功；失败不能进入业务处理。
func (p *ownedStreamPacket) claim() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cause := p.failure(); cause != nil {
		return cause
	}
	if p.closed || p.claimed {
		return ErrOwnedStreamClosed
	}
	p.claimed = true
	return nil
}

// complete 业务作用：在实际处理及defer全部退出后归还本行唯一收据，不以取消代替处理结束。
// 参数说明：
// - cause：原处理首错或最终资格失败，不遍历或改写宿主原因。
// 返回：只封闭本行并唤醒原生消费，重复调用不重复发布，不触碰其它行。
func (p *ownedStreamPacket) complete(cause error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.finished {
		p.closed, p.finished, p.cause = true, true, cause
		close(p.done)
	}
}

// wait 业务作用：原生消费者等待本行实际收据；无人领取可超期收口，已接纳处理必须等待真实退出。
// 参数说明: 无。
// 返回：原处理首错优先于取消；没有处理错误时才返回本行取消或期限，不提前finalize。
func (p *ownedStreamPacket) wait() error {
	select {
	case <-p.done:
	case <-p.ctx.Done():
		p.mu.Lock()
		// 取消先关闭后续领取，已经进入的同步处理仍是原生与来源责任，必须等其全部defer结束。
		p.closed = true
		claimed := p.claimed
		p.mu.Unlock()
		if !claimed {
			return p.failure()
		}
		<-p.done
	}
	p.mu.Lock()
	cause := p.cause
	p.mu.Unlock()
	if cause != nil {
		return cause
	}
	return p.failure()
}

// process 业务作用：在原行认领责任内完成同步业务及最终资格复验，异常沿调用方原栈传播并归还固定失败收据。
// 参数说明：
// - packet：已经唯一认领的原行及私有原期限。
// - action：可选同步处理器，nil保持直接快照领取；快照读错误由处理器自行裁决。
// 返回：原处理原因优先，否则是停止或本行资格失败；panic及Goexit的全部defer退出后才通知worker。
func (s *ownedStreamState) process(packet *ownedStreamPacket, action func(context.Context, *RowSnapshot) error) (cause error) {
	returned := false
	defer func() {
		if !returned {
			cause = ErrOwnedStreamInterrupted
			s.mu.Lock()
			s.interrupted = true
			s.mu.Unlock()
		}
		if cause != nil {
			// 先关闭本流后续交付，再向worker归还失败收据；只读借用不向处理器暴露额外SQL控制权。
			s.mu.Lock()
			s.stopped = true
			cancel := s.cancel
			s.mu.Unlock()
			if cancel != nil {
				cancel()
			}
		}
		s.mu.Lock()
		s.current = nil
		s.mu.Unlock()
		packet.complete(cause)
	}()
	if action != nil {
		cause = action(packet.ctx, packet.row)
	}
	if cause == nil {
		s.mu.Lock()
		cause = packet.failure()
		if cause == nil && (s.stopped || s.sealed) {
			cause = context.Canceled
		}
		s.mu.Unlock()
	}
	returned = true
	return cause
}

// CheckDelivery 业务作用：在已认领行的同步处理范围内复验本流停止、原借用首错及固定行期限，阻止上层迟到发布业务值。
// 参数说明: 无。
// 返回：当前行仍有效才nil；无活动处理拒绝，原域失败优先保留。只读短内存事实，不延长范围、不授SQL权或执行文件IO，完整Native收尾仍须等待。
func (s *OwnedStream) CheckDelivery() error {
	if s == nil || s.state == nil {
		return ErrOwnedStream
	}
	state := s.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.current == nil || state.stopped || state.sealed {
		return ErrOwnedStreamClosed
	}
	if cause := state.current.failure(); cause != nil {
		return cause
	}
	return nil
}
