package job

import (
	"context"
	"errors"
	"time"
)

// dispatchLoopWorker 业务作用：同步轮询原冻结binding，只有明确预读压力可以等待，已受理消息不能被当空轮重试。
// 参数说明：
// - ctx：由主控先关门再协作取消的实际任务上下文。
// - done：每worker只在真实调用与所有低层日志退出后发送一次完成通知。
// - first：将循环启动日志归入一个实际worker，主控保持独立节点监督。
// 返回：关闭后的worker不再受理新读取；轮询与实际准入之间的停止按未读消息正常排干，异常仍关闭两层准入并保留固定错误，真实Goexit仍发布完成通知。
func (s *dispatchLoopState) dispatchLoopWorker(ctx context.Context, done chan<- struct{}, first bool) {
	normal := false
	defer func() {
		if !normal {
			_ = recover()
			s.recordDispatchLoopError(ErrDispatchLoopUnknown)
			s.stopDispatchLoop(true)
		}
		done <- struct{}{}
	}()
	if first {
		s.recoverDispatchLoop(1)
		s.recoverDispatchLoop(2)
		jobLogger.Info("RedisJob dispatch loop started", "source_id", s.consumer.catalog.profile.layout.source.id, "layout_id", s.consumer.catalog.profile.layout.id, "loop_id", s.id, "operation", "dispatch_loop", "workers", s.workers)
	}
	period := time.Duration(s.consumer.catalog.profile.description.Config.MinScanIntervalMillis) * time.Millisecond
	for {
		if ctx.Err() != nil {
			normal = true
			return
		}
		select {
		case <-s.stop:
			normal = true
			return
		default:
		}
		phase, remaining, nodeErr := s.dispatchNodeState()
		if nodeErr != nil {
			s.recordDispatchLoopError(nodeErr)
			s.stopDispatchLoop(true)
			normal = true
			return
		}
		if phase == dispatchNodeDraining {
			s.stopDispatchLoop(false)
			normal = true
			return
		}
		if phase == dispatchNodeWaiting {
			if !s.waitDispatchPoll(ctx, min(period, remaining)) {
				normal = true
				return
			}
			continue
		}
		status, _ := (&DispatchConsumer{state: s.consumer}).Status()
		if !status.Accepting {
			s.stopDispatchLoop(false)
			normal = true
			return
		}
		index, delay, available := s.dispatchBinding(time.Now())
		if !available {
			if !s.waitDispatchPoll(ctx, delay) {
				normal = true
				return
			}
			continue
		}
		result, err := s.consumeDispatchLoop(ctx, index)
		preRead := result == nil || !result.description.Received
		status, _ = (&DispatchConsumer{state: s.consumer}).Status()
		if !status.Accepting {
			// 外层轮询判断与实际准入之间可以正常关门；只有确定未读消息的准入拒绝可视为排干，已接管消息或未知仍须保留错误。
			if err == ErrDispatchUnknown || err != nil && ctx.Err() == nil &&
				!(preRead && (err == ErrHandlerAdmission || err == errDispatchSupervisionPaused || err == errDispatchReadBackoff || err == ErrDispatchRead)) {
				s.recordDispatchLoopError(err)
			}
			s.stopDispatchLoop(false)
			normal = true
			return
		}
		if err == nil || result != nil && result.execution.Finish != nil && errors.Is(err, ErrHandlerInvocation) {
			continue
		}
		if ctx.Err() != nil {
			normal = true
			return
		}
		if preRead && err == errDispatchReadBackoff {
			// 此 Stream 的只读调用已退出，其余冻结 Stream 仍可继续轮询。
			continue
		}
		if preRead && err == errDispatchSupervisionPaused {
			// 这次授权明确尚未读取；后来ACTIVE不能把已知暂停变成失权，也不能据此重放任何已接管消息。
			if !s.waitDispatchPoll(ctx, period) {
				normal = true
				return
			}
			continue
		}
		if preRead && (err == ErrSourceBusy || err == ErrHandlerCapacity || err == ErrDispatchBusy || err == ErrHandlerDuplicate) {
			if !s.waitDispatchPoll(ctx, period) {
				normal = true
				return
			}
			continue
		}
		if preRead && err == ErrHandlerAuthority {
			phase, remaining, nodeErr = s.dispatchNodeState()
			if nodeErr == nil && phase == dispatchNodeWaiting {
				// 初始准入与心跳启动可并发，只有明确没有受理消息且真实HB仍在原窗口内时才等待。
				if !s.waitDispatchPoll(ctx, min(period, remaining)) {
					normal = true
					return
				}
				continue
			}
			if nodeErr == nil && phase == dispatchNodeDraining {
				s.stopDispatchLoop(false)
				normal = true
				return
			}
		}
		// 已受理消息后的失败不能伪装成容量压力重新读取，原消费者已保留其处置或未知责任。
		s.recordDispatchLoopError(err)
		s.stopDispatchLoop(false)
		normal = true
		return
	}
}

// consumeDispatchLoop 业务作用：将本worker的真实单条调用纳入固定计数，异常退出也在低层真实展开后释放Calling。
// 参数说明：
// - ctx：原实际任务上下文。
// - index：已保留轮询节奏的冻结binding位置，不接受外部任务名替换。
// 返回：原消费者的完整结果、读前退避或固定异常；未知不增加局部接收计数，不重发任何消息命令。
func (s *dispatchLoopState) consumeDispatchLoop(ctx context.Context, index int) (result *DispatchResult, err error) {
	s.mu.Lock()
	s.calling++
	if s.polls < ^uint64(0) {
		s.polls++
	}
	s.mu.Unlock()
	returned := false
	defer func() {
		if !returned {
			_ = recover()
			err = ErrDispatchLoopUnknown
			s.recordDispatchLoopError(err)
			s.stopDispatchLoop(true)
		}
		s.mu.Lock()
		s.calling--
		if returned && result != nil && (err == nil || result.execution.Finish != nil) {
			if result.description.Received && s.received < ^uint64(0) {
				s.received++
				s.nextPoll[index] = time.Time{}
			}
			if result.description.HandlerInvoked && s.invoked < ^uint64(0) {
				s.invoked++
			}
			if result.execution.Finish != nil && s.finished < ^uint64(0) {
				s.finished++
			}
		}
		s.mu.Unlock()
	}()
	name := s.consumer.catalog.ordered[index].declaration.definition.description.Name
	result, err = (&DispatchConsumer{state: s.consumer}).consumeOnce(ctx, name, s)
	returned = true
	return result, err
}

// recordDispatchLoopError 业务作用：只保留本生命期第一份固定故障类别，避免并发worker形成无界错误或消息材料列表。
// 参数说明：
// - err：既有组件的固定错误或本loop异常类别，不输出错误正文。
// 返回：首次故障被保留；取消不覆盖原消息未知事实，不解除已经生效的保护。
func (s *dispatchLoopState) recordDispatchLoopError(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}
