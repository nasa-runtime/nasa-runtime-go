package napp

import "context"

// Next 业务作用：让唯一活动接收者依次取得首个和首次重复信号事实，不为并发等待者积压无界队列。
// 参数说明：
// - ctx：本次等待期限，取消不停止信号订阅。
// 返回：每个固定事件至多交付一次；并发等待ErrSignalWaitBusy，停止或故障拒绝交付，快照仍保留原事实。
func (b *SignalBroker) Next(ctx context.Context) (event SignalEvent, err error) {
	if b == nil || b.mu == nil || ctx == nil {
		observeSignalPlan(ErrSignalInput)
		return SignalEvent{}, ErrSignalInput
	}
	b.mu.Lock()
	if b.stopped || b.waiting {
		err = ErrSignalWaitBusy
		if b.stopped {
			err = ErrClosed
			if b.failed {
				err = ErrSignalObserver
			}
		}
		b.mu.Unlock()
		observeSignalCall(b, 0, err)
		return SignalEvent{}, err
	}
	b.waiting = true
	b.nextDone = make(chan struct{})
	completion := b.nextDone
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.waiting = false
		b.nextDone = nil
		close(completion)
		b.mu.Unlock()
	}()
	defer func() {
		observeSignalCall(b, 0, err)
	}()
	for {
		b.mu.Lock()
		if b.stopped {
			err = ErrClosed
			if b.failed {
				err = ErrSignalObserver
			}
			b.mu.Unlock()
			return SignalEvent{}, err
		}
		if b.first != SignalNone && !b.firstDelivered {
			b.firstDelivered = true
			event.Signal = b.first
			b.mu.Unlock()
			return event, nil
		}
		if b.repeated != SignalNone && !b.repeatDelivered {
			b.repeatDelivered = true
			event.Signal, event.Repeated = b.repeated, true
			b.mu.Unlock()
			return event, nil
		}
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return SignalEvent{}, ctx.Err()
		case <-b.ctx.Done():
			b.StopAdmission()
		case <-b.available:
		}
	}
}

// Wait 业务作用：观察原信号控制面的真实退出，不主动取消订阅或提前释放唯一槽位。
// 参数说明：
// - ctx：本次观察期限，超时后可以再次等待同一owner。
// 返回：实际退出后nil或固定ErrSignalObserver，未完成返回本次取消/期限错误。
func (b *SignalBroker) Wait(ctx context.Context) error {
	if b == nil || b.mu == nil || ctx == nil {
		observeSignalPlan(ErrSignalInput)
		return ErrSignalInput
	}
	err := waitConfigRequestCompletion(ctx, b.done, func() error {
		if b.Snapshot().Failed {
			return ErrSignalObserver
		}
		return nil
	})
	observeSignalCall(b, 1, err)
	return err
}

// Shutdown 业务作用：停止本订阅并等待读取、受理的Next和全部控制日志真实完成。
// 参数说明：
// - ctx：当前总观察预算，不截断同步日志或操作系统通知撤销。
// 返回：沿Wait的终态或等待错误；不停止其它订阅，不终止宿主进程。
func (b *SignalBroker) Shutdown(ctx context.Context) error {
	if b == nil || b.mu == nil || ctx == nil {
		observeSignalPlan(ErrSignalInput)
		return ErrSignalInput
	}
	b.StopAdmission()
	return b.Wait(ctx)
}
