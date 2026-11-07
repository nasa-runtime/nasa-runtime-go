package napp

import "os/signal"

// readProcessSignals 业务作用：独立接收并发布有界信号事实，使首条日志阻塞时仍能保留首次重复信号。
// 参数说明: 无。
// 返回：停止后解除本订阅并通知真实读取完成；异常先保护并保留固定失败，不输出原始panic或操作系统对象。
func (b *SignalBroker) readProcessSignals() {
	normal := false
	defer func() {
		_ = recover()
		b.mu.Lock()
		if !normal {
			b.failed = true
		}
		b.stopped = true
		b.mu.Unlock()
		if !normal {
			b.target.fail()
		}
		b.cancel()
		// 只撤销自己的通知通道，不能Reset其它宿主订阅；Stop返回后才证明不再有投递者使用本通道。
		signal.Stop(b.native)
		b.mu.Lock()
		b.readerFinished = true
		close(b.readerDone)
		b.mu.Unlock()
	}()
	registered := processSignalList()
	for {
		select {
		case <-b.ctx.Done():
			normal = true
			return
		case received := <-b.native:
			if b.ctx.Err() != nil {
				normal = true
				return
			}
			kind := SignalNone
			for index, expected := range registered {
				if received == expected {
					kind = ShutdownSignal(index + 1)
					break
				}
			}
			if kind == SignalNone {
				continue
			}
			b.mu.Lock()
			accepted := !b.stopped
			b.mu.Unlock()
			if !accepted {
				continue
			}
			code := -1
			// 先保护或裁决强退，再发布可被日志观察的信号事实；读取路径不等待普通输出。
			if b.target != nil {
				code = b.target.dispatch(kind)
			}
			b.mu.Lock()
			if b.first == SignalNone {
				b.first = kind
			} else if b.repeated == SignalNone {
				b.repeated = kind
			}
			if b.received != ^uint64(0) {
				b.received++
			}
			b.mu.Unlock()
			if code >= 0 {
				b.forceProcessExit(code)
			}

			// 通知只唤醒观察者，事实保存在固定状态中；队列满时合并，不能创建信号历史积压。
			select {
			case b.observed <- struct{}{}:
			default:
			}
			select {
			case b.available <- struct{}{}:
			default:
			}
		}
	}
}

// observeProcessSignals 业务作用：用单独固定任务输出最多两条信号事件，并等待真实读取和构造责任退出。
// 参数说明: 无。
// 返回：观察异常先停止读取；最终完成晚于注册撤销、已受理Next及所有同步输出。
func (b *SignalBroker) observeProcessSignals() {
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			b.mu.Lock()
			b.failed = true
			b.mu.Unlock()
		}
		if b.Snapshot().Failed {
			b.target.fail()
		}
		b.StopAdmission()
		<-b.readerDone
		<-b.constructorDone
		b.mu.Lock()
		nextDone := b.nextDone
		b.mu.Unlock()
		if nextDone != nil {
			<-nextDone
		}
		b.finishSignals()
	}()
	firstLogged, repeatedLogged, forceLogged := false, false, false
	for {
		state := b.Snapshot()
		if state.First != SignalNone && !firstLogged {
			firstLogged = true
			applicationLogger.Info("process termination signal received", "operation", "signals_first", "signal_owner_id", b.id, "signal", uint8(state.First))
		}
		if state.Repeated != SignalNone && !repeatedLogged {
			repeatedLogged = true
			applicationLogger.Warn("process termination signal repeated", "operation", "signals_repeated", "signal_owner_id", b.id, "signal", uint8(state.Repeated))
		}
		if state.ForceExit && !forceLogged {
			forceLogged = true
			applicationLogger.Warn("process force exit requested", "operation", "signals_force_exit", "signal_owner_id", b.id, "owner_id", state.TargetOwnerID, "exit_code", state.ForceExitCode)
			close(b.forceObserved)
		}
		if state.ReaderFinished {
			normal = true
			return
		}
		select {
		case <-b.observed:
		case <-b.readerDone:
		}
	}
}

// finishSignals 业务作用：在所有原订阅、等待和构造责任结束后完成终态输出，再释放本包唯一控制面槽位。
// 参数说明: 无。
// 返回：日志异常保留Failed；Closed与done晚于输出，后续owner不能继承旧事件或原通道。
func (b *SignalBroker) finishSignals() {
	observed := false
	defer func() {
		_ = recover()
		if !observed {
			b.target.fail()
		}
		processSignalsMu.Lock()
		b.mu.Lock()
		if !observed {
			b.failed = true
		}
		b.closed = true
		if processSignalsOwner == b {
			processSignalsOwner = nil
		}
		close(b.done)
		b.mu.Unlock()
		processSignalsMu.Unlock()
	}()
	state := b.Snapshot()
	if state.Failed {
		applicationLogger.Error("process signal control completed with failure", "operation", "signals_complete", "signal_owner_id", b.id, "received", state.Received)
	} else {
		applicationLogger.Info("process signal control completed", "operation", "signals_complete", "signal_owner_id", b.id, "received", state.Received)
	}
	observed = true
}
