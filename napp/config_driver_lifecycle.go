package napp

import "context"

// StopAdmission 业务作用：无I/O地撤销新的重扫并请求进行中的加载和观察停止。
// 参数说明: 无。
// 返回：幂等停止请求；已开始的安装和实际回收继续履行责任，借入reloader仍由宿主排干。
func (d *FileConfigDriver) StopAdmission() {
	if d == nil || d.done == nil {
		return
	}
	d.mu.Lock()
	d.state.StopRequested = true
	d.mu.Unlock()
	d.cancel()
	d.watcher.StopAdmission()
}

// finishConfigDriver 业务作用：在循环退出后排干观察器及所有终态输出，再归还唯一重载借用权。
// 参数说明：
// - normal：正常返回为true，panic或Goexit均为false。
// 返回：Closed仅在真实结束后成立；回收失败留下的对象仍属于reloader，宿主必须继续Drain。
func (d *FileConfigDriver) finishConfigDriver(normal bool) {
	if !normal {
		d.failConfigDriver("abnormal_exit")
	}
	d.StopAdmission()
	applicationLogger.Info("configuration source driver admission closed", "operation", "config_driver_stop", "owner_id", d.state.OwnerID, "state_sequence", 2)
	// 观察器可能仍持有真实文件读取或日志责任，不能因循环取消而先归还根或借用权。
	if err := d.watcher.Wait(context.Background()); err != nil {
		d.failConfigDriver("observer_failed")
	}
	state := d.Snapshot()
	if state.Failed {
		applicationLogger.Error("configuration source driver exited with failure", "operation", "config_driver_exit", "owner_id", state.OwnerID, "reason", state.Reason)
	}
	applicationLogger.Info("configuration source driver completed", "operation", "config_driver_complete", "owner_id", state.OwnerID, "state_sequence", 3, "failed", state.Failed)
	d.releaseConfigDriver()
	d.mu.Lock()
	d.state.Closed = true
	d.mu.Unlock()
	close(d.done)
}

// Wait 业务作用：观察驱动、观察器及本驱动已受理调用的真实结束，不触发新的停止或回收。
// 参数说明：
// - ctx：本次等待期限，不截断进行中的工作或同步日志。
// 返回：正常结束nil，失败退出ErrConfigDriverExited；超时可重等，已完成事实优先于同时取消。
func (d *FileConfigDriver) Wait(ctx context.Context) error {
	if d == nil || d.done == nil || ctx == nil {
		observeConfigDriverConstruction(ErrConfigReloadInvalid)
		return ErrConfigReloadInvalid
	}
	select {
	case <-d.done:
		return d.configDriverTerminal()
	default:
	}
	select {
	case <-d.done:
		return d.configDriverTerminal()
	case <-ctx.Done():
		select {
		case <-d.done:
			return d.configDriverTerminal()
		default:
		}
		err := ctx.Err()
		d.observeConfigDriver(1, err)
		return err
	}
}

// Shutdown 业务作用：请求本驱动停止并等待真实结束，供组件Drain在关闭借入资源之前使用。
// 参数说明：
// - ctx：本次等待期限；nil拒绝且不改变状态。
// 返回：沿Wait裁决；无论本驱动成功或失败，宿主仍须单独处理reloader.Drain及当前业务资源。
func (d *FileConfigDriver) Shutdown(ctx context.Context) error {
	if ctx == nil {
		observeConfigDriverConstruction(ErrConfigReloadInvalid)
		return ErrConfigReloadInvalid
	}
	d.StopAdmission()
	return d.Wait(ctx)
}

// configDriverTerminal 业务作用：提供真实结束后的稳定结论，不把失去自动观察能力视为健康。
// 参数说明: 无。
// 返回：失败退出固定错误，否则nil；等待故障恢复日志在控制锁外完成。
func (d *FileConfigDriver) configDriverTerminal() error {
	d.observeConfigDriver(1, nil)
	if d.Snapshot().Failed {
		return ErrConfigDriverExited
	}
	return nil
}

// Snapshot 业务作用：读取有限责任和最近重扫结果，不暴露来源材料或借入资源。
// 参数说明: 无。
// 返回：独立副本，父取消体现停止请求；Closed只证明本驱动和观察器结束，不证明reloader残留对象已释放。
func (d *FileConfigDriver) Snapshot() ConfigDriverState {
	if d == nil || d.done == nil {
		return ConfigDriverState{}
	}
	d.mu.Lock()
	result := d.state
	d.mu.Unlock()
	result.StopRequested = result.StopRequested || d.ctx.Err() != nil
	return result
}
