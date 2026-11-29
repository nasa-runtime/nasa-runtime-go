package napp

import (
	"context"
	"errors"
	"time"

	"nasa/nanacos"
)

// runFileRequestDriver 业务作用：在每轮实际退出之后等待固定间隔，串行刷新完整配置与材料。
// 参数说明: 无。
// 返回：取消或入口停止后进入唯一终态；后台panic及Goexit转为可观察失败，不重启替代循环。
func (d *FileConfigRequestDriver) runFileRequestDriver() {
	normal := false
	defer func() {
		_ = recover()
		d.finishFileRequestDriver(normal)
	}()
	applicationLogger.Info("file request driver started", "operation", "file_request_driver_start", "owner_id", d.id, "state_sequence", 1)
	var updates, closed <-chan struct{}
	if d.watch != nil && !d.fileRequestDriverMustStop() {
		updates, closed = d.watch.Updates(), d.watch.Done()
		// 首组观察可能已经晚于启动业务视图，先进入相同发布门禁再等待下一条通知。
		d.scanNacosWatch()
	}
	for {
		if d.fileRequestDriverMustStop() {
			normal = true
			return
		}
		timer := time.NewTimer(d.options.Interval)
		select {
		case <-d.ctx.Done():
			timer.Stop()
			normal = true
			return
		case <-closed:
			timer.Stop()
			if d.fileRequestDriverMustStop() || !d.reconnectNacosWatch() {
				normal = true
				return
			}
			updates, closed = d.watch.Updates(), d.watch.Done()
			d.scanNacosWatch()
			continue
		case <-updates:
			timer.Stop()
			if !d.fileRequestDriverMustStop() {
				d.scanNacosWatch()
			}
			continue
		case <-timer.C:
		}
		if d.fileRequestDriverMustStop() {
			normal = true
			return
		}
		if d.watch == nil {
			d.scanFileRequestDriver(nil, nil)
			continue
		}
		// 补拉交给同一有序观察任务，避免单独读取的旧包越过由推送确定的观察顺序。
		if err := d.watch.RequestRefresh(); err != nil {
			d.scanFileRequestDriver(nil, err)
		}
	}
}

// scanNacosWatch 业务作用：取观察者最新完整快照，将已完成读取交给唯一应用发布入口。
// 参数说明: 无。
// 返回：完整读取进入业务验证和同代准备，依赖失败只记录本轮状态并保留上一发布。
func (d *FileConfigRequestDriver) scanNacosWatch() {
	bundle, observation := d.watch.Snapshot()
	d.scanFileRequestDriver(&bundle, observation.Err)
}

// fileRequestDriverMustStop 业务作用：在工作边界复核生命周期和入口健康，已撤销权威时不再读取来源。
// 参数说明: 无。
// 返回：正常取消或入口关闭返回true；入口异常先记录驱动失败，保留已生效的业务代号。
func (d *FileConfigRequestDriver) fileRequestDriverMustStop() bool {
	state := d.reloader.Snapshot()
	if state.Failed {
		d.failFileRequestDriver("owner_failed")
		return true
	}
	return d.ctx.Err() != nil || state.Stopped
}

// scanFileRequestDriver 业务作用：以单次总期限调用唯一重载入口，并在结果观测结束前保留InFlight责任。
// 参数说明：
// - bundle：本应用观察者已获取的完整组，nil 时沿原来源读取。
// - sourceErr：已知整组读取失败时只记录失败，不装配业务候选。
// 返回：普通读取或校验失败留待下一完整间隔重试；版本耗尽或入口异常停止驱动，不积累待执行周期。
func (d *FileConfigRequestDriver) scanFileRequestDriver(bundle *nanacos.ConfigBundle, sourceErr error) {
	d.mu.Lock()
	d.state.InFlight = true
	if d.state.Attempts < ^uint64(0) {
		d.state.Attempts++
	}
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.state.InFlight = false
		d.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(d.ctx, d.options.ReloadTimeout)
	defer cancel()
	var report FileConfigRequestReport
	err := sourceErr
	if err == nil {
		report, err = d.reloader.reloadOwnedFileRequests(ctx, d, bundle)
	} else {
		report.Version = d.reloader.Snapshot().Requests.Version
	}
	reason := ""
	if err != nil {
		_, reason, _ = fileRequestDriverReason(err)
	}
	d.mu.Lock()
	d.state.LastReload = report
	d.state.LastAttemptOK = err == nil
	d.state.Reason = reason
	d.mu.Unlock()
	if d.reloader.Snapshot().Failed {
		d.failFileRequestDriver("owner_failed")
	}
	if errors.Is(err, ErrConfigVersionExhausted) || errors.Is(err, ErrConfigObservationExhausted) {
		// 身份空间耗尽不能靠重复读取恢复，也不能回绕后把旧期望版本重新当成有效权威。
		d.failFileRequestDriver("sequence_exhausted")
	}
	if d.nacosReadiness.registry != nil && d.ctx.Err() == nil {
		state, reason := DependencyReady, ReadinessHealthy
		if err != nil {
			// 远端读取或本地候选失败保留已生效的视图，配置新鲜度应立即反映该失败。
			state, reason = DependencyDegraded, ReadinessDegraded
			if errors.Is(err, context.DeadlineExceeded) {
				reason = ReadinessProbeTimeout
			}
		}
		if err := d.nacosReadiness.Observe(state, reason); err != nil {
			d.failFileRequestDriver("nacos_readiness_failed")
		}
	}
	observeFileRequestDriver(1, d, err)
}

// failFileRequestDriver 业务作用：在失败诊断之前撤销后续刷新资格，保留现有请求代的读取权。
// 参数说明：
// - reason：内部固定的失败类别，不得传入来源、身份或错误正文。
// 返回：驱动永久失败并请求停止；入口自身是否保护由其实际准备与发布结果决定。
func (d *FileConfigRequestDriver) failFileRequestDriver(reason string) {
	d.mu.Lock()
	d.state.Failed = true
	d.state.LastAttemptOK = false
	d.state.Reason = reason
	d.mu.Unlock()
	d.StopAdmission()
}

// finishFileRequestDriver 业务作用：停止后续刷新，在所有终态日志退出后归还独占借用权并通知等待者。
// 参数说明：
// - normal：循环或初始化正常退出为true，panic或Goexit为false。
// 返回：终态日志异常仍保留Failed并归还真实责任；不会让后台异常越过宿主进程边界或遗失done。
func (d *FileConfigRequestDriver) finishFileRequestDriver(normal bool) {
	observed := false
	defer func() {
		_ = recover()
		if !observed {
			d.failFileRequestDriver("abnormal_exit")
		}
		d.mu.Lock()
		failed := d.state.Failed
		d.mu.Unlock()
		d.reloader.mu.Lock()
		if d.reloader.driver == d {
			d.reloader.driverFailed = failed
			d.reloader.driver = nil
		}
		d.mu.Lock()
		d.state.Closed = true
		d.mu.Unlock()
		// 借用权释放与完成通知共用入口门禁，入口Close不能在两者之间漏等终态责任。
		close(d.done)
		d.reloader.mu.Unlock()
	}()
	if !normal {
		d.failFileRequestDriver("abnormal_exit")
	}
	d.StopAdmission()
	if d.watch != nil {
		// 原生观察者仍可能执行读取或注销，归还应用重载权前必须等真实责任结束。
		if err := d.watch.Close(context.Background()); err != nil && !errors.Is(err, nanacos.ErrConfigRPCClosed) {
			d.failFileRequestDriver("nacos_unlisten_failed")
		}
	}
	if d.ownedNacosRPC != nil {
		// 驱动只关闭自己在断线之后创建的替代会话，原启动时借入的连接仍由宿主管理。
		d.ownedNacosRPC.Close()
	}
	if d.nacosReadiness.registry != nil {
		// 控制流确定退出后撤销本驱动的健康证据，由贡献项策略决定是否影响业务接流。
		if err := d.nacosReadiness.Observe(DependencyNotReady, ReadinessUnavailable); err != nil {
			d.failFileRequestDriver("nacos_readiness_failed")
		}
	}
	applicationLogger.Info("file request driver admission closed", "operation", "file_request_driver_stop", "owner_id", d.id, "state_sequence", 2)
	state := d.Snapshot()
	if state.Failed {
		applicationLogger.Error("file request driver failed", "operation", "file_request_driver_failed", "owner_id", d.id, "reason", state.Reason)
	}
	applicationLogger.Info("file request driver completed", "operation", "file_request_driver_complete", "owner_id", d.id, "state_sequence", 3, "failed", state.Failed)
	observed = true
}
