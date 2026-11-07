package napp

import (
	"context"
	"errors"
	"time"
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
		case <-timer.C:
		}
		if d.fileRequestDriverMustStop() {
			normal = true
			return
		}
		d.scanFileRequestDriver()
	}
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
// 参数说明: 无。
// 返回：普通读取或校验失败留待下一完整间隔重试；版本耗尽或入口异常停止驱动，不积累待执行周期。
func (d *FileConfigRequestDriver) scanFileRequestDriver() {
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
	report, err := d.reloader.reloadOwnedFileRequests(ctx, d)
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
	applicationLogger.Info("file request driver admission closed", "operation", "file_request_driver_stop", "owner_id", d.id, "state_sequence", 2)
	state := d.Snapshot()
	if state.Failed {
		applicationLogger.Error("file request driver failed", "operation", "file_request_driver_failed", "owner_id", d.id, "reason", state.Reason)
	}
	applicationLogger.Info("file request driver completed", "operation", "file_request_driver_complete", "owner_id", d.id, "state_sequence", 3, "failed", state.Failed)
	observed = true
}
