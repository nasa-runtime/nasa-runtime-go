package napp

import (
	"context"
	"errors"
	"time"

	"nasa/naml"
)

// runConfigDriver 业务作用：等待应用激活后串行处理合并票据，保留失败需求并限制持续变化时的重扫频率。
// 参数说明: 无。
// 返回：停止或失去资格后进入真实排干；后台异常被转为固定退出事实，不重新启动替代循环。
func (d *FileConfigDriver) runConfigDriver() {
	normal := false
	defer func() {
		_ = recover()
		d.finishConfigDriver(normal)
	}()
	applicationLogger.Info("configuration source driver started", "operation", "config_driver_start", "owner_id", d.state.OwnerID, "reload_owner_id", d.reloader.id, "state_sequence", 1)
	for {
		if d.configDriverMustStop() {
			normal = true
			return
		}
		// 来源观察可以先启动；业务安装必须等同一应用完成全部组件启动并开放准入。
		if !d.reloader.gate.Ready() {
			d.pauseConfigDriver(d.reloader.gate.Activation())
			continue
		}
		inbox := d.watcher.Inbox()
		if !inbox.Snapshot().Report().Pending {
			d.pauseConfigDriver(inbox.Wake())
			continue
		}
		// 窗口不随新事件延长，也不被合并唤醒提前打断，坏候选和事件洪峰都只能串行有界补读。
		d.pauseConfigDriver(nil)
		if d.configDriverMustStop() {
			normal = true
			return
		}
		notice := inbox.Snapshot()
		if notice.Report().Exhausted {
			d.failConfigDriver("sequence_exhausted")
			normal = true
			return
		}
		if !notice.Report().Pending {
			continue
		}
		d.scanConfigDriver(notice)
	}
}

// pauseConfigDriver 业务作用：用单个定时器合并唤醒并定期复核借入owner健康，不创建候选队列。
// 参数说明：
// - wake：可选的激活或来源提示；nil时只等待固定窗口或驱动取消。
// 返回：实际等待结束，不执行来源I/O，不把过期计时积累为后续扫描次数。
func (d *FileConfigDriver) pauseConfigDriver(wake <-chan struct{}) {
	timer := time.NewTimer(d.options.RetryInterval)
	defer timer.Stop()
	select {
	case <-d.ctx.Done():
	case <-wake:
	case <-timer.C:
	}
}

// configDriverMustStop 业务作用：在每个工作边界复验应用、重载owner和观察器是否仍允许继续驱动。
// 参数说明: 无。
// 返回：需要停止时true；异常或不可继续的序号耗尽保留Failed，正常取消和宿主关闭不伪装为来源错误。
func (d *FileConfigDriver) configDriverMustStop() bool {
	if d.ctx.Err() != nil {
		return true
	}
	reloader := d.reloader.Snapshot()
	watcher := d.watcher.Snapshot()
	if reloader.Failed || watcher.Failed {
		d.failConfigDriver("owner_failed")
		return true
	}
	d.reloader.gate.mu.RLock()
	closed := d.reloader.gate.closed
	d.reloader.gate.mu.RUnlock()
	if closed || reloader.StopRequested || watcher.StopRequested {
		return true
	}
	return false
}

// scanConfigDriver 业务作用：从重扫前票据处理完整候选，只在观察基线复验成功后确认该票据。
// 参数说明：
// - notice：本轮固定票据，新事件不得被这次处理清除。
// 返回：普通失败保留待处理信号；状态发布和确认日志真实返回前保持InFlight，异常由循环终态承担。
func (d *FileConfigDriver) scanConfigDriver(notice naml.WatchNotice) {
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
	report, accepted, err := d.reloader.reloadFileConfig(ctx, d.state.OwnerID)
	acknowledged := false
	if err == nil {
		if accepted == nil {
			err = ErrConfigReloadInvalid
		} else {
			// 业务处理成功仍不能替代来源复验；准备期间到达的新变化必须保持待处理。
			err = d.watcher.Reconcile(ctx, accepted.config)
		}
		if err == nil {
			acknowledged = d.watcher.Inbox().Acknowledge(notice)
		}
	}
	d.mu.Lock()
	d.state.LastReload = report
	d.state.LastAttemptOK = err == nil
	d.state.Reason = ""
	if err != nil {
		_, d.state.Reason, _ = configDriverReason(err)
	}
	if acknowledged && d.state.Acknowledged < ^uint64(0) {
		d.state.Acknowledged++
	}
	d.mu.Unlock()
	if d.reloader.Snapshot().Failed {
		d.failConfigDriver("owner_failed")
	}
	if errors.Is(err, ErrConfigVersionExhausted) || errors.Is(err, ErrConfigObservationExhausted) {
		// 单调身份无法再前进时不得无限重试或复用旧身份，等待宿主重新建立运行实例。
		d.failConfigDriver("sequence_exhausted")
	}
	d.observeConfigDriver(0, err)
	if err == nil {
		applicationLogger.Info("configuration source scan completed", "operation", "config_driver_scan", "owner_id", d.state.OwnerID, "version", report.Version, "observation_revision", report.ObservationRevision, "changed", report.Changed, "acknowledged", acknowledged, "failed_targets", report.Failed, "restart_required", report.RestartRequired)
	}
}

// failConfigDriver 业务作用：先撤销驱动资格并保留固定异常原因，日志和实际排干不能延后停止请求。
// 参数说明：
// - reason：内部固定类别，不包含来源或异常原文。
// 返回：请求本驱动与观察器停止，不关闭借入reloader或替代它的资源回收。
func (d *FileConfigDriver) failConfigDriver(reason string) {
	d.mu.Lock()
	d.state.Failed = true
	d.state.LastAttemptOK = false
	d.state.Reason = reason
	d.mu.Unlock()
	d.StopAdmission()
}
