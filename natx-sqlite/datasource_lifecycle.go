package natxsqlite

import (
	"context"
	"log/slog"
	"time"

	"nasa/nalog"
)

// recordNative 业务作用：在原生打开之前把部分连接纳入来源实际容量及关闭监督，未交付的初始化也不能逃离停机。
// 参数说明：
// - original：已被原文件锚定但尚未完成初始化的原生状态。
// 返回：来源仍接纳且物理责任未满才nil；失败不进入原生打开，由原工厂真实收尾。
func (s *dataSourceState) recordNative(original *connectionState) error {
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return ErrFileClosed
	}
	if len(s.children) >= s.options.MaxConnections || s.children[original.id] != nil {
		s.mu.Unlock()
		return ErrFileCapacity
	}
	child := &sourceConnection{owner: &ConnectionOwner{state: original}}
	s.children[original.id] = child
	s.watching++
	s.notifyLocked()
	s.mu.Unlock()
	go s.watchNative(child)
	return nil
}

// watchNative 业务作用：只在原生done真实确认之后归还来源物理容量，失败观察同样保活来源关闭根。
// 参数说明：
// - child：本来源登记的原生责任，不依据公开owner是否仍可达判断完成。
// 返回：实际关闭及本观察全部退出才减少watching；未确认原生退出保留原记录并停止整个来源。
func (s *dataSourceState) watchNative(child *sourceConnection) {
	observed := false
	defer func() {
		s.mu.Lock()
		s.watching--
		s.notifyLocked()
		s.mu.Unlock()
	}()
	defer func() {
		_ = recover()
		if !observed {
			s.mu.Lock()
			if s.closeErr == nil {
				s.closeErr = ErrFileObservation
			}
			s.mu.Unlock()
			s.stop()
			_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "source_native_watch", "observation_failed", slog.Uint64("source_id", s.identity.OwnerID))
		}
	}()
	<-child.owner.state.done
	child.owner.state.mu.Lock()
	closed, closeErr := child.owner.state.closed, child.owner.state.closeErr
	child.owner.state.mu.Unlock()
	s.mu.Lock()
	child.ready = false
	child.unknown = !closed
	if !closed {
		s.closeErr = ErrDataSourceClose
	} else if closeErr != nil && s.closeErr == nil {
		s.closeErr = ErrFileObservation
	}
	if closed && s.children[child.owner.state.id] == child {
		delete(s.children, child.owner.state.id)
	}
	s.notifyLocked()
	s.mu.Unlock()
	if !closed || closeErr != nil {
		// 原生未确认或关闭观察异常先撤销整个来源，不能把同文件其它连接继续当成健康来源。
		s.stop()
		if decision := dataSourceFaults[2].Failure(); decision.Emit {
			_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "source_native_watch", "close_unconfirmed_or_unobserved", slog.Uint64("source_id", s.identity.OwnerID), slog.Uint64("suppressed", decision.Suppressed))
		}
	}
	observed = true
}

// StopAdmission 业务作用：无IO撤销整个来源准入并通知所有已登记原生责任，实际退出前保持文件根和容量。
// 参数说明: 无。
// 返回：短内存保护完成，关闭由唯一实际收尾继续；不以停止通知代替原生析构。
func (o *DataSourceOwner) StopAdmission() {
	if o != nil && o.state != nil {
		o.state.stop()
	}
}

// stop 业务作用：先封闭源与文件权限，再通知包括初始化在内的原生状态，最后交接锁外关闭日志与IO。
// 参数说明: 无。
// 返回：首次交接一个关闭责任，后续只保持停止；preparing连接等真实工厂退出后才能开始Cclose。
func (s *dataSourceState) stop() {
	s.mu.Lock()
	if !s.stopping {
		s.stopping = true
		// 历史缓存读者必须先看到永久旁路，关闭通知与日志不能形成仍可复用旧数据的窗口。
		s.cache.disable()
		close(s.stopped)
	}
	children := make([]*connectionState, 0, len(s.children))
	for _, child := range s.children {
		children = append(children, child.owner.state)
	}
	start := !s.closing && !s.finished
	if start {
		s.closing = true
	}
	s.notifyLocked()
	s.mu.Unlock()
	// 文件门禁先于任何关闭日志和原生动作，已登记调用的文件引用仍持续保活到真实返回。
	s.file.StopAdmission()
	for _, child := range children {
		child.stop()
	}
	if start {
		go s.close()
	}
}

// close 业务作用：等待源调用、建连及原生观察真正退出后处理文件关闭，日志异常不能跳过实际清理。
// 参数说明: 无。
// 返回：done包含真实收尾与终态观察，未确认原生退出时保存失败并保留关闭根，不盲目重试。
func (s *dataSourceState) close() {
	defer func() {
		s.mu.Lock()
		s.closing, s.finished = false, true
		s.mu.Unlock()
		close(s.done)
	}()
	started, terminal := false, false
	defer func() {
		_ = recover()
		if !started || !terminal {
			s.mu.Lock()
			if s.closeErr == nil {
				s.closeErr = ErrFileObservation
			}
			s.mu.Unlock()
			_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "source_close", "observation_failed", slog.Uint64("source_id", s.identity.OwnerID))
		}
	}()
	defer func() {
		err := s.drainPhysical()
		snapshot, _ := s.file.Snapshot()
		s.mu.Lock()
		if err == nil {
			err = s.closeErr
		}
		s.closed, s.closeErr = snapshot.Closed, err
		s.mu.Unlock()
		if err != nil {
			if decision := dataSourceFaults[2].Failure(); decision.Emit {
				_ = nalog.Diagnostic(nalog.LevelError, "natx-sqlite", "source_close", "close_failed", slog.Uint64("source_id", s.identity.OwnerID), slog.Bool("physical_closed", snapshot.Closed), slog.Uint64("suppressed", decision.Suppressed))
			}
			terminal = true
			return
		}
		fileLogger.Info("SQLite datasource physically closed", "operation", "source_closed", "source_id", s.identity.OwnerID)
		if decision := dataSourceFaults[2].Recovery(); decision.Emit {
			fileLogger.Info("SQLite subsequent datasource close confirmed", "operation", "source_close_recovered", "source_id", s.identity.OwnerID, "suppressed", decision.Suppressed)
		}
		terminal = true
	}()
	fileLogger.Info("SQLite datasource admission closed", "operation", "source_stopped", "source_id", s.identity.OwnerID)
	started = true
}

// drainPhysical 业务作用：只在全部实际来源责任退出后归还文件关闭根，未确认原生析构时保持原锁与状态。
// 参数说明: 无。
// 返回：所有原生及文件关闭确认才nil；未知物理退出返回固定失败并保留root引用，不开放同名替代库。
func (s *dataSourceState) drainPhysical() error {
	for {
		s.mu.Lock()
		idle := s.active == 0 && s.building == 0 && s.watching == 0
		unknown := false
		for _, child := range s.children {
			unknown = unknown || child.unknown
		}
		remaining := len(s.children)
		changed := s.changed
		s.mu.Unlock()
		if idle {
			if unknown || remaining != 0 {
				return ErrDataSourceClose
			}
			break
		}
		<-changed
	}
	// 所有原生与源调用已真正结束，才归还守护引用；文件Close继续负责最终OS锁与进程登记交接。
	s.root.release()
	if err := s.file.Close(context.Background()); err != nil {
		if err == ErrFileObservation {
			return ErrFileObservation
		}
		return ErrDataSourceClose
	}
	return nil
}

// Close 业务作用：用本次预算观察同一来源实际排干，不用等待取消释放原生容量、文件根或未确认锁。
// 参数说明：
// - ctx：仅本次观察期限与取消，nil拒绝，支持只有Deadline没有定时通知的context。
// 返回：done实际完成才返回保存的关闭证据；等待过期固定返回期限，唯一收尾继续，失败不自动重启来源。
func (o *DataSourceOwner) Close(ctx context.Context) error {
	if o == nil || o.state == nil || ctx == nil {
		return ErrDataSourceOptions
	}
	original := o.state
	original.stop()
	var timeout <-chan time.Time
	if deadline, exists := ctx.Deadline(); exists {
		timer := time.NewTimer(max(0, time.Until(deadline)))
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-original.done:
	default:
		if err := normalizedDataSourceContext(ctx); err != nil {
			original.observeCloseWait(err)
			return err
		}
		select {
		case <-original.done:
		case <-ctx.Done():
			err := normalizedDataSourceContext(ctx)
			if err == nil {
				err = context.Canceled
			}
			original.observeCloseWait(err)
			return err
		case <-timeout:
			original.observeCloseWait(context.DeadlineExceeded)
			return context.DeadlineExceeded
		}
	}
	original.mu.Lock()
	err := original.closeErr
	closed := original.closed
	original.mu.Unlock()
	if decision := dataSourceFaults[1].Recovery(); decision.Emit {
		fileLogger.Info("SQLite datasource close observation completed", "operation", "source_close_wait_recovered", "source_id", original.identity.OwnerID, "physical_closed", closed, "suppressed", decision.Suppressed)
	}
	return err
}

// observeCloseWait 业务作用：独立记录关闭等待失败，避免普通source日志阻塞时再次投递同一路径。
// 参数说明：
// - reason：本包固定取消或期限类别，不读取宿主错误正文。
// 返回：有限stderr诊断，不改变实际关闭责任或done状态。
func (s *dataSourceState) observeCloseWait(reason error) {
	if decision := dataSourceFaults[1].Failure(); decision.Emit {
		level, label := nalog.LevelWarn, "deadline_exceeded"
		if reason == context.Canceled {
			level, label = nalog.LevelDebug, "canceled"
		}
		_ = nalog.Diagnostic(level, "natx-sqlite", "source_close_wait", label, slog.Uint64("source_id", s.identity.OwnerID), slog.Uint64("suppressed", decision.Suppressed))
	}
}

// normalizedDataSourceContext 业务作用：只按固定上下文类别裁决来源工作，不执行宿主Error、Is或Unwrap。
// 参数说明：
// - ctx：本次原宿主context，调用方已持有所需真实工作责任。
// 返回：nil或固定取消/期限，任意其它宿主错误收敛为取消。
func normalizedDataSourceContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if err == context.DeadlineExceeded {
			return context.DeadlineExceeded
		}
		return context.Canceled
	}
	return nil
}
