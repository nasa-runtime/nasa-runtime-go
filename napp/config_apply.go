package napp

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"reflect"

	"nasa/nalog"
)

var ErrConfigApplyInvalid = errors.New("napp: invalid prepared configuration batch")

// PreparedConfigApply 是宿主持有的已准备目标，准备及资源回收必须在发布调用之外完成。
// 同一对象在调用结束前不得并发使用；安装后仍由宿主持有旧资源或未安装候选的关闭责任。
type PreparedConfigApply interface {
	// Install 业务作用：在同次应用准入及配置发布门禁内安装已准备材料。
	// 参数说明: 无。
	// 返回：nil表示安装成功，错误必须保持该目标原运行态；不得执行I/O、日志、等待、清理或重入应用/配置门禁。
	Install() error
}

// ConfigTargetUpdate 为一个已登记目标提供准备结论，不接收可写的状态表或任意错误正文。
type ConfigTargetUpdate struct {
	// Target 必须精确匹配当前视图目标；每个目标恰好出现一次，单批最多MaxReloadTargets。
	Target string
	// State 为ReloadApplied时尝试安装；其它两种状态只保留最后成功版本，且Prepared必须为nil。
	State ReloadState
	// Prepared 为nil且State为ReloadApplied表示宿主已确认目标当前运行态满足候选，无需安装。
	// 此声明不得用来清除尚未生效的历史失败；非nil对象只借用，调用不接管回收权。
	Prepared PreparedConfigApply
}

// ConfigApplyReport 描述已发布批次的真实结果；部分目标失败仍可以有正的期望版本。
type ConfigApplyReport struct {
	// Version 为本次已公开的期望版本；未发布的正常错误返回零报告。
	Version         uint64
	Applied         int
	Failed          int
	RestartRequired int
	// Installed 只统计本次实际Install成功；Applied还包括宿主确认无需安装的目标。
	Installed int
}

var configApplyFault nalog.EventGate

// ApplyPrepared 业务作用：把已准备目标的同步安装与对应配置视图发布绑定在同一应用准入门禁内。
// 参数说明：
// - ctx：安装开始前的取消和期限；开始安装后完成整批状态发布，不再中途取消。
// - gate：应用真实共享准入，必须已开放；宿主须始终传入所属应用的同一Gate。
// - expected：准备基线的当前版本，安装前必须仍然有效。
// - snapshot：完整新期望快照，版本必须恰为expected加1；来源、结构及秘密校验须已在锁外完成，已有材料绑定的链须携带同代可用绑定。
// - updates：完整已登记目标集合与准备结果，调用期间不得修改；资源准备、回收及应用排干责任由宿主承担。
// 返回：成功发布报告；单目标拒绝计入Failed并保留其最后成功版本。资格失败不调用Install；异常退出保持原控制流并先永久关闭业务与发布准入。
func (s *ConfigStore) ApplyPrepared(ctx context.Context, gate *Gate, expected uint64, snapshot *ConfigSnapshot, updates []ConfigTargetUpdate) (report ConfigApplyReport, err error) {
	if s == nil {
		observeConfigApplyInvalid()
		return ConfigApplyReport{}, ErrConfigApplyInvalid
	}
	protected := false
	protectionRevision := uint64(0)
	defer func() {
		s.observeConfigApply(report, err, protected, gate, protectionRevision)
	}()
	if ctx == nil || gate == nil || expected == 0 || snapshot == nil || snapshot.version == 0 || snapshot.resolution == nil {
		return ConfigApplyReport{}, ErrConfigApplyInvalid
	}
	if err := ctx.Err(); err != nil {
		return ConfigApplyReport{}, err
	}
	if expected == math.MaxUint64 {
		return ConfigApplyReport{}, ErrConfigVersionExhausted
	}
	if snapshot.version != expected+1 {
		return ConfigApplyReport{}, ErrConfigApplyInvalid
	}
	current := s.Load()
	if !validStoredView(current) {
		return ConfigApplyReport{}, ErrConfigApplyInvalid
	}
	if current.snapshot.version != expected {
		return ConfigApplyReport{}, ErrConfigVersionStale
	}
	// 材料未准备或已失效时，不得进入目标安装流程，即使普通配置的结构和版本仍然有效。
	if err := checkConfigSecretPublication(current.snapshot, snapshot); err != nil {
		return ConfigApplyReport{}, err
	}
	frozen, next, err := prepareConfigUpdates(current, snapshot, updates)
	if err != nil {
		return ConfigApplyReport{}, err
	}
	// 先取得取消信号，门禁内不调用宿主context方法或执行可阻塞的准备操作。
	done := ctx.Done()
	if err := ctx.Err(); err != nil {
		return ConfigApplyReport{}, err
	}
	canceled := false
	report, err = func() (report ConfigApplyReport, err error) {
		// 排他准入确保新业务受理不会穿过安装与视图发布之间的窗口；已受理业务仍须持有自己的资源代际。
		gate.mu.Lock()
		defer gate.mu.Unlock()
		if gate.closed {
			return ConfigApplyReport{}, ErrClosed
		}
		if !gate.open {
			return ConfigApplyReport{}, ErrNotReady
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			return ConfigApplyReport{}, ErrConfigStoreClosed
		}
		if s.current.Load() != current {
			return ConfigApplyReport{}, ErrConfigVersionStale
		}
		// 候选在锁外准备期间可能已被宿主销毁，开始安装之前复核材料，避免先安装后发现本代不可读。
		if err := checkConfigSecretPublication(current.snapshot, snapshot); err != nil {
			return ConfigApplyReport{}, err
		}
		select {
		case <-done:
			canceled = true
			return ConfigApplyReport{}, context.Canceled
		default:
		}
		completed := false
		defer func() {
			if !completed {
				// 安装异常可能已经产生部分副作用，旧视图只能保留为历史；先撤权，不能自动回滚或继续接收业务。
				gate.closed = true
				gate.open = false
				gate.revision++
				protectionRevision = gate.revision
				s.closeConfigLocked()
				protected = true
			}
		}()
		for _, update := range frozen {
			status := next.statuses[update.Target]
			if update.Prepared != nil {
				if err := update.Prepared.Install(); err != nil {
					status.State = ReloadApplyFailed
				} else {
					status.State = ReloadApplied
					report.Installed++
				}
			}
			switch status.State {
			case ReloadApplied:
				status.AppliedVersion = snapshot.version
				report.Applied++
			case ReloadApplyFailed:
				report.Failed++
			case ReloadRestartRequired:
				report.RestartRequired++
			}
			next.statuses[update.Target] = status
		}
		// 每个目标已形成真实结论后才公开同次完整视图，订阅通知不能先于这些安装结果。
		s.publishConfigLocked(next)
		report.Version = snapshot.version
		completed = true
		return report, nil
	}()
	if canceled {
		// 已释放两层门禁，再向宿主context查询精确取消原因；不能让该调用延长发布锁持有时间。
		if cause := ctx.Err(); cause != nil {
			err = cause
		}
	}
	return report, err
}

// prepareConfigUpdates 业务作用：在安装前冻结完整目标结论，避免状态目录扩张或重复安装同一目标。
// 参数说明：
// - current：本次准备基线的不可变视图。
// - snapshot：已验证版本的新期望快照。
// - updates：宿主独占的有界准备结果。
// 返回：独立声明切片与尚未发布的私有视图；集合、状态或候选无效时无任何安装副作用。
func prepareConfigUpdates(current *ConfigView, snapshot *ConfigSnapshot, updates []ConfigTargetUpdate) ([]ConfigTargetUpdate, *ConfigView, error) {
	// 先限制声明总量，再分配容器；完整目标集合保证未提及的旧失败不会被默认为成功。
	if len(updates) > MaxReloadTargets {
		return nil, nil, ErrConfigViewCapacity
	}
	if len(updates) != len(current.statuses) {
		return nil, nil, ErrConfigApplyInvalid
	}
	statuses := make(map[string]ReloadStatus, len(updates))
	frozen := make([]ConfigTargetUpdate, len(updates))
	for index, update := range updates {
		if !validResourceName(update.Target) {
			return nil, nil, ErrConfigApplyInvalid
		}
		previous, exists := current.statuses[update.Target]
		if !exists {
			return nil, nil, ErrConfigApplyInvalid
		}
		if _, duplicate := statuses[update.Target]; duplicate {
			return nil, nil, ErrConfigApplyInvalid
		}
		switch update.State {
		case ReloadApplied:
		case ReloadApplyFailed, ReloadRestartRequired:
			if update.Prepared != nil {
				return nil, nil, ErrConfigApplyInvalid
			}
		default:
			return nil, nil, ErrConfigApplyInvalid
		}
		if update.Prepared != nil {
			value := reflect.ValueOf(update.Prepared)
			switch value.Kind() {
			case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
				if value.IsNil() {
					return nil, nil, ErrConfigApplyInvalid
				}
			}
		}
		statuses[update.Target] = ReloadStatus{
			State:          update.State,
			AppliedVersion: previous.AppliedVersion,
		}
		frozen[index] = update
	}
	return frozen, &ConfigView{
		snapshot: snapshot,
		statuses: statuses,
	}, nil
}

// observeConfigApplyInvalid 业务作用：为没有有效发布实例的调用保留固定失败门禁。
// 参数说明: 无。
// 返回：同步输出脱敏错误，不保留任意目标或输入。
func observeConfigApplyInvalid() {
	if decision := configApplyFault.Failure(); decision.Emit {
		applicationLogger.Error("prepared configuration batch rejected", "operation", "config_apply_instance", "reason", "invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
}

// observeConfigApply 业务作用：在应用及发布门禁之外记录批次结论和异常保护，不展开原始安装错误。
// 参数说明：
// - report：本次真实已发布版本和目标计数，未发布时版本为0。
// - err：正常返回错误，异常退出可能为nil。
// - protected：是否因异常安装永久撤销准入。
// - gate：用于关联被保护的应用门禁，非法请求可能为nil。
// - revision：发生保护时的门禁状态序号。
// 返回：完整同步日志责任；目标失败ERROR、重启要求WARN、成功和恢复INFO，正常取消不升级为错误。
func (s *ConfigStore) observeConfigApply(report ConfigApplyReport, err error, protected bool, gate *Gate, revision uint64) {
	if protected && gate.logger != nil {
		gate.logger.Error("application admission protected", "operation", "admission_protect", "state_sequence", revision, "reason", "configuration_install_exit")
	}
	if report.Version == 0 {
		index, reason, level := configStoreReason(err)
		switch {
		case errors.Is(err, ErrConfigApplyInvalid):
			index, reason = 0, "invalid"
		case errors.Is(err, ErrConfigViewCapacity):
			index, reason, level = 3, "capacity", slog.LevelWarn
		case errors.Is(err, ErrClosed):
			index, reason, level = 8, "application_closed", slog.LevelWarn
		case errors.Is(err, ErrNotReady):
			index, reason, level = 9, "application_not_ready", slog.LevelWarn
		}
		if decision := s.applyFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "prepared configuration batch rejected", "operation", "config_apply_reject", "owner_id", s.id, "reason", reason, "protected", protected, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := 0; index < 10; index++ {
		if decision := s.applyFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("prepared configuration batch observed valid", "operation", "config_apply_recovered", "owner_id", s.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if decision := configApplyFault.Recovery(); decision.Emit {
		applicationLogger.Info("prepared configuration instance observed valid", "operation", "config_apply_instance", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if report.Failed > 0 {
		if decision := s.applyFaults[10].Failure(); decision.Emit {
			applicationLogger.Error("configuration targets remain unapplied", "operation", "config_apply_failed", "owner_id", s.id, "version", report.Version, "targets", report.Failed, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	} else if decision := s.applyFaults[10].Recovery(); decision.Emit {
		applicationLogger.Info("configuration target failures cleared", "operation", "config_apply_recovered", "owner_id", s.id, "category", 10, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if report.RestartRequired > 0 {
		if decision := s.applyFaults[11].Failure(); decision.Emit {
			applicationLogger.Warn("configuration targets require restart", "operation", "config_apply_restart", "owner_id", s.id, "version", report.Version, "targets", report.RestartRequired, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	} else if decision := s.applyFaults[11].Recovery(); decision.Emit {
		applicationLogger.Info("configuration restart requirements cleared", "operation", "config_apply_recovered", "owner_id", s.id, "category", 11, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	applicationLogger.Info("prepared configuration batch published", "operation", "config_apply_complete", "owner_id", s.id, "version", report.Version, "applied", report.Applied, "failed", report.Failed, "restart_required", report.RestartRequired, "installed", report.Installed)
}
