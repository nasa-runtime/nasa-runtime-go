package napp

import (
	"context"
	"errors"
	"math"
	"reflect"
)

// Reload 业务作用：沿冻结来源加载完整候选，准备变化目标、复验来源并在应用门禁内发布真实结论。
// 参数说明：
// - ctx：来源、全局校验、准备与安装前取消边界；回收另用固定的整批CleanupTimeout。
// 返回：来源观察与本次发布报告；同值不推进业务版本或重复安装。错误仍可能伴随Changed=true，表示已发布但回收尚未完成，不能据错误推断未生效。
func (r *FileConfigReloader) Reload(ctx context.Context) (report ConfigReloadReport, err error) {
	report, _, err = r.reloadFileConfig(ctx, 0)
	return report, err
}

// reloadFileConfig 业务作用：把已接受的完整来源候选交给所属观察驱动，同时保留重载与回收的真实责任。
// 参数说明：
// - ctx：来源、准备与安装前的取消和期限。
// - driver：已登记的唯一驱动身份，直接调用为0。
// 返回：事实报告及已成功接受的候选；观察尚未接受时，候选为nil，返回错误不能抹掉已经接受或发布的事实。
func (r *FileConfigReloader) reloadFileConfig(ctx context.Context, driver uint64) (report ConfigReloadReport, accepted *FileConfigCandidate, err error) {
	if r == nil || ctx == nil {
		observeConfigReloadConstruction(nil, ErrConfigReloadInvalid)
		return report, nil, ErrConfigReloadInvalid
	}
	if err = r.beginOwnedConfigReload(false, driver); err != nil {
		r.observeConfigReload(report, err, true)
		return report, nil, err
	}
	normal := false
	defer func() {
		if !normal {
			r.stopConfigReloadFailure()
		}
		defer r.endConfigReload()
		r.observeConfigReload(report, err, normal)
	}()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	r.mu.Lock()
	r.cancel = cancel
	stopped := r.stopped
	r.mu.Unlock()
	if stopped {
		cancel()
	}
	report, accepted, err = r.reloadCandidate(call)
	// 即使候选被拒绝也须处理已取得的对象；整批共用独立期限，不能因调用方取消而遗失回收责任。
	cleanup, cleanupCancel := context.WithTimeout(context.Background(), r.options.CleanupTimeout)
	defer cleanupCancel()
	releaseErr := r.releaseConfigResources(cleanup)
	cleanupCancel()
	if releaseErr != nil {
		r.stopConfigReloadFailure()
		err = errors.Join(err, releaseErr)
	}
	normal = true
	return report, accepted, err
}

// reloadCandidate 业务作用：在唯一调用名额内保持来源观察、期望配置与各目标有效材料彼此独立。
// 参数说明：
// - ctx：来源加载和准备阶段的可取消上下文，最终同步安装使用同一取消信号。
// 返回：本次事实报告及已成功接受的来源候选；所有资源仍留在owner目录，调用方随后统一处理回收。
func (r *FileConfigReloader) reloadCandidate(ctx context.Context) (report ConfigReloadReport, accepted *FileConfigCandidate, err error) {
	report.OwnerID = r.id
	current := r.current
	report.Version = current.version
	if err := ctx.Err(); err != nil {
		return report, accepted, err
	}
	r.gate.mu.RLock()
	closed, open := r.gate.closed, r.gate.open
	r.gate.mu.RUnlock()
	// 已知应用关闭或尚未开放时不访问来源和准备资源，最终安装仍须再次取得同一门禁。
	if closed {
		r.StopAdmission()
		return report, accepted, ErrClosed
	}
	if !open {
		return report, accepted, ErrNotReady
	}
	if r.store.Load().Snapshot() != current {
		// 外部发布使本owner的有效材料基线失去资格，不能据旧记录继续安装。
		r.stopConfigReloadFailure()
		return report, accepted, ErrConfigVersionStale
	}
	if r.store.Snapshot().Closed {
		r.StopAdmission()
		return report, accepted, ErrConfigStoreClosed
	}
	observation := r.source.Observation()
	candidate, err := r.source.Load(ctx)
	if err != nil {
		return report, accepted, err
	}
	size := candidate.config.Fingerprint().Report().Bytes
	if size > MaxReloadCandidateBytes {
		return report, accepted, ErrConfigReloadCapacity
	}
	if r.options.Validate != nil {
		if err := r.options.Validate(ctx, candidate.config.Resolution()); err != nil {
			if cause := ctx.Err(); cause != nil {
				return report, accepted, cause
			}
			return report, accepted, ErrConfigReloadValidation
		}
	}
	// 启动合同先于资源准备和观察接受；整帧拒绝不会把新名称或权限配给仍在服务的旧owner。
	if err := r.checkFrozenConfig(ctx, candidate.config.Resolution()); err != nil {
		return report, accepted, err
	}
	// 全局校验可能等待外部材料，已知来源变化不能继续准备或把同值候选标为已观察。
	if err := r.source.Revalidate(ctx, candidate); err != nil {
		return report, accepted, err
	}
	if candidate.config.Fingerprint().Digest() == r.digest {
		observed, _, err := r.source.AcceptObservation(ctx, candidate, observation.Revision)
		report.ObservationRevision = observed.Revision
		if err != nil {
			return report, accepted, err
		}
		accepted = candidate
		view := r.store.Load()
		if view.Snapshot() != current {
			r.stopConfigReloadFailure()
			return report, accepted, ErrConfigVersionStale
		}
		report = reloadReport(r.id, observed.Revision, false, view)
		return report, accepted, nil
	}
	if current.version == math.MaxUint64 {
		return report, accepted, ErrConfigVersionExhausted
	}
	if err := r.reserveConfigSnapshot(size); err != nil {
		return report, accepted, err
	}
	snapshot, err := NewConfigSnapshot(current.version+1, candidate.config.Resolution())
	if err != nil {
		return report, accepted, err
	}
	updates := make([]ConfigTargetUpdate, len(r.targets))
	prepared := make([]*trackedConfigResource, len(r.targets))
	for index, target := range r.targets {
		value, present, err := snapshot.Lookup(ctx, target.Path)
		if err != nil {
			return report, accepted, err
		}
		previous, existed, err := r.effective[index].Lookup(ctx, target.Path)
		if err != nil {
			return report, accepted, err
		}
		same := present == existed
		if same {
			same, err = sameConfigAuthority(ctx, previous, value)
			if err != nil {
				return report, accepted, err
			}
		}
		update := ConfigTargetUpdate{
			Target: target.Name,
			State:  ReloadApplied,
		}
		if !same && target.Prepare == nil {
			update.State = ReloadRestartRequired
		}
		if !same && target.Prepare != nil {
			resource, prepareErr := target.Prepare(ctx, value, present)
			// 正常返回的有效owner先登记，再处理准备结论；同时返回错误不能丢弃已取得资源。
			if validConfigResource(resource) {
				r.mu.Lock()
				r.owners = append(r.owners, resource)
				r.mu.Unlock()
				if prepareErr == nil {
					prepared[index] = &trackedConfigResource{owner: resource}
					update.Prepared = prepared[index]
				}
			} else if prepareErr == nil {
				prepareErr = ErrConfigReloadInvalid
			}
			if prepareErr != nil {
				update.State = ReloadApplyFailed
			}
			if err := ctx.Err(); err != nil {
				return report, accepted, err
			}
		}
		updates[index] = update
	}
	// 所有准备结束后再次完整复验；观察事实先独立提交，后续应用资格失败不抹掉已经接受的来源事实。
	observed, _, err := r.source.AcceptObservation(ctx, candidate, observation.Revision)
	report.ObservationRevision = observed.Revision
	if err != nil {
		return report, accepted, err
	}
	accepted = candidate
	applied, err := r.store.ApplyPrepared(ctx, r.gate, current.version, snapshot, updates)
	if err != nil {
		if errors.Is(err, ErrConfigVersionStale) {
			r.stopConfigReloadFailure()
		}
		return report, accepted, err
	}
	report.Version = applied.Version
	report.Changed = true
	report.Applied = applied.Applied
	report.Failed = applied.Failed
	report.RestartRequired = applied.RestartRequired
	r.mu.Lock()
	r.current = snapshot
	r.digest = candidate.config.Fingerprint().Digest()
	r.retained[snapshot] = size
	for index, update := range updates {
		// 只有实际安装成功或值已等于有效材料才能推进基线，失败和重启要求继续保留旧快照。
		if update.State == ReloadApplied && (prepared[index] == nil || prepared[index].installed) {
			r.effective[index] = snapshot
		}
	}
	r.pruneConfigSnapshots()
	r.mu.Unlock()
	return report, accepted, nil
}

// trackedConfigResource 保留同步安装的实际结论，不从后来可能更新的全局视图推断本次结果。
type trackedConfigResource struct {
	owner     ConfigPreparedResource
	installed bool
}

// Install 业务作用：调用已准备目标并记录本次实际成功事实，供锁外有效材料跟踪使用。
// 参数说明: 无。
// 返回：原安装错误；仅正常成功才记installed，异常时仍由资源目录保留原owner。
func (r *trackedConfigResource) Install() error {
	err := r.owner.Install()
	r.installed = err == nil
	return err
}

// validConfigResource 业务作用：拒绝带类型的空owner，避免把未取得资源当作可安装或可回收对象。
// 参数说明：
// - resource：准备器正常返回的候选对象。
// 返回：接口及其可空底层值均非nil时为true，不调用对象方法。
func validConfigResource(resource ConfigPreparedResource) bool {
	if resource == nil {
		return false
	}
	value := reflect.ValueOf(resource)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return !value.IsNil()
	}
	return true
}

// reserveConfigSnapshot 业务作用：在准备资源之前为最坏情况下仍需保留的全部旧有效快照和新候选预留额度。
// 参数说明：
// - size：新候选的确定JSON字节数，已通过单候选上限。
// 返回：累计额度足够时成功；拒绝不调用任何准备器，不把预期安装成功后的释放提前记账。
func (r *FileConfigReloader) reserveConfigSnapshot(size int) error {
	total := size
	for _, bytes := range r.retained {
		if bytes > r.options.RetainedBytes-total {
			return ErrConfigReloadCapacity
		}
		total += bytes
	}
	return nil
}

// pruneConfigSnapshots 业务作用：在成功发布并更新有效基线后释放不再由本owner需要的历史快照引用。
// 参数说明: 无。
// 返回：无I/O；调用方持有mu，当前期望、任一目标最后成功快照及声明冻结规则时的启动快照继续保留。
func (r *FileConfigReloader) pruneConfigSnapshots() {
	used := make(map[*ConfigSnapshot]struct{}, len(r.effective)+1)
	used[r.current] = struct{}{}
	// 启动冻结值是持续安全基线，当前目标全部更新后仍不能删除它或漏记保留预算。
	if r.initial != nil {
		used[r.initial] = struct{}{}
	}
	for _, snapshot := range r.effective {
		used[snapshot] = struct{}{}
	}
	for snapshot := range r.retained {
		if _, keep := used[snapshot]; !keep {
			delete(r.retained, snapshot)
		}
	}
}

// reloadReport 业务作用：为同值轮询保留当前真实目标状态，不把未重复安装解释为全部成功。
// 参数说明：
// - owner：当前重载实例身份。
// - observation：本次接受的来源观察序号。
// - changed：本次是否实际推进期望版本。
// - view：用于本报告的固定完整视图。
// 返回：只含有限计数的事实报告，不改变任何状态。
func reloadReport(owner, observation uint64, changed bool, view *ConfigView) ConfigReloadReport {
	report := ConfigReloadReport{
		OwnerID:             owner,
		ObservationRevision: observation,
		Version:             view.snapshot.version,
		Changed:             changed,
	}
	for _, status := range view.statuses {
		switch status.State {
		case ReloadApplied:
			report.Applied++
		case ReloadApplyFailed:
			report.Failed++
		case ReloadRestartRequired:
			report.RestartRequired++
		}
	}
	return report
}
