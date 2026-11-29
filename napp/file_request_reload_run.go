package napp

import (
	"context"
	"math"

	"nasa/nanacos"
)

// Reload 业务作用：沿固定文件合同重读完整配置和活动材料，仅在内容变化且来源复验成功时原子切换请求代。
// 参数说明：
// - ctx：本轮读取、材料准备和发布前预算；发布后用于等待旧代退役，超时不撤回已生效的新代。
// 返回：报告独立的来源观察、版本与退役事实；同值不推进版本，旧代未退役或另一轮仍在执行时立即拒忙。
func (r *FileConfigRequestReloader) Reload(ctx context.Context) (report FileConfigRequestReport, err error) {
	return r.reloadOwnedFileRequests(ctx, nil, nil)
}

// reloadOwnedFileRequests 业务作用：按唯一驱动身份受理完整材料重载，防止定时循环与手动调用并行争用来源。
// 参数说明：
// - ctx：本轮读取、准备、发布与退役等待预算。
// - driver：持有本实例借用权的驱动；直接调用为nil。
// - bundle：本应用原生观察者取得的完整组；nil 时直接读取授权来源。
// 返回：沿Reload事实报告；借用权不匹配时在任何来源读取之前拒绝为Busy。
func (r *FileConfigRequestReloader) reloadOwnedFileRequests(ctx context.Context, driver *FileConfigRequestDriver, bundle *nanacos.ConfigBundle) (report FileConfigRequestReport, err error) {
	entered, normal := false, false
	defer func() {
		observed := false
		defer func() {
			if entered {
				if !normal || !observed {
					r.protectFileRequests()
				}
				r.mu.Lock()
				r.active = false
				r.cancel = nil
				close(r.done)
				r.mu.Unlock()
			}
		}()
		if entered && !normal {
			// 未知退出先保护，不能在输出诊断期间继续受理新请求或替代来源读取。
			r.protectFileRequests()
		}
		observeFileRequests(1, report, normal, err)
		observed = true
	}()
	if ctx == nil || r == nil || r.requests == nil {
		normal = true
		return report, ErrConfigReloadInvalid
	}
	r.mu.Lock()
	state := r.requests.Snapshot()
	report.Version = state.Version
	if r.failed || state.Failed {
		r.mu.Unlock()
		normal = true
		return report, ErrConfigRequestsFailed
	}
	if r.stopped || state.Stopped {
		r.mu.Unlock()
		normal = true
		return report, ErrConfigReloadStopped
	}
	if r.active || r.driver != driver || state.Preparing || state.RetiringVersion != 0 {
		r.mu.Unlock()
		normal = true
		return report, ErrConfigReloadBusy
	}
	// 唯一完整重载名额先于任何context方法和外部材料读取，避免阻塞准备叠加突破容量。
	r.active = true
	r.done = make(chan struct{})
	entered = true
	r.mu.Unlock()
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	r.mu.Lock()
	r.cancel = cancel
	stopped := r.stopped
	r.mu.Unlock()
	if stopped {
		cancel()
	}
	report, err = r.reloadFileRequests(call, state.Version, bundle)
	normal = true
	return report, err
}

// reloadFileRequests 业务作用：在已登记的唯一责任中完成候选准备、同值判定、来源接受和有界请求换代。
// 参数说明：
// - ctx：所属Reload的可取消预算，关闭时取消但仍等待真实执行退出。
// - version：准入时固定的当前请求版本。
// - bundle：已经成功取得的原生观察材料，nil 表示本轮自行读取。
// 返回：已发生的发布不会因退役等待失败而消失；临时材料在任何退出路径清除。
func (r *FileConfigRequestReloader) reloadFileRequests(ctx context.Context, version uint64, bundle *nanacos.ConfigBundle) (report FileConfigRequestReport, err error) {
	report.Version = version
	if err := ctx.Err(); err != nil {
		return report, err
	}
	// 版本耗尽时拒绝新材料读取，不以回绕或临时同代号取得后续发布资格。
	if version == math.MaxUint64 {
		return report, ErrConfigVersionExhausted
	}
	observation := r.source.Observation()
	var candidate *FileConfigCandidate
	if bundle == nil {
		candidate, err = r.source.Load(ctx)
	} else {
		candidate, err = r.source.loadWatchedNacos(ctx, *bundle)
	}
	if err != nil {
		return report, err
	}
	view, material, identity, err := r.prepareFileRequests(ctx, candidate, version+1)
	if err != nil {
		return report, err
	}
	defer material.Destroy()
	accept := func() error {
		// 来源观察记录与请求发布是不同事实；观察成功后的日志或取消不会伪造业务发布。
		observed, _, acceptErr := r.source.AcceptObservation(ctx, candidate, observation.Revision)
		report.ObservationRevision = observed.Revision
		return acceptErr
	}
	if identity == r.identity {
		if err := accept(); err != nil {
			return report, err
		}
		if err := ctx.Err(); err != nil {
			return report, err
		}
		report.RetirementComplete = true
		return report, nil
	}
	publication, err := r.requests.publishConfigRequests(ctx, version, view, func() error {
		// 私有请求候选已完成复制，先清除临时正文，再复验完整文件来源，避免准备期间的变化越过发布门禁。
		material.Destroy()
		return accept()
	})
	report.Changed = publication.Published
	report.RetirementComplete = publication.RetirementComplete
	if publication.Published {
		report.Version = publication.Version
		r.identity = identity
	}
	return report, err
}
