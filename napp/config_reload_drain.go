package napp

import (
	"context"
	"errors"
)

// releaseConfigResources 业务作用：在控制门禁之外逐个回收准备对象，只有真实成功才从责任目录移除。
// 参数说明：
// - ctx：整批共用的清理期限，不为后续对象重新增加预算。
// 返回：全部对象已释放时nil；失败保留原对象，异常保留当前及尚未访问对象，不自动重试或启动替代goroutine。
func (r *FileConfigReloader) releaseConfigResources(ctx context.Context) error {
	failed := false
	for index := 0; index < len(r.owners); index++ {
		r.mu.Lock()
		owner := r.owners[index]
		r.mu.Unlock()
		if owner == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(ErrConfigReloadRelease, err)
		}
		if err := owner.Release(ctx); err != nil {
			failed = true
			continue
		}
		r.mu.Lock()
		r.owners[index] = nil
		r.mu.Unlock()
	}
	if failed {
		return ErrConfigReloadRelease
	}
	r.mu.Lock()
	r.owners = nil
	r.mu.Unlock()
	return nil
}

// Wait 业务作用：等待本owner已开始的调用及其日志真正结束，不把观察期限当作资源回收完成。
// 参数说明：
// - ctx：本次等待期限，不取消实际调用；需要停止新增工作时先StopAdmission。
// 返回：当前调用结束且无待释放对象时nil；仍持有对象返回ErrConfigReloadRelease，Drain负责实际重试。
func (r *FileConfigReloader) Wait(ctx context.Context) (err error) {
	if r == nil || ctx == nil || r.id == 0 {
		observeConfigReloadConstruction(nil, ErrConfigReloadInvalid)
		return ErrConfigReloadInvalid
	}
	err = r.waitConfigCall(ctx)
	if err == nil && r.Snapshot().PendingResources > 0 {
		err = ErrConfigReloadRelease
	}
	r.observeConfigReloadWait(err)
	return err
}

// waitConfigCall 业务作用：共享当前真实调用的完成通知，不为等待者创建后台工作或提前释放名额。
// 参数说明：
// - ctx：本次观察的取消与期限，调用方已校验非nil。
// 返回：观察到无在途调用时成功；期限与实际完成同时可见时优先复核真实完成。
func (r *FileConfigReloader) waitConfigCall(ctx context.Context) error {
	for {
		r.mu.Lock()
		active, done := r.active, r.done
		r.mu.Unlock()
		if !active {
			return nil
		}
		select {
		case <-done:
		case <-ctx.Done():
			select {
			case <-done:
				continue
			default:
				return ctx.Err()
			}
		}
	}
}

// Drain 业务作用：先停止新候选，等待既有真实调用，再用同一等待上下文重试尚未释放的对象。
// 参数说明：
// - ctx：等待与整批回收共用的期限；实际Release忽略取消时仍等待它真实返回。
// 返回：仅无在途调用且全部准备对象已释放才成功；错误保留原责任，可以再次Drain，不关闭来源根、当前业务资源或ConfigStore。
func (r *FileConfigReloader) Drain(ctx context.Context) (err error) {
	if r == nil || ctx == nil || r.id == 0 {
		observeConfigReloadConstruction(nil, ErrConfigReloadInvalid)
		return ErrConfigReloadInvalid
	}
	r.StopAdmission()
	for {
		if err = r.waitConfigCall(ctx); err != nil {
			r.observeConfigReloadWait(err)
			return err
		}
		if err := ctx.Err(); err != nil && r.Snapshot().PendingResources > 0 {
			r.observeConfigReloadWait(err)
			return err
		}
		err = r.beginConfigReload(true)
		if errors.Is(err, ErrConfigReloadBusy) {
			continue
		}
		if err != nil {
			r.observeConfigReloadWait(err)
			return err
		}
		break
	}
	normal := false
	defer func() {
		if !normal {
			r.stopConfigReloadFailure()
		}
		defer r.endConfigReload()
		if !normal {
			r.observeConfigReload(ConfigReloadReport{OwnerID: r.id}, nil, false)
		} else {
			r.observeConfigReloadWait(err)
		}
	}()
	err = r.releaseConfigResources(ctx)
	if err != nil {
		r.stopConfigReloadFailure()
	}
	normal = true
	return err
}
