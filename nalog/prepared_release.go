package nalog

import (
	"context"
	"errors"
)

// Release 业务作用：在发布锁外停止并等待旧文件或未安装候选，保留超时后继续回收的唯一责任。
// 参数说明：
// - ctx：本次等待期限，不能截断底层实际Write、Sync、Close或同步结果日志。
// 返回：真实回收成功时nil；未结束可重试，已结束的文件失败返回ErrLogRetirement并保留快照，之后幂等调用nil，不撤销已安装路由。
func (p *PreparedLogConfig) Release(ctx context.Context) (err error) {
	if p == nil || p.done == nil {
		observeLogCandidatePhase(2, 0, ErrLogConfig, false)
		return ErrLogConfig
	}
	if ctx == nil {
		observeLogCandidatePhase(2, p.state.OwnerID, ErrLogContext, false)
		return ErrLogContext
	}
	p.mu.Lock()
	if p.state.Released {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	if err = ctx.Err(); err != nil {
		observeLogCandidatePhase(2, p.state.OwnerID, err, false)
		return err
	}
	p.mu.Lock()
	if p.state.Released {
		p.mu.Unlock()
		return nil
	}
	if p.state.Releasing {
		p.mu.Unlock()
		observeLogCandidatePhase(2, p.state.OwnerID, ErrLogBusy, false)
		return ErrLogBusy
	}
	// 先永久撤销安装资格，再锁外执行停止、等待和日志；超时不能让正在放弃的文件重新生效。
	p.state.ReleaseStarted = true
	p.state.Releasing = true
	target := p.candidate
	if p.state.Installed {
		target = p.retired
	}
	p.mu.Unlock()
	completed := false
	normal := false
	defer func() {
		defer func() {
			p.mu.Lock()
			p.state.Releasing = false
			if completed {
				p.state.Released = true
				p.base = logOutput{}
				p.resolved = nil
				p.candidate = nil
				p.retired = nil
			}
			p.mu.Unlock()
			if completed {
				p.releaseReservation()
			}
		}()
		observeLogCandidateRelease(p.Snapshot(), err, normal, completed)
	}()
	// 新队列已绑定旧文件完成通知；停止旧准入后仍由旧worker真实排干，不能跳过其写入和关闭。
	target.StopAdmission()
	err = target.Wait(ctx)
	completed = target.Snapshot().Drained
	if completed && err != nil {
		p.mu.Lock()
		p.state.RetirementErr = ErrLogRetirement
		p.mu.Unlock()
		err = errors.Join(ErrLogRetirement, err)
	}
	normal = true
	return err
}
