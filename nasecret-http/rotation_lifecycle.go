package nasecret_http

import "context"

// beginPreparation 业务作用：在同一门禁中保留唯一候选和旧代退役额度，防止重叠准备或回退材料。
// 参数说明：
// - generation：本次候选的实际材料代次。
// 返回：成功取得独占准备责任，停机、额度不足或候选没有前进时拒绝。
func (s *rotatingTLSHTTPState) beginPreparation(generation uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return ErrTLSHTTPClosed
	}
	if generation <= s.current.snapshot.Generation() {
		return ErrTLSHTTPGeneration
	}
	if s.preparing || s.retiring >= maxRetiredTLSHTTPGenerations {
		// 无法保留候选或尚未收回足够旧池时拒绝本轮，原材料继续作为当前状态。
		return ErrTLSHTTPRotationBusy
	}
	s.preparing = true
	return nil
}

// discardPreparation 业务作用：收回准备阶段未交付的池及准备责任，避免构造失败阻塞关停。
// 参数说明：
// - snapshot：准备已经取得且仍由本轮拥有的池；没有取得时为空。
// 返回：无返回值。已取得的池继续由独立收尾持有直到实际关闭。
func (s *rotatingTLSHTTPState) discardPreparation(snapshot *TLSHTTPClientSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if snapshot != nil {
		s.retireLocked(&tlsHTTPGeneration{snapshot: snapshot})
	}
	s.preparing = false
	s.completeLocked()
}

// finish 业务作用：消费唯一一次准备结果，只在许可仍有效时发布新代材料。
// 参数说明：
// - install：是否已由协调器批准本次发布。
// 返回：无返回值。批准发布时旧池保留已有借用，停止或放弃时只清理新候选。
func (p *preparedTLSHTTPRotation) finish(install bool) {
	s := p.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	next := p.next
	if next == nil {
		return
	}
	p.next = nil
	if install && !s.stopped {
		// 新代先成为唯一接纳目标，旧范围保留实际借用和完整 HTTP 生命周期。
		previous := s.current
		s.current = next
		s.retireLocked(previous)
	} else {
		// 停止已经撤销发布权，迟到 Commit 也只能完成候选资源回收。
		s.retireLocked(next)
	}
	s.preparing = false
	s.completeLocked()
}

// retireLocked 业务作用：在原锁内记下一个不再接纳新业务的代次，并决定何时交付池关闭责任。
// 参数说明：
// - generation：已经从当前槽移出或已知不会发布的唯一代次。
// 返回：无返回值。尚有业务范围时等待最后归还。
func (s *rotatingTLSHTTPState) retireLocked(generation *tlsHTTPGeneration) {
	generation.retired = true
	s.retiring++
	if generation.active == 0 {
		go s.finishRetirement(generation.snapshot)
	}
}

// release 业务作用：归还同步业务实际持有的旧代责任，最后一份退役借用退出后才开始关闭池。
// 参数说明：
// - generation：业务调用进入时捕获的确切代次。
// 返回：无返回值；当前代次保持开放，已退役的最后一次归还启动关闭。
func (s *rotatingTLSHTTPState) release(generation *tlsHTTPGeneration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	generation.active--
	if generation.retired && generation.active == 0 {
		// 已退出的范围不能补发，尚在 HTTP 内的真实调用由原池继续等待。
		go s.finishRetirement(generation.snapshot)
	}
}

// finishRetirement 业务作用：等待该代 HTTP 请求及传输池实际退出，再归还退役额度。
// 参数说明：
// - snapshot：本轮独占关闭的实际池。
// 返回：无返回值；实际关闭终态保存后才解除针对全部代次的等待。
func (s *rotatingTLSHTTPState) finishRetirement(snapshot *TLSHTTPClientSnapshot) {
	err := snapshot.Close(context.Background())
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil && s.err == nil {
		s.err = err
	}
	s.retiring--
	s.completeLocked()
}

// completeLocked 业务作用：在准备和所有退役责任都确实结束后才发布轮换组件关闭事实。
// 参数说明: 无。
// 返回：无返回值；仍有任何实际责任时保留等待。
func (s *rotatingTLSHTTPState) completeLocked() {
	if s.stopped && !s.preparing && s.retiring == 0 {
		close(s.done)
	}
}

// Close 业务作用：撤销新业务和候选发布资格，并等待已经取得的所有代次及准备责任结束。
// 参数说明：
// - ctx：本次停止等待期限；超时不取消实际关闭或抹去既有业务。
// 返回：全部责任退出后的原结果，或本次等待的取消；可再次等待同一实际关闭。
func (r *RotatingTLSHTTPClient) Close(ctx context.Context) error {
	if r == nil || r.state == nil || ctx == nil {
		return ErrTLSHTTPConfig
	}
	s := r.state
	s.mu.Lock()
	if !s.stopped {
		// 先使业务、准备和提交共同失权，再把现行 TLS 池纳入真实退役链。
		s.stopped = true
		s.retireLocked(s.current)
		s.current = nil
		s.completeLocked()
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return s.err
	case <-ctx.Done():
		select {
		case <-s.done:
			return s.err
		default:
			return ctx.Err()
		}
	}
}
