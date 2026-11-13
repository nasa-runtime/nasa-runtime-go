package oauth

import (
	"time"
)

// run 业务作用：在每次实际请求与终态观测结束后等待固定间隔，串行发布原来源后续完整资格。
// 参数说明: 无。
// 返回：停止后正常退出；异常退出先永久关闭信任与来源准入，再保留实际任务和关闭错误。
func (s *keyRefresherState) run() {
	normal := false
	defer func() {
		_ = recover()
		if !normal {
			// 关键刷新任务异常时先撤销实际验签资格，观测阻塞或再次异常不能保留开放信任。
			s.stop()
			s.mu.Lock()
			if s.closeErr == nil {
				s.closeErr = ErrKeyRefresherAborted
			}
			s.mu.Unlock()
			s.beginClose()
		}
		s.mu.Lock()
		s.loop = false
		finish := s.claimClose()
		s.mu.Unlock()
		if finish {
			go s.finishClose()
		}
	}()
	for {
		timer := time.NewTimer(s.interval)
		select {
		case <-s.lifetime.Done():
			timer.Stop()
			normal = true
			return
		case <-timer.C:
		}
		s.mu.Lock()
		closing := s.closing
		s.mu.Unlock()
		if closing {
			normal = true
			return
		}
		candidate, err := (&RemoteKeySource{state: s.source}).Fetch(s.lifetime)
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			normal = true
			return
		}
		// 私有来源永久失去关闭证明后不再尝试刷新，保留该错误并使关键任务退出，不能无限等待自恢复。
		if s.source.nativeCloseFailed.Load() || s.source.nativeAborted.Load() || err == ErrRemoteSourceClosed {
			s.failures = remoteCount(s.failures)
			if s.closeErr == nil {
				s.closeErr = ErrKeyRefresherClose
				if s.source.nativeAborted.Load() {
					s.closeErr = ErrKeyRefresherAborted
				}
			}
			s.mu.Unlock()
			return
		}
		if err == nil {
			// 发布仍受原停止门禁与原单调取得期限约束，失败不能为last-good独立刷新时间。
			_, err = (&FreshKeyRegistry{state: s.registry}).Rotate(candidate)
		}
		if err == nil {
			s.successes = remoteCount(s.successes)
		} else {
			s.failures = remoteCount(s.failures)
		}
		s.mu.Unlock()
		s.observe(err)
	}
}

// observe 业务作用：以一个固定失败类别记录后续刷新与恢复，不记录网络错误、URL或密钥材料。
// 参数说明：
// - err：组件固定刷新结局，nil表示完整有期帧已经成功发布。
// 返回：失败WARN、恢复及成功INFO；抑制数有界，同步观测仍属于实际刷新任务。
func (s *keyRefresherState) observe(err error) {
	if err != nil {
		if event := s.fault.Failure(); event.Emit {
			remoteLogger.Warn("key refresh retained last good", "operation", "key_refresher_rejected", "owner_id", s.source.id, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
		return
	}
	if event := s.fault.Recovery(); event.Emit {
		remoteLogger.Info("key refresh recovered", "operation", "key_refresher_recovered", "owner_id", s.source.id, "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
	remoteLogger.Info("key refresh published", "operation", "key_refresher_published", "owner_id", s.source.id)
}

// observeRefresherPlan 业务作用：在固定类别观测完整刷新声明与后续恢复，不展开配置、URL或证书。
// 参数说明：
// - success：本次构造是否完整交付独立owner。
// 返回：声明失败WARN、恢复INFO且计数有界，不启动任务或取得宿主日志关闭权。
func observeRefresherPlan(success bool) {
	if !success {
		if event := keyRefresherPlanFault.Failure(); event.Emit {
			remoteLogger.Warn("key refresher declaration rejected", "operation", "key_refresher_prepare", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
		}
		return
	}
	if event := keyRefresherPlanFault.Recovery(); event.Emit {
		remoteLogger.Info("key refresher declaration accepted", "operation", "key_refresher_prepare_recovered", "suppressed", event.Suppressed, "event_sequence", event.Sequence)
	}
}
