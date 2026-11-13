package oauth

import (
	"context"
	"log/slog"
)

// StopAdmission 业务作用：无IO地永久撤销原信任域资格并停止原来源受理，通知实际任务退出。
// 参数说明: 无。
// 返回：先停止真实验签与轮换，再停止来源及取消通知；不等待实际TLS、Close或日志，仍须Wait。
func (r *KeyRefresher) StopAdmission() {
	if r == nil || r.state == nil {
		return
	}
	r.state.stop()
}

// stop 业务作用：按唯一owner门禁先保护信任再通知来源及任务停止，不能由观察取消恢复资格。
// 参数说明: 无。
// 返回：幂等短内存停止，不发布Closed、不执行关闭日志，不替代真实排干。
func (s *keyRefresherState) stop() {
	s.mu.Lock()
	if !s.closing {
		// 不可逆撤销校验资格先于任何网络取消、关闭或观测，旧认证器不能在排干期间继续使用材料。
		s.closing = true
		if s.registry != nil {
			(&FreshKeyRegistry{state: s.registry}).StopAdmission()
		}
		(&RemoteKeySource{state: s.source}).StopAdmission()
	}
	s.mu.Unlock()
	s.cancel()
}

// Close 业务作用：承担与Wait相同的原刷新owner永久停止与真实任务、来源排干。
// 参数说明：
// - ctx：本次独立观察预算。
// 返回：原唯一关闭结局，观察失败可再次等待，不重启或转交来源。
func (r *KeyRefresher) Close(ctx context.Context) error {
	return r.Wait(ctx)
}

// Done 业务作用：供外层监督器观察原刷新owner的全部实际退出，而非仅观察取消或停止声明。
// 参数说明: 无。
// 返回：原稳定只读完成通道，关闭晚于首拉、循环、来源和终态观测；零值返回nil，不宣称已健康退出。
func (r *KeyRefresher) Done() <-chan struct{} {
	if r == nil || r.state == nil {
		return nil
	}
	return r.state.done
}

// Err 业务作用：在Done实际关闭后读取原固定退出结局，让监督器区分正常排干和关键任务异常。
// 参数说明: 无。
// 返回：未完成时nil不代表已退出；完成后保留原错误，零值拒绝，不展开底层错误或panic正文。
func (r *KeyRefresher) Err() error {
	if r == nil || r.state == nil {
		return ErrKeyRefresherInvalid
	}
	state := r.state
	select {
	case <-state.done:
		return state.closeError()
	default:
		return nil
	}
}

// Wait 业务作用：停止原owner并等待首拉、刷新任务和原生来源真实退出，最后完成唯一关闭观测。
// 参数说明：
// - ctx：观察预算；超时不释放实际名额或宣布Closed，不改变原任务预算。
// 返回：全部责任结束后原固定关闭结局；日志、任务或来源关闭异常保持错误，重复等待不清空。
func (r *KeyRefresher) Wait(ctx context.Context) error {
	if r == nil || r.state == nil || ctx == nil {
		return ErrKeyRefresherInvalid
	}
	state := r.state
	state.stop()
	state.beginClose()
	select {
	case <-state.done:
		return state.closeError()
	default:
	}
	select {
	case <-state.done:
		return state.closeError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// beginClose 业务作用：为原owner领取唯一异步关闭公告责任，观察预算不被初始日志阻塞吞掉。
// 参数说明: 无。
// 返回：只启动一个公告任务；其异常与真实退出仍由原owner跟踪。
func (s *keyRefresherState) beginClose() {
	s.mu.Lock()
	announce := !s.announcing
	s.announcing = true
	s.mu.Unlock()
	if announce {
		go s.announceClose()
	}
}

// announceClose 业务作用：在原保护生效后观测关闭，阻止任务结束跨过仍运行的初始日志。
// 参数说明: 无。
// 返回：正常或异常日志退出后才发布announced；异常保留固定错误且仍继续回收原来源。
func (s *keyRefresherState) announceClose() {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed && s.closeErr == nil {
			s.closeErr = ErrKeyRefresherClose
		}
		s.announced = true
		finish := s.claimClose()
		s.mu.Unlock()
		if finish {
			go s.finishClose()
		}
	}()
	remoteLogger.Info("key refresher closing", "operation", "key_refresher_closing", "owner_id", s.source.id)
	observed = true
}

// finishStart 业务作用：在首拉、启动观测和取消桥接实际退出后解除唯一启动责任。
// 参数说明: 无。
// 返回：失败或并发停止时最后责任领取排干；正常运行时不改变有期材料。
func (s *keyRefresherState) finishStart() {
	s.mu.Lock()
	s.starting = false
	finish := s.claimClose()
	s.mu.Unlock()
	if finish {
		go s.finishClose()
	}
}

// claimClose 业务作用：在短控制锁内授予唯一来源回收责任，启动或循环尚未退出时不能越过。
// 参数说明: 无。
// 返回：永久停止、公告结束且实际任务皆结束时首次true，不执行IO。
func (s *keyRefresherState) claimClose() bool {
	if !s.closing || !s.announced || s.starting || s.loop || s.finalizing {
		return false
	}
	s.finalizing = true
	return true
}

// finishClose 业务作用：实际任务退出后等待原来源完整排干，再记录终态并通知全部等待者。
// 参数说明: 无。
// 返回：done晚于原生来源及最终同步日志；异常只保留固定关闭事实，不声称远端服务或全局日志已关闭。
func (s *keyRefresherState) finishClose() {
	observed := false
	defer func() {
		_ = recover()
		s.mu.Lock()
		if !observed && s.closeErr == nil {
			s.closeErr = ErrKeyRefresherClose
		}
		s.closed = true
		s.mu.Unlock()
		close(s.done)
	}()
	if err := (&RemoteKeySource{state: s.source}).Wait(context.Background()); err != nil {
		s.mu.Lock()
		if s.closeErr == nil {
			s.closeErr = ErrKeyRefresherClose
		}
		s.mu.Unlock()
	}
	if s.closeError() != nil {
		remoteLogger.Error("key refresher close failed", "operation", "key_refresher_drained", "owner_id", s.source.id)
	} else {
		remoteLogger.Info("key refresher drained", "operation", "key_refresher_drained", "owner_id", s.source.id)
	}
	observed = true
}

// closeError 业务作用：交付原刷新任务和来源关闭的唯一固定结局，不被后续成功等待覆盖。
// 参数说明: 无。
// 返回：正常排干为nil，异常保留首次固定错误，不展开任何原错误或panic材料。
func (s *keyRefresherState) closeError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

// String 业务作用：默认格式化保持固定来源、信任材料与任务内部状态私有。
// 参数说明: 无。
// 返回：固定类型摘要，不发起或停止网络。
func (r KeyRefresher) String() string {
	return "oauth.KeyRefresher"
}

// GoString 业务作用：详细格式化同样不遍历原刷新owner配置。
// 参数说明: 无。
// 返回：固定类型摘要。
func (r KeyRefresher) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构化日志不隐式展开URL、密钥或原任务状态。
// 参数说明: 无。
// 返回：固定摘要，当前账目须显式读取Snapshot。
func (r KeyRefresher) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
