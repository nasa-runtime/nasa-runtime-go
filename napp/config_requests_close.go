package napp

import "context"

// Close 业务作用：停止请求与换代准入，等待当前代、旧代和已受理候选准备的真实责任全部退出。
// 参数说明：
// - ctx：当前等待预算，不取消既有请求或同步准备、清理与日志。
// 返回：所有私有材料和最终关闭日志结束才成功；异常保持固定失败，等待超时不丢失最后使用者或准备者的收尾责任。
func (s *ConfigRequestStore) Close(ctx context.Context) (err error) {
	normal := false
	defer func() {
		observeConfigRequests(3, normal, err)
	}()
	if ctx == nil || s == nil || s.state == nil {
		normal = true
		return ErrConfigRequestsInvalid
	}
	state := s.state
	state.mu.Lock()
	started := !state.closing
	// 在任何关闭日志之前停止新的选代与候选准入，已登记但尚未进入底层Use的调用同样保留责任。
	state.stopped = true
	state.closing = true
	state.current.retired = true
	state.mu.Unlock()
	if started {
		func() {
			observed := false
			defer func() {
				state.mu.Lock()
				if !observed {
					state.failed = true
				}
				state.announced = true
				state.mu.Unlock()
				state.advanceRetirement()
			}()
			applicationLogger.Info("managed configuration requests closing", "operation", "config_requests_closing", "state_sequence", 1)
			observed = true
		}()
	}
	err = waitConfigRequestCompletion(ctx, state.done, func() error {
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.failed {
			return ErrConfigRequestsFailed
		}
		return nil
	})
	normal = true
	return err
}

// advanceRetirement 业务作用：在短锁内选择唯一可清理代际，再由当前调用在锁外完成真实关闭。
// 参数说明: 无。
// 返回：最多处理当前与一份旧代，不创建后台任务；每份责任有独立defer，一份异常不跳过已取得的其它清理。
func (s *configRequestState) advanceRetirement() {
	var pending [2]*configRequestGeneration
	s.mu.Lock()
	if s.closing && !s.announced {
		// 首次关闭观测仍在执行时保留材料，不能让后来的等待者越过该责任宣布整体完成。
		s.mu.Unlock()
		return
	}
	for index, generation := range [2]*configRequestGeneration{s.retiring, s.current} {
		if generation != nil && generation.retired && generation.uses == 0 && !generation.closing {
			generation.closing = true
			pending[index] = generation
		}
	}
	finish := s.closing && !s.preparing && s.current.finished && s.retiring == nil && !s.finalizing
	if finish {
		s.finalizing = true
		s.closed = true
	}
	s.mu.Unlock()
	for _, generation := range pending {
		if generation != nil {
			defer s.retireGeneration(generation)
		}
	}
	if finish {
		s.finishRequestsClose()
	}
}

// retireGeneration 业务作用：在全部选代调用退出后清除该代材料，并以真实关闭和观测结果结束唯一退役。
// 参数说明：
// - generation：已取得关闭责任的当前或旧代，新的请求不能再登记到它。
// 返回：清理及日志结束后才解除两代容量；异常先保护发布槽，后续Close仍会处理其余当前代。
func (s *configRequestState) retireGeneration(generation *configRequestGeneration) {
	normal := false
	var err error
	defer func() {
		s.mu.Lock()
		if !normal || err != nil {
			s.failed = true
			s.stopped = true
			generation.err = ErrConfigRequestsFailed
		}
		generation.finished = true
		if s.retiring == generation {
			s.retiring = nil
		}
		close(generation.done)
		s.mu.Unlock()
		s.advanceRetirement()
	}()
	err = generation.owner.Close(context.Background())
	if err != nil {
		// 不能在旧材料退役失败后继续积累新代；已发布的新代仍保留其事实并由Close负责收尾。
		s.protectRequests()
		applicationLogger.Error("managed configuration generation retirement failed", "operation", "config_requests_retired", "version", generation.version)
	} else {
		applicationLogger.Info("managed configuration generation retired", "operation", "config_requests_retired", "version", generation.version)
	}
	normal = true
}

// finishRequestsClose 业务作用：在所有代际、准备调用和清理日志退出后发布唯一关闭终态。
// 参数说明: 无。
// 返回：done晚于最终输出，异常保留物理退役事实及固定失败，不重新开放任何准入。
func (s *configRequestState) finishRequestsClose() {
	observed := false
	defer func() {
		if !observed {
			s.protectRequests()
		}
		close(s.done)
	}()
	s.mu.Lock()
	failed := s.failed
	s.mu.Unlock()
	if failed {
		applicationLogger.Error("managed configuration requests closed after failure", "operation", "config_requests_closed", "state_sequence", 2)
	} else {
		applicationLogger.Info("managed configuration requests closed", "operation", "config_requests_closed", "state_sequence", 2)
	}
	observed = true
}
