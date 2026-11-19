package job

import (
	"context"
	"time"
)

// Finish 业务作用：沿本owner实际领取链受理一次完成，先关闭全部业务安全点，再以旧权威预算提交原结果。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的调用，实际提交同时受原本地单调窗口限制。
// - outcome：NewOutcome冻结的业务结果；宿主须先让业务及defer真实退出，协作取消在受理时固定为CANCELLED。
// 返回：原Raw持久事实或固定错误，完整迟到ACK保持；输入拒绝不消费完成权，受理后永不重放或恢复业务。InFlight持续到实际Raw和本地确认日志退出，不提供Handler监督或物理去重。
func (a *FanoutAttempt) Finish(ctx context.Context, outcome *Outcome) (result *FanoutFinishResult, err error) {
	if a == nil || a.state == nil {
		return nil, ErrFanoutAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if outcome == nil || outcome.description == nil {
		return nil, ErrOutcome
	}
	s := a.state
	request, deadline, err := s.reserveFanoutCompletion(ctx, outcome.description)
	if err != nil {
		if err == ErrFanoutAttemptBusy {
			s.observeFanoutAttempt(2)
		}
		return nil, err
	}
	defer s.endFanoutCall()
	rpc, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	rawReturned, completed := false, false
	defer func() {
		if !completed {
			_ = recover()
			if !rawReturned {
				result, err = nil, ErrFanoutFinishVerification
				if s.fanoutCompletionUnsettled(s.completionIntent) {
					err = ErrFanoutFinishUnknown
				}
			}
		}
		// Goexit也会执行该发布；以Raw真实未决为依据，不把异常退出或调用取消一概猜作已发送。
		s.publishFanoutCompletionResult(result, err)
	}()
	s.observeFanoutAttemptRecovery(2)
	catalog := &FanoutHandlerCatalog{
		state: s.catalog,
	}
	result, err = catalog.Finish(rpc, request)
	rawReturned = true
	// 完整Raw事实先发布，本地确认日志可能继续阻塞；真实InFlight仍由最外层defer结束。
	s.publishFanoutCompletionResult(result, err)
	if err == nil {
		s.observeFanoutAttempt(8)
	}
	completed = true
	return result, err
}

// reserveFanoutCompletion 业务作用：把有界结果与原真实token冻结为单次意图，摘要计算不阻塞控制锁，最终受理仍复验当前旧权威。
// 参数说明：
// - ctx：已检查的原总调用，受理时再次检查，避免摘要准备后发送已取消意图。
// - outcome：不可变业务结果，不保留可由调用方替换的wrapper。
// 返回：完成请求及旧单调绝对截止；输入或当前权威拒绝不预约完成，成功受理在任何I/O及日志之前关闭业务门禁并保留真实在途。
func (s *fanoutAttemptState) reserveFanoutCompletion(ctx context.Context, outcome *OutcomeDescription) (*FanoutFinishRequest, time.Time, error) {
	for {
		s.mu.Lock()
		err := s.fanoutCompletionErrorLocked(time.Now())
		attempt, token, cancelled := s.attempt, s.token, s.cancelled
		s.mu.Unlock()
		if err != nil {
			return nil, time.Time{}, err
		}
		origin, err := s.fanoutOwnerRenewRequest(attempt, token)
		if err != nil {
			return nil, time.Time{}, err
		}
		value := *outcome
		if cancelled {
			value.Code = ResultCancelled
		}
		request, err := freezeFanoutFinishRequest(origin.state, &value)
		if err != nil {
			return nil, time.Time{}, err
		}
		s.mu.Lock()
		err = s.fanoutCompletionErrorLocked(time.Now())
		if err == nil {
			err = layoutCallContext(ctx)
		}
		if err != nil {
			s.mu.Unlock()
			return nil, time.Time{}, err
		}
		// 取消只会从false变为true；准备期间新到的协作取消必须先形成匹配结果，再预约一次完成。
		if cancelled != s.cancelled {
			s.mu.Unlock()
			continue
		}
		deadline := s.authorityStarted.Add(s.budget)
		// 同锁先关闭所有上下文，后续网络与诊断只能收口，不能继续或重新开放业务副作用。
		s.completionRequested, s.revoked = true, true
		// 状态观察只需有界意图键，不在owner中额外保留已交付的结果摘要正文。
		d := request.state.description
		s.completionIntent = &fanoutFinishPendingKey{
			fanoutID: d.FanoutID,
			seq:      d.Seq,
			epoch:    d.AssignmentEpoch,
			token:    d.AttemptToken,
			intent:   d.IntentDigest,
		}
		s.beginFanoutCallLocked(ctx)
		s.mu.Unlock()
		return request, deadline, nil
	}
}

// publishFanoutCompletionResult 业务作用：在本地诊断前发布Raw真实确认，并在异常栈退出时保留同一结局。
// 参数说明：
// - result：本次Raw完整回复或nil，不从公开描述恢复事实。
// - err：同次Raw固定结局，调用取消不被猜测为Unknown。
// 返回：无；只更新本owner确认，不解除真实在途、不恢复业务或清除Raw未决。
func (s *fanoutAttemptState) publishFanoutCompletionResult(result *FanoutFinishResult, err error) {
	s.mu.Lock()
	s.completionConfirmed = result != nil && result.description.Code == "OK"
	s.completionUnknown = err == ErrFanoutFinishUnknown
	s.mu.Unlock()
}

// fanoutCompletionErrorLocked 业务作用：区分协作取消与真正失权，只让仍活的原执行预算承接一次结果。
// 参数说明：
// - now：控制锁内当前单调时刻。
// 返回：旧窗口仍活且无非协作失权时nil；已受理、在途、未领取、过期或失权分别拒绝。调用方持锁，不能借粘性取消掩盖已耗尽窗口。
func (s *fanoutAttemptState) fanoutCompletionErrorLocked(now time.Time) error {
	if s.completionRequested {
		return ErrFanoutAttemptCompletion
	}
	if s.busy {
		return ErrFanoutAttemptBusy
	}
	local := s.fanoutAuthorityErrorLocked(now)
	if local != nil && local != ErrFanoutAttemptCancelled {
		return local
	}
	if s.completionBlocked {
		return ErrFanoutAttemptStopped
	}
	if s.authorityStarted.IsZero() {
		return ErrFanoutAttemptInactive
	}
	// cancelled优先级高于expired，因此完成必须独立复验原预算，取消不能创造新的收口租期。
	if s.expired || s.remainingFanoutAttemptLocked(now) <= 0 {
		s.expired, s.revoked, s.completionBlocked = true, true, true
		return ErrFanoutAttemptExpired
	}
	return nil
}

// fanoutCompletionUnsettled 业务作用：异常栈退出后沿原意图读取Raw未决，保持Goexit与发送权威的真实对应关系。
// 参数说明：
// - intent：本owner已经受理的原分片、assignment、token及意图，不保留结果摘要正文。
// 返回：只有该FID、seq、assignment、token及意图确实存在Raw未决时为真；不清账、推断其它意图或重发命令。
func (s *fanoutAttemptState) fanoutCompletionUnsettled(intent *fanoutFinishPendingKey) bool {
	if intent == nil {
		return false
	}
	control := &s.catalog.finish
	control.mu.Lock()
	_, exists := control.unsettled[*intent]
	control.mu.Unlock()
	return exists
}
