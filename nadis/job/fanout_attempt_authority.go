package job

import (
	"context"
	"log/slog"
	"time"
)

type FanoutAttemptStatus struct {
	Started               bool
	InFlight              bool
	Revoked               bool
	Expired               bool
	CancellationRequested bool
	CompletionRequested   bool
	CompletionConfirmed   bool
	CompletionUnknown     bool
	Remaining             time.Duration
	Attempt               int32
	AttemptToken          int64
}

// Checkpoint 业务作用：在业务安全点复验本地单调窗口和永久撤权标记，拒绝失权后的新副作用。
// 参数说明: 无。
// 返回：当前旧窗口可用时nil；续租在途仍只使用旧窗口，Start或Load尚未交付返回ErrFanoutAttemptBusy；未领取、取消、过期、撤权或已受理完成分别拒绝。不锁住外部业务，后续写入仍须使用fencing及业务幂等。
func (a *FanoutAttempt) Checkpoint() error {
	if a == nil || a.state == nil {
		return ErrFanoutAttempt
	}
	s := a.state
	s.mu.Lock()
	err := s.fanoutAuthorityErrorLocked(time.Now())
	if err == nil && s.busy && !s.renewing {
		err = ErrFanoutAttemptBusy
	}
	s.mu.Unlock()
	if err == ErrFanoutAttemptExpired {
		s.observeFanoutAttempt(1)
	} else if err == ErrFanoutAttemptStopped {
		s.observeFanoutAttempt(3)
	}
	return err
}

// Status 业务作用：交付本owner当前保守预算及真实在途责任，观察过期时先永久关门再输出事件。
// 参数说明: 无。
// 返回：独立状态快照，失权时Remaining为零；空owner拒绝。快照不提供持续授权；CompletionConfirmed只表示本owner完整Raw OK，CompletionUnknown对应原Raw未决，InFlight覆盖命令和本地确认日志，不证明Handler已退出。
func (a *FanoutAttempt) Status() (FanoutAttemptStatus, error) {
	if a == nil || a.state == nil {
		return FanoutAttemptStatus{}, ErrFanoutAttempt
	}
	s := a.state
	s.mu.Lock()
	now := time.Now()
	err := s.fanoutAuthorityErrorLocked(now)
	remaining := time.Duration(0)
	if err == nil {
		remaining = s.remainingFanoutAttemptLocked(now)
	}
	status := FanoutAttemptStatus{
		Started:               s.started,
		InFlight:              s.busy,
		Revoked:               s.revoked,
		Expired:               s.expired,
		CancellationRequested: s.cancelled,
		CompletionRequested:   s.completionRequested,
		CompletionConfirmed:   s.completionConfirmed,
		CompletionUnknown:     s.completionUnknown,
		Remaining:             remaining,
		Attempt:               s.attempt,
		AttemptToken:          s.token,
	}
	intent := s.completionIntent
	s.mu.Unlock()
	// Raw在诊断之前已留账时立即交付真实未决，不能等阻塞输出结束才让本地状态看见保护。
	if intent != nil && !status.CompletionUnknown {
		status.CompletionUnknown = s.fanoutCompletionUnsettled(intent)
	}
	if err == ErrFanoutAttemptExpired {
		s.observeFanoutAttempt(1)
	} else if err == ErrFanoutAttemptStopped {
		s.observeFanoutAttempt(3)
	}
	return status, nil
}

// Revoke 业务作用：永久关闭当前owner的本地执行门禁，可同时记录协作取消；保护先于任何可能阻塞的日志。
// 参数说明：
// - cancelled：为真时永久记录协作取消，为假时同时关闭本owner的后续完成权；后补取消不能撤销已有失权。
// 返回：有效owner关门后nil；空owner拒绝。不取消或等待正在运行的Redis调用、不强停Handler、不写远端取消或完成状态。
func (a *FanoutAttempt) Revoke(cancelled bool) error {
	if a == nil || a.state == nil {
		return ErrFanoutAttempt
	}
	a.state.revokeFanoutAttempt(cancelled)
	return nil
}

// Wait 业务作用：等待本owner真实命令和最终日志退出，等待超时不抹除仍在运行的责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的等待预算。
// 返回：当前在途调用已退出时nil；预算或取消返回固定上下文错误，owner保持原状态。此方法不撤权、不等待Handler，也不关闭借用来源。
func (a *FanoutAttempt) Wait(ctx context.Context) error {
	if a == nil || a.state == nil {
		return ErrFanoutAttempt
	}
	s := a.state
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutAttempt(6)
		return err
	}
	s.mu.Lock()
	done, busy := s.done, s.busy
	s.mu.Unlock()

	if busy {
		select {
		case <-done:
		case <-ctx.Done():
			s.observeFanoutAttempt(6)
			return ErrLayoutContext
		}
	}
	s.observeFanoutAttemptRecovery(2)
	s.observeFanoutAttemptRecovery(6)
	return nil
}

// adoptFanoutLease 业务作用：按本次根、目标和原租约共同截止折算初始单调窗口，迟到事实只能交付而不能恢复已撤权业务。
// 参数说明：
// - started：本owner任何底层读取和日志前的单调起点，不能由业务替换。
// - result：本owner真实领取链形成的完整事实和私有当前权威截止。
// 返回：全部耗时与安全余量扣除后仍有效时建立窗口；取消、撤权、时间异常或任一期限耗尽均永久关闭，不丢弃原持久回执。
func (s *fanoutAttemptState) adoptFanoutLease(started time.Time, result *FanoutStartResult) error {
	s.mu.Lock()
	now := time.Now()
	if s.callContext != nil && s.callContext.Err() != nil {
		// 调用取消撤回本地继续执行意图，服务端随后成功只能作为持久事实保留。
		s.revoked, s.completionBlocked = true, true
	}
	var err error
	if s.revoked {
		err = s.fanoutAuthorityErrorLocked(now)
	}
	if err == nil {
		config := s.profile.description.Config
		span := min(result.description.LeaseUntil, result.authorityUntil) - result.description.RedisNow
		usable := span - config.RenewRTTAllowanceMillis - config.ClockDriftAllowanceMillis
		if span <= 0 || span > MaxRuntimeDurationMillis || usable <= 0 || started.IsZero() || now.Sub(started) < 0 || now.Sub(started) >= time.Duration(usable)*time.Millisecond {
			// 根或目标先到期同样不能继续执行；不将巨大绝对纪元或回复到达时刻变成新的完整租期。
			s.expired, s.revoked, s.completionBlocked = true, true, true
			err = ErrFanoutAttemptExpired
		} else {
			s.authorityStarted, s.budget = started, time.Duration(usable)*time.Millisecond
		}
	}
	callContext := s.callContext
	s.mu.Unlock()
	if err != nil && callContext != nil {
		protectFanoutHandlerUnsettled(callContext, false)
	}
	if err == ErrFanoutAttemptExpired {
		s.observeFanoutAttempt(1)
	}
	return err
}

// remainingFanoutAttemptLocked 业务作用：仅消耗本地单调时间，避免纪元墙钟变化或巨大截止相加扩张执行窗口。
// 参数说明：
// - now：持有控制锁时取得的单调时刻。
// 返回：非负剩余预算；未建立、时间倒退或已耗尽为零，调用方必须持锁。
func (s *fanoutAttemptState) remainingFanoutAttemptLocked(now time.Time) time.Duration {
	if s.authorityStarted.IsZero() {
		return 0
	}
	elapsed := now.Sub(s.authorityStarted)
	if elapsed < 0 || elapsed >= s.budget {
		return 0
	}
	return s.budget - elapsed
}

// fanoutAuthorityErrorLocked 业务作用：先永久记录过期及失权，再裁决本次业务安全点，迟到事实不能重新开放。
// 参数说明：
// - now：控制锁内的当前单调时刻。
// 返回：窗口可用时nil；已受理完成、取消、过期、撤权或未建立分别拒绝。调用方持锁，日志只能解锁后输出。
func (s *fanoutAttemptState) fanoutAuthorityErrorLocked(now time.Time) error {
	if s.completionRequested {
		return ErrFanoutAttemptCompletion
	}
	if s.callContext != nil && s.callContext.Err() != nil {
		// 取消不终止真实命令，但业务安全点必须先关门，不能等网络或日志返回后才失权。
		s.revoked, s.completionBlocked = true, true
	}
	if s.cancelled {
		return ErrFanoutAttemptCancelled
	}
	if s.expired {
		return ErrFanoutAttemptExpired
	}
	if s.revoked {
		return ErrFanoutAttemptStopped
	}
	if s.authorityStarted.IsZero() {
		return ErrFanoutAttemptInactive
	}
	if s.remainingFanoutAttemptLocked(now) == 0 {
		// 过期是当前owner的永久终态，后续服务端成功只交付持久事实，不恢复本地业务权限。
		s.expired, s.revoked, s.completionBlocked = true, true, true
		return ErrFanoutAttemptExpired
	}
	return nil
}

// revokeFanoutAttempt 业务作用：在日志之前不可逆地撤销本地窗口，重复取消仍保持粘性而不阻塞真实调用的退出。
// 参数说明：
// - cancelled：是否同时记录持久或业务显式取消。
// 返回：无；状态锁不跨越日志I/O，不清除busy或丢弃已提交命令责任。
func (s *fanoutAttemptState) revokeFanoutAttempt(cancelled bool) {
	s.mu.Lock()
	changed := !s.revoked || cancelled && !s.cancelled
	// 协作取消只关闭业务权；已有非协作失权仍永久阻止完成，后补取消不能洗去失权原因。
	if !cancelled {
		s.completionBlocked = true
	}
	s.revoked = true
	s.cancelled = s.cancelled || cancelled
	s.mu.Unlock()
	if changed {
		kind := uint8(3)
		if cancelled {
			kind = 4
		}
		s.observeFanoutAttempt(kind)
	}
}

// String 业务作用：默认格式化不展开本地窗口、执行器或token材料。
// 参数说明: 无。
// 返回：固定owner类别摘要。
func (a FanoutAttempt) String() string {
	return "job.FanoutAttempt"
}

// GoString 业务作用：详细格式化仍保持attempt责任不透明。
// 参数说明: 无。
// 返回：固定类别摘要。
func (a FanoutAttempt) GoString() string {
	return a.String()
}

// LogValue 业务作用：结构日志不自动展开执行权材料。
// 参数说明: 无。
// 返回：固定字符串属性。
func (a FanoutAttempt) LogValue() slog.Value {
	return slog.StringValue(a.String())
}
