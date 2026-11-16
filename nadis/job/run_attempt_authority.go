package job

import (
	"context"
	"log/slog"
	"time"
)

type RunAttemptStatus struct {
	Started               bool
	InFlight              bool
	Revoked               bool
	Expired               bool
	CancellationRequested bool
	Remaining             time.Duration
	Attempt               int32
	AttemptToken          int64
	PreparingFanout       bool
	TransferredToFanout   bool
	FanoutOutcomeUnknown  bool
}

// Checkpoint 业务作用：在业务安全点复验本地单调窗口和永久撤权标记，拒绝失权后的新副作用。
// 参数说明: 无。
// 返回：该观察时刻可用时nil；准备预约返回ErrRunAttemptPreparing，移交后返回ErrRunAttemptTransferred，未领取、取消、过期或撤权分别拒绝。不锁住外部业务，后续写入仍须使用fencing及业务幂等。
func (a *RunAttempt) Checkpoint() error {
	if a == nil || a.state == nil {
		return ErrRunAttempt
	}
	s := a.state
	s.mu.Lock()
	err := s.authorityErrorLocked(time.Now())
	if err == nil && s.preparing {
		err = ErrRunAttemptPreparing
	}
	s.mu.Unlock()
	if err == ErrRunAttemptExpired {
		s.observeAttempt(2)
	} else if err == ErrRunAttemptStopped {
		s.observeAttempt(4)
	}
	return err
}

// Status 业务作用：交付本owner当前保守预算及真实在途责任，观察过期时先永久关门再输出事件。
// 参数说明: 无。
// 返回：独立状态快照，失权时Remaining为零；空owner拒绝。快照不提供持续授权，InFlight只描述本owner命令和日志，不证明Handler已退出。
func (a *RunAttempt) Status() (RunAttemptStatus, error) {
	if a == nil || a.state == nil {
		return RunAttemptStatus{}, ErrRunAttempt
	}
	s := a.state
	s.mu.Lock()
	now := time.Now()
	err := s.authorityErrorLocked(now)
	remaining := time.Duration(0)
	if err == nil {
		remaining = s.remainingAttemptLocked(now)
	}
	status := RunAttemptStatus{
		Started:               s.started,
		InFlight:              s.busy || s.preparing,
		Revoked:               s.revoked,
		Expired:               s.expired,
		CancellationRequested: s.cancelled,
		Remaining:             remaining,
		Attempt:               s.attempt,
		AttemptToken:          s.token,
		PreparingFanout:       s.preparing,
		TransferredToFanout:   s.fanoutTransferred,
		FanoutOutcomeUnknown:  s.fanoutUnknown,
	}
	s.mu.Unlock()
	if err == ErrRunAttemptExpired {
		s.observeAttempt(2)
	} else if err == ErrRunAttemptStopped {
		s.observeAttempt(4)
	}
	return status, nil
}

// Revoke 业务作用：永久关闭当前owner的本地执行门禁，可同时记录协作取消；保护先于任何可能阻塞的日志。
// 参数说明：
// - cancelled：为真时永久记录取消，为假时仅撤销本地执行权。
// 返回：有效owner关门后nil；空owner拒绝。不取消或等待正在运行的Redis调用、不强停Handler、不写远端取消或完成状态。
func (a *RunAttempt) Revoke(cancelled bool) error {
	if a == nil || a.state == nil {
		return ErrRunAttempt
	}
	a.state.revokeAttempt(cancelled)
	return nil
}

// Wait 业务作用：等待本owner真实命令和最终日志退出，等待超时不抹除仍在运行的责任。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的等待预算。
// 返回：当前在途调用已退出时nil；预算或取消返回固定上下文错误，owner保持原状态。此方法不撤权、不等待Handler，也不关闭借用来源。
func (a *RunAttempt) Wait(ctx context.Context) error {
	if a == nil || a.state == nil {
		return ErrRunAttempt
	}
	s := a.state
	if err := layoutCallContext(ctx); err != nil {
		s.observeAttempt(7)
		return err
	}
	s.mu.Lock()
	done, busy := s.done, s.busy
	prepareDone, preparing := s.prepareDone, s.preparing
	s.mu.Unlock()
	if preparing {
		select {
		case <-prepareDone:
		case <-ctx.Done():
			s.observeAttempt(7)
			return ErrLayoutContext
		}
	}
	if busy {
		select {
		case <-done:
		case <-ctx.Done():
			s.observeAttempt(7)
			return ErrLayoutContext
		}
	}
	s.observeAttemptRecovery(7)
	return nil
}

// adoptAttemptLease 业务作用：从原请求单调起点扣除完整等待及安全余量，只有旧窗口和新证据均有效时采用续租。
// 参数说明：
// - started：本owner调用前取得的单调起点，不能由业务提供。
// - redisNow：同一次完整回执的服务端毫秒时刻。
// - leaseUntil：同一回执的服务端租约截止。
// - initial：为真时建立首次窗口，为假时必须同时保留原窗口。
// - cancelled：本次完整续租回执是否携带持久取消信号。
// 返回：可用时更新窗口；已撤权、任一窗口耗尽或材料超界时永久关闭，不丢弃原持久回执。
func (s *runAttemptState) adoptAttemptLease(started time.Time, redisNow, leaseUntil int64, initial, cancelled bool) error {
	if cancelled {
		s.revokeAttempt(true)
		return ErrRunAttemptCancelled
	}
	s.mu.Lock()
	now := time.Now()
	err := error(nil)
	if s.callContext != nil && s.callContext.Err() != nil {
		// 调用取消已经撤回本地继续执行意图，即使远端随后成功也只能保留持久事实。
		s.revoked = true
	}
	if s.revoked || !initial {
		err = s.authorityErrorLocked(now)
	}
	if err == nil {
		config := s.profile.description.Config
		safety := config.RenewRTTAllowanceMillis + config.ClockDriftAllowanceMillis
		span := leaseUntil - redisNow
		usable := span - safety
		if span <= 0 || span > MaxRuntimeDurationMillis || usable <= 0 || started.IsZero() || now.Sub(started) < 0 || now.Sub(started) >= time.Duration(usable)*time.Millisecond {
			// 新证据在到达前已经耗尽时必须保持关闭，不能把接收时刻重新当作完整租期起点。
			s.expired, s.revoked = true, true
			err = ErrRunAttemptExpired
		} else {
			s.authorityStarted, s.budget = started, time.Duration(usable)*time.Millisecond
		}
	}
	s.mu.Unlock()
	if err == ErrRunAttemptExpired {
		s.observeAttempt(2)
	}
	return err
}

// remainingAttemptLocked 业务作用：仅消耗本地单调时间，避免纪元墙钟变化或巨大截止相加扩张执行窗口。
// 参数说明：
// - now：持有控制锁时取得的单调时刻。
// 返回：非负剩余预算；未建立、时间倒退或已耗尽为零，调用方必须持锁。
func (s *runAttemptState) remainingAttemptLocked(now time.Time) time.Duration {
	if s.authorityStarted.IsZero() {
		return 0
	}
	elapsed := now.Sub(s.authorityStarted)
	if elapsed < 0 || elapsed >= s.budget {
		return 0
	}
	return s.budget - elapsed
}

// authorityErrorLocked 业务作用：先永久记录过期及失权，再裁决本次业务安全点，迟到续租不能重新开放。
// 参数说明：
// - now：控制锁内的当前单调时刻。
// 返回：窗口可用时nil；移交优先保留独立原因，取消、过期、撤权或未建立分别拒绝。准备预约仍保留旧窗口供独立监督，业务checkpoint另行暂停；调用方持锁，日志只能解锁后输出。
func (s *runAttemptState) authorityErrorLocked(now time.Time) error {
	if s.fanoutTransferred {
		return ErrRunAttemptTransferred
	}
	if s.callContext != nil && s.callContext.Err() != nil {
		// 取消不终止真实命令，但业务安全点必须先关门，不能等网络或日志返回后才失权。
		s.revoked = true
	}
	if s.cancelled {
		return ErrRunAttemptCancelled
	}
	if s.expired {
		return ErrRunAttemptExpired
	}
	if s.revoked {
		return ErrRunAttemptStopped
	}
	if s.authorityStarted.IsZero() {
		return ErrRunAttemptInactive
	}
	if s.remainingAttemptLocked(now) == 0 {
		// 过期是当前owner的永久终态，后续服务端成功只交付持久事实，不恢复本地业务权限。
		s.expired, s.revoked = true, true
		return ErrRunAttemptExpired
	}
	return nil
}

// revokeAttempt 业务作用：在日志之前不可逆地撤销本地窗口，重复取消仍保持粘性而不阻塞真实调用的退出。
// 参数说明：
// - cancelled：是否同时记录持久或业务显式取消。
// 返回：无；状态锁不跨越日志I/O，不清除busy或丢弃已提交命令责任。
func (s *runAttemptState) revokeAttempt(cancelled bool) {
	s.mu.Lock()
	changed := !s.revoked || cancelled && !s.cancelled
	s.revoked = true
	s.cancelled = s.cancelled || cancelled
	s.mu.Unlock()
	if changed {
		kind := uint8(4)
		if cancelled {
			kind = 5
		}
		s.observeAttempt(kind)
	}
}

// String 业务作用：默认格式化不展开本地窗口、执行器或token材料。
// 参数说明: 无。
// 返回：固定owner类别摘要。
func (a RunAttempt) String() string {
	return "job.RunAttempt"
}

// GoString 业务作用：详细格式化仍保持attempt责任不透明。
// 参数说明: 无。
// 返回：固定类别摘要。
func (a RunAttempt) GoString() string {
	return a.String()
}

// LogValue 业务作用：结构日志不自动展开执行权材料。
// 参数说明: 无。
// 返回：固定字符串属性。
func (a RunAttempt) LogValue() slog.Value {
	return slog.StringValue(a.String())
}
