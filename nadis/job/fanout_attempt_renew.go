package job

import (
	"context"
	"errors"
	"time"
)

var ErrFanoutAttemptRenewalAuthority = errors.New("nadis/job: fanout renewed local authority unavailable")

type fanoutRenewal struct {
	owner   *fanoutAttemptState
	started time.Time
	budget  time.Duration
	err     error
	ready   bool
}

// Renew 业务作用：为原RUNNING责任显式续租，持久成功与本地新窗口分别确认，旧窗口失效后永不恢复。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原调用；实际网络预算同时受原单调窗口限制。
// 返回：完整持久事实及Raw或本地错误，可同时存在成功事实与本地拒绝；只有当前根、目标和全部日志退出后旧窗口仍有效才发布新窗口。不自动执行Handler或重新加载缓存正文；除完整协作取消外，失败同时关闭后续本地完成权。
func (a *FanoutAttempt) Renew(ctx context.Context) (result *FanoutRenewResult, err error) {
	if a == nil || a.state == nil {
		return nil, ErrFanoutAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s := a.state
	s.mu.Lock()
	err = s.fanoutAuthorityErrorLocked(time.Now())
	if err == nil && s.busy {
		err = ErrFanoutAttemptBusy
	}
	if err != nil {
		s.mu.Unlock()
		if err == ErrFanoutAttemptBusy {
			s.observeFanoutAttempt(2)
		}
		return nil, err
	}
	started := s.beginFanoutCallLocked(ctx)
	s.renewing = true
	deadline := s.authorityStarted.Add(s.budget)
	attempt, token := s.attempt, s.token
	s.mu.Unlock()
	defer s.endFanoutCall()
	rpc, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	observer := &fanoutRenewal{
		owner:   s,
		started: started,
	}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			observer.protect(nil, ErrFanoutAttemptRenewalAuthority)
			s.observeFanoutAttempt(5)
			err = ErrFanoutAttemptStopped
		}
	}()
	request, requestErr := s.fanoutOwnerRenewRequest(attempt, token)
	if requestErr != nil {
		observer.protect(nil, requestErr)
		err = requestErr
	} else {
		catalog := &FanoutHandlerCatalog{
			state: s.catalog,
		}
		result, err = catalog.renewFanout(rpc, request, observer)
	}
	if err == nil {
		err = observer.localError()
	}
	if err == nil {
		// 确认事件可能阻塞；此时业务仍仅能使用旧窗口，新窗口必须等日志真正返回后再发布。
		s.observeFanoutAttempt(7)
		err = observer.publish(result)
	}
	if err != nil {
		observer.protect(result, err)
		s.observeFanoutRenewalFailure()
	}
	completed = true
	return result, err
}

// fanoutOwnerRenewRequest 业务作用：只沿原私有领取链及已确认token形成续租请求，不伪造持久观察或另一种owner。
// 参数说明：
// - attempt：原owner锁内捕获的已确认执行次数。
// - token：原owner锁内捕获的已确认fencing token。
// 返回：与公开纯构造共用坐标和摘要规则的请求；原声明绑定异常拒绝，无Redis或业务正文读取。
func (s *fanoutAttemptState) fanoutOwnerRenewRequest(attempt int32, token int64) (*FanoutRenewRequest, error) {
	a := s.request.accept
	n := a.description.Notification
	r := n.Receiver
	catalog := &FanoutHandlerCatalog{
		state: s.catalog,
	}
	if _, err := catalog.bindNotification(a.notification); err != nil || attempt <= 0 || token <= 0 {
		return nil, ErrFanoutRenewRequest
	}
	request, err := freezeFanoutRenewRequest(a.notification.receiver, FanoutRenewRequestDescription{
		Qualifier:          r.Qualifier,
		Namespace:          r.Namespace,
		Bucket:             n.Bucket,
		ProtocolVersion:    s.profile.layout.description.ProtocolVersion,
		FanoutID:           n.FanoutID,
		RootRunID:          a.description.RootRunID,
		SnapshotID:         a.description.SnapshotID,
		Seq:                n.Seq,
		ShardTotal:         a.description.ShardTotal,
		ExecutionKey:       n.ExecutionKey,
		TargetNodeIdentity: r.Identity.NodeIdentity,
		TargetStartupID:    r.Identity.StartupID,
		AssignmentEpoch:    n.AssignmentEpoch,
		AssignmentCount:    a.description.AssignmentCount,
		WorkerName:         r.WorkerName,
		ContractRevision:   r.ContractRevision,
		SchemaID:           r.SchemaID,
		WireCodec:          a.description.WireCodec,
		Attempt:            attempt,
		AttemptToken:       token,
		Owner:              r.Identity.ExecutorID,
	})
	if err == nil {
		request.state.native = s.native
	}
	return request, err
}

// protect 业务作用：在任何Raw诊断之前不可逆地应用取消、失败及旧窗口耗尽，本方法只发布内存保护。
// 参数说明：
// - result：已知完整持久事实，可为空；取消信号不依赖后续根或目标读取。
// - failure：Raw失败或附加只读权威失败；nil仍复验旧窗口和原caller。
// 返回：当前本地错误；nil observer保持Raw语义，无日志、网络、账目清除或窗口扩张。
func (o *fanoutRenewal) protect(result *FanoutRenewResult, failure error) error {
	if o == nil {
		return nil
	}
	s := o.owner
	s.mu.Lock()
	if result != nil && result.description.CancellationRequested {
		s.cancelled, s.revoked = true, true
	}
	local := s.fanoutAuthorityErrorLocked(time.Now())
	if failure != nil {
		// 完整持久取消只关闭业务权，仍活的原预算可以收口；其它失败不能借取消原因重新取得完成权。
		s.revoked = true
		if failure != ErrFanoutAttemptCancelled || result == nil || !result.description.CancellationRequested {
			s.completionBlocked = true
		}
		if local == nil {
			local = ErrFanoutAttemptStopped
		}
	}
	callContext := s.callContext
	s.mu.Unlock()
	observeFanoutHandlerRenewal(callContext, result, local)
	if local != nil && o.err == nil {
		o.err = local
	}
	return local
}

// refresh 业务作用：在已确认持久事实后、同Source责任内读取新窗口必需的当前根与目标，失败只关闭本地采用。
// 参数说明：
// - ctx：原整体调用裁剪到旧窗口的期限，不重新取得预算。
// - result：原完整续租事实；确定取消或失败跳过附加读取。
// - rawErr：原持久调用错误，不能被附加只读路径覆盖。
// 返回：无；保存有界新预算或永久本地失败，异常退出也先保护，不制造持久Unknown。
func (o *fanoutRenewal) refresh(ctx context.Context, result *FanoutRenewResult, rawErr error) {
	if o.protect(result, rawErr) != nil || result == nil {
		return
	}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			o.failAuthority()
		}
	}()
	budget, err := o.readAuthority(ctx, result)
	if err != nil {
		o.failAuthority()
	} else {
		o.budget, o.ready = budget, true
		o.localError()
	}
	completed = true
}

// failAuthority 业务作用：只读证据失败时先保留已有取消、过期或显式撤权原因，再永久关闭本地采用。
// 参数说明: 无。
// 返回：无；不改变原Raw事实或未决账，不输出可能阻塞的诊断。
func (o *fanoutRenewal) failAuthority() {
	s := o.owner
	s.mu.Lock()
	o.err = s.fanoutAuthorityErrorLocked(time.Now())
	if o.err == nil {
		o.err = ErrFanoutAttemptRenewalAuthority
	}
	s.revoked, s.completionBlocked = true, true
	callContext := s.callContext
	s.mu.Unlock()
	observeFanoutHandlerRenewal(callContext, nil, o.err)
}

// readAuthority 业务作用：把当前普通根等待和唯一存活目标截止与已确认租约相交，已有排干目标不能被另一Startup替代。
// 参数说明：
// - ctx：同次已持Source的有界实际调用。
// - result：先前同次已确认的续租服务器时刻及截止。
// 返回：从原调用单调起点计算的完整保守跨度；根、目标、时钟或期限证据不成立拒绝，不加载参数或改变持久事实。
func (o *fanoutRenewal) readAuthority(ctx context.Context, result *FanoutRenewResult) (time.Duration, error) {
	s := o.owner
	p, r := s.profile, s.request.accept
	proof, err := p.readFanoutDeliveryRootProof(ctx, r, true)
	if err != nil || proof == nil || !sameFanoutClaim(s.native, proof.native) {
		return 0, ErrFanoutAttemptRenewalAuthority
	}
	root, err := p.verifyFanoutAcceptOrdinary(ctx, r, proof)
	if err != nil {
		return 0, err
	}
	plan, err := p.fanoutSnapshotPlan(&ExecutorDeclaration{
		state: r.notification.receiver,
	}, r.description.WireCodec)
	if err != nil {
		return 0, err
	}
	target, err := p.verifyFanoutCurrentTarget(ctx, r, plan, true)
	if err != nil {
		return 0, err
	}
	d := result.description
	config := p.description.Config
	deadline, _ := ctx.Deadline()
	whole := deadline.Sub(o.started).Milliseconds()
	rootNow, targetNow := root.description.Root.RedisNow, target.description.RedisNow
	drift := config.ClockDriftAllowanceMillis
	if whole <= 0 || rootNow < d.RedisNow-drift || rootNow-d.RedisNow > whole+drift ||
		targetNow < d.RedisNow-drift || targetNow-d.RedisNow > whole+drift {
		return 0, ErrFanoutAttemptRenewalAuthority
	}
	span := min(d.LeaseUntil, root.description.Root.WaitDeadlineAt, target.description.ValidUntil) - d.RedisNow
	usable := span - config.RenewRTTAllowanceMillis - drift
	if span <= 0 || span > MaxRuntimeDurationMillis || usable <= 0 {
		return 0, ErrFanoutAttemptRenewalAuthority
	}
	return time.Duration(usable) * time.Millisecond, nil
}

// localError 业务作用：在日志交付前后复验旧窗口与本次新跨度，阻塞确认不能创造额外执行时间。
// 参数说明: 无。
// 返回：仍具备旧权威及完整新证据时nil；任一期限耗尽永久Expired，其他只读失败保持固定本地错误。
func (o *fanoutRenewal) localError() error {
	s := o.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fanoutAuthorityErrorLocked(time.Now()); err != nil {
		if err == ErrFanoutAttemptStopped && o.err == ErrFanoutAttemptRenewalAuthority &&
			(s.callContext == nil || s.callContext.Err() == nil) {
			return o.err
		}
		return err
	}
	if o.err != nil || !o.ready {
		s.revoked, s.completionBlocked = true, true
		return ErrFanoutAttemptRenewalAuthority
	}
	elapsed := time.Since(o.started)
	if elapsed < 0 || elapsed >= o.budget {
		s.expired, s.revoked, s.completionBlocked = true, true, true
		return ErrFanoutAttemptExpired
	}
	return nil
}

// publish 业务作用：全部Raw及本地确认日志退出后，原子复验旧权威并发布同owner的新单调预算。
// 参数说明：
// - result：同次完整持久续租事实，不改变原startedAt、attempt和token。
// 返回：成功后缓存Execution共享新窗口；取消、撤权、旧窗或新跨度耗尽拒绝，晚到事实不能复活owner。
func (o *fanoutRenewal) publish(result *FanoutRenewResult) error {
	s := o.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if err := s.fanoutAuthorityErrorLocked(now); err != nil {
		return err
	}
	if !o.ready || o.err != nil || result == nil {
		s.revoked, s.completionBlocked = true, true
		return ErrFanoutAttemptRenewalAuthority
	}
	if elapsed := now.Sub(o.started); elapsed < 0 || elapsed >= o.budget {
		s.expired, s.revoked, s.completionBlocked = true, true, true
		return ErrFanoutAttemptExpired
	}
	// 原窗口在同一锁内仍活才允许采用新事实，防止Checkpoint观察过期后被迟到回执重新开放。
	s.authorityStarted, s.budget = o.started, o.budget
	s.leaseUntil = result.description.LeaseUntil
	return nil
}

// observeFanoutRenewalFailure 业务作用：状态已经保护后交付有限本地终态，避免Raw日志前保护吞掉应报告的事件。
// 参数说明: 无。
// 返回：无；锁外输出，抑制不清除取消、过期或撤权。
func (s *fanoutAttemptState) observeFanoutRenewalFailure() {
	s.mu.Lock()
	err := s.fanoutAuthorityErrorLocked(time.Now())
	s.mu.Unlock()
	kind := uint8(3)
	if err == ErrFanoutAttemptExpired {
		kind = 1
	} else if err == ErrFanoutAttemptCancelled {
		kind = 4
	}
	s.observeFanoutAttempt(kind)
}
