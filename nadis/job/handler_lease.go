package job

import (
	"context"
	"sync/atomic"
	"time"
)

type handlerLeaseSupervision struct {
	call      *handlerCall
	parent    context.Context
	business  context.Context
	done      chan struct{}
	failed    atomic.Bool
	cancelled atomic.Bool
}

type handlerLeaseReply struct {
	result *RunRenewResult
	err    error
}

// observeManagedRenewalReply 业务作用：在持久续租的最终日志之前发布已知取消和失败，使输出阻塞不能延迟受管业务撤权。
// 参数说明：
// - result：同一原请求的完整类型化回执，不从任意描述重建。
// - err：统一协议解释后的固定错误。
// 返回：只可关闭原owner或记录取消，不采用新预算、不释放busy或来源额度，后续真实返回仍负责完整解释。
func (s *runAttemptState) observeManagedRenewalReply(result *RunRenewResult, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		// 不确定续期没有可继续执行的证据，先撤权再进入可能阻塞的诊断输出。
		s.revoked = true
	} else if result != nil && result.description != nil && result.description.CancellationRequested {
		s.cancelled, s.revoked = true, true
	}
}

// newHandlerLeaseSupervision 业务作用：在业务进入前安装动态租约监督，续租I/O与截止观察分开保留真实退出责任。
// 参数说明：
// - call：已经取得容量及原执行窗口的唯一调用。
// - parent：原业务上下文，仅向续租传递值，不把取消当作命令已经退出。
// - business：实际业务取消及定义时限，取消后停止发出新续租。
// 返回：独立监督责任，最多一个真实续租在途；调用方必须在完成或释放容量之前等待done。
func newHandlerLeaseSupervision(call *handlerCall, parent, business context.Context) *handlerLeaseSupervision {
	s := &handlerLeaseSupervision{
		call:     call,
		parent:   parent,
		business: business,
		done:     make(chan struct{}),
	}
	go s.run()
	return s
}

// run 业务作用：以原单调截止监督串行续租，阻塞的RPC和日志不能延迟本地撤权或取消业务。
// 参数说明: 无。
// 返回：业务不再需要续租且真实在途命令退出后结束；异常展开同样先保护并等待在途，不丢失未知责任。
func (s *handlerLeaseSupervision) run() {
	defer close(s.done)
	var pending <-chan handlerLeaseReply
	var cancel context.CancelFunc
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			protected := s.protect()
			if cancel != nil {
				cancel()
			}
			if pending != nil {
				<-pending
			}
			if protected {
				s.call.executor.observeHandlerFailure(4)
			}
		}
	}()
	interval := time.Duration(s.call.executor.catalog.profile.description.Config.LeaseRenewMillis) * time.Millisecond
	next := time.Now().Add(interval)
	stopping := false
	businessDone := s.business.Done()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		transferred, _, _ := s.call.fanoutTransfer()
		if transferred {
			// 持久准备已经接管完成路径，停止普通续租而不把有意移交归为权威故障。
			stopping = true
		}
		if pending != nil && !s.failed.Load() && !s.cancelled.Load() {
			owner := s.call.owner.state
			owner.mu.Lock()
			cancelled := owner.cancelled
			owner.mu.Unlock()
			if cancelled {
				// 原owner在完整取消证据后先发布粘性状态，日志尚未退出也应先撤回业务意图。
				s.cancelled.Store(true)
				s.call.cancel(ErrRunAttemptCancelled)
				stopping = true
			}
		}
		if err := s.call.renewingAuthorityError(s.cancelled.Load()); err != nil && !s.failed.Load() && !transferred {
			// 旧窗口耗尽或节点失权先永久撤权，再取消命令及记录事件；迟到续租不能复活业务。
			protected := s.protect()
			if cancel != nil {
				cancel()
			}
			stopping = true
			if protected {
				s.call.executor.observeHandlerFailure(5)
			}
		}
		if stopping && pending == nil {
			completed = true
			return
		}
		delay := time.Duration(1<<63 - 1)
		if !s.failed.Load() && !transferred {
			node, lease := s.call.currentAuthorityDeadlines()
			// 控制状态可在RPC或其日志期间改变，有界复验不等待另一份新租约到达，更不延长原截止。
			delay = min(time.Until(node), time.Until(lease), interval, 100*time.Millisecond)
		}
		if !stopping && pending == nil {
			delay = min(delay, time.Until(next))
		}
		timer.Reset(max(delay, time.Nanosecond))
		select {
		case <-businessDone:
			// 业务取消只停止新的续租；已经取得发送许可的命令继续持有责任，不能与Finish并发。
			stopping, businessDone = true, nil
		case reply := <-pending:
			pending = nil
			cancel()
			cancel = nil
			if reply.err == ErrRunAttemptPreparing {
				// 发送前遇到准备预约没有副作用，保留旧截止并等待预约完成，不把暂停视为续租失败。
				next = time.Now().Add(interval)
			} else if reply.err == ErrRunAttemptTransferred {
				stopping = true
			} else if reply.err != nil {
				if reply.err == ErrRunAttemptCancelled && reply.result != nil && reply.result.description != nil && reply.result.description.CancellationRequested && !s.failed.Load() {
					// 持久取消只允许在仍有效的旧窗口内收口，不采用取消回执扩大已经撤回的业务权威。
					s.cancelled.Store(true)
					s.call.cancel(ErrRunAttemptCancelled)
				} else {
					if s.protect() {
						s.call.executor.observeHandlerFailure(4)
					}
				}
				stopping = true
			} else {
				// 完整续租及日志真实返回后才计划下一次，不补发积压的计时刻度。
				next = time.Now().Add(interval)
			}
		case <-timer.C:
			if stopping || pending != nil || time.Now().Before(next) {
				continue
			}
			if s.business.Err() != nil || s.call.renewingAuthorityError(false) != nil {
				continue
			}
			owner := s.call.owner.state
			owner.mu.Lock()
			preparing := owner.preparing
			owner.mu.Unlock()
			if preparing {
				next = time.Now().Add(interval)
				continue
			}
			rpc, stop := s.call.rpcContext(context.WithoutCancel(s.parent))
			cancel = stop
			result := make(chan handlerLeaseReply, 1)
			pending = result
			go renewManagedHandler(s.call.owner, rpc, result)
		}
	}
}

// protect 业务作用：在任何日志或等待之前关闭业务与新领取，保留仍在执行的回调、续租及外部事实。
// 参数说明: 无。
// 返回：普通权威被保护为真；已经移交时为假，迟到监督观察不能把有意移交改成普通失权。重复调用幂等，不提前归还容量或清除未知责任。
func (s *handlerLeaseSupervision) protect() bool {
	owner := s.call.owner.state
	owner.mu.Lock()
	// 完成路径的归属与撤权共用原owner锁，监督者先前读取的普通窗口不能覆盖已经发布的移交。
	if owner.fanoutTransferred {
		owner.mu.Unlock()
		return false
	}
	s.failed.Store(true)
	owner.revoked = true
	owner.mu.Unlock()
	executor := s.call.executor
	executor.mu.Lock()
	executor.admission.close()
	executor.stopped = true
	executor.mu.Unlock()
	s.call.cancel(ErrHandlerAuthority)
	return true
}

// renewManagedHandler 业务作用：隔离单个真实续租调用并在所有defer和日志返回后交付完成证据。
// 参数说明：
// - owner：原领取及载荷核对形成的唯一attempt。
// - ctx：不超过旧窗口、节点及30秒的发送预算。
// - done：唯一有界完成通道，接收方保留到本函数真实退出。
// 返回：无；panic或Goexit通过固定失败通知监督者，不读取异常正文、不重发命令。
func renewManagedHandler(owner *RunAttempt, ctx context.Context, done chan<- handlerLeaseReply) {
	reply := handlerLeaseReply{err: ErrRunAttemptStopped}
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			reply = handlerLeaseReply{err: ErrRunAttemptStopped}
		}
		done <- reply
	}()
	reply.result, reply.err = owner.Renew(ctx)
	completed = true
}

// currentAuthorityDeadlines 业务作用：仅从原私有已确认窗口读取动态截止，不使用可修改描述或接收时刻重建预算。
// 参数说明: 无。
// 返回：初始模式保持原截止，续租模式读取原节点与attempt的保守单调截止；未建立attempt时租约截止为零。
func (c *handlerCall) currentAuthorityDeadlines() (node, lease time.Time) {
	if !c.executor.renewing {
		return c.nodeDeadline, c.leaseDeadline
	}
	r := c.executor.catalog.registry
	r.mu.Lock()
	node = r.authorityStarted.Add(r.authorityBudget)
	r.mu.Unlock()
	if c.owner != nil {
		s := c.owner.state
		s.mu.Lock()
		if !s.authorityStarted.IsZero() {
			lease = s.authorityStarted.Add(s.budget)
		}
		s.mu.Unlock()
	}
	return node, lease
}

// renewingAuthorityError 业务作用：复验动态节点与旧attempt窗口，持久取消仅容许已停业务在旧窗口内完成。
// 参数说明：
// - allowCancellation：仅监督者获得完整持久取消回执后为真，不重新开放业务checkpoint。
// 返回：原窗口仍可用于当前步骤为nil；过期、失权或证据不足固定拒绝，调用方在锁外输出日志。
func (c *handlerCall) renewingAuthorityError(allowCancellation bool) error {
	r := c.executor.catalog.registry
	r.mu.Lock()
	// 已确认旧窗口可覆盖正在执行的心跳；未决命令真实返回后仍未确认时，不能再借旧证据继续运行。
	valid := r.checkLivenessLocked(time.Now()) == nil && !r.registrationUncertain && (r.pendingHeartbeat == nil || r.active)
	r.mu.Unlock()
	if !valid {
		return ErrHandlerAuthority
	}
	if c.owner == nil {
		return ErrHandlerAuthority
	}
	s := c.owner.state
	s.mu.Lock()
	err := s.authorityErrorLocked(time.Now())
	if allowCancellation && err == ErrRunAttemptCancelled && !s.expired && s.remainingAttemptLocked(time.Now()) > 0 {
		err = nil
	}
	s.mu.Unlock()
	if err != nil {
		return ErrHandlerAuthority
	}
	return nil
}

// joinRenewal 业务作用：在完成提交或释放本地容量之前等待监督者和已发送续租的真实退出。
// 参数说明: 无。
// 返回：全部续租I/O、defer及日志已结束；无监督者时无操作，不把等待预算当作资源已退出。
func (c *handlerCall) joinRenewal() {
	if c.supervision != nil {
		<-c.supervision.done
	}
}
