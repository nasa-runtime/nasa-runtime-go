package job

import (
	"context"
	_ "embed"
	"strconv"
	"time"
)

//go:embed lua/read_fanout_execution.lua
var readFanoutExecutionGuard string

var readFanoutExecutionScript = startFanoutShardPrefix + "\n" + readFanoutExecutionGuard + "\n" + acceptFanoutShardScript + "\nend\nreturn currentClaim()\n"
var readReassignedFanoutExecutionScript = startFanoutShardPrefix + "\n" + readFanoutExecutionGuard + "\n" + claimReassignedFanoutScript + "\nend\nreturn currentClaim()\n"

// LoadExecution 业务作用：在原Fanout持权窗口内只读复验当前根、目标与分片，再冻结与原owner绑定的业务上下文。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的原总调用，读取还受原owner单调截止约束。
// 返回：完整门禁、载荷解释、日志及最终窗口复验通过后才交付Execution；已受理读取失败永久关闭业务与后续本地完成权，不创建持久未决或调用Handler。重复成功只交付原缓存，不延长窗口或重新解释远端材料。
func (a *FanoutAttempt) LoadExecution(ctx context.Context) (execution *Execution, err error) {
	if a == nil || a.state == nil {
		return nil, ErrFanoutAttempt
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	a = &FanoutAttempt{state: a.state}
	s := a.state
	s.mu.Lock()
	err = s.fanoutAuthorityErrorLocked(time.Now())
	// 缓存不能越过真实读取或日志责任，同一owner的控制调用保持串行。
	if err == nil && s.busy {
		err = ErrFanoutAttemptBusy
	}
	if err == nil && s.execution != nil {
		loaded := s.execution
		s.mu.Unlock()
		return &Execution{state: loaded}, nil
	}
	if err != nil {
		s.mu.Unlock()
		protectFanoutHandlerUnsettled(ctx, false)
		if err == ErrFanoutAttemptBusy {
			s.observeFanoutAttempt(2)
		} else {
			s.observeFanoutExecution(err)
		}
		return nil, err
	}
	s.beginFanoutCallLocked(ctx)
	deadline := s.authorityStarted.Add(s.budget)
	s.mu.Unlock()
	held := false
	// 取消、超时或日志堵塞不等于真实退出，来源和owner责任只能在全部defer之后归还。
	defer func() {
		if held {
			<-s.profile.layout.source.slots
		}
		s.endFanoutCall()
	}()
	rpc, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			execution, err = nil, ErrExecutionRead
		}
		if err != nil {
			s.mu.Lock()
			local := s.fanoutAuthorityErrorLocked(time.Now())
			// 部分读取、异常或迟到回复均不能留下可用owner；先关门再允许诊断阻塞。
			s.revoked, s.completionBlocked = true, true
			if err == ErrFanoutAttemptExpired {
				s.expired = true
			}
			s.mu.Unlock()
			protectFanoutHandlerUnsettled(ctx, false)
			if local == ErrFanoutAttemptExpired || local == ErrFanoutAttemptCancelled {
				err = local
			}
			s.observeFanoutExecution(err)
		}
	}()
	select {
	case s.profile.layout.source.slots <- struct{}{}:
		held = true
	default:
		completed = true
		return nil, ErrSourceBusy
	}
	s.observeFanoutAttemptRecovery(2)
	loaded, readErr := s.readFanoutExecution(rpc)
	err = readErr
	if err == nil {
		err = a.checkFanoutAfterCall(ctx)
	}
	if err == nil {
		s.observeFanoutExecution(nil)
		err = a.checkFanoutAfterCall(ctx)
	}
	if err == nil {
		s.mu.Lock()
		err = s.fanoutAuthorityErrorLocked(time.Now())
		if err == nil {
			// 缓存只发布完整且仍持权的同次材料；后续读取不能将变化的正文重新绑定到旧执行。
			s.execution = loaded
		}
		s.mu.Unlock()
	}
	if err == nil {
		execution = &Execution{state: loaded}
	}
	completed = true
	return execution, err
}

// readFanoutExecution 业务作用：在同次来源责任内刷新全部权威并以只读原子门禁绑定载荷，旧Start回执不能替代当前事实。
// 参数说明：
// - ctx：同时受原调用和原owner截止约束的派生预算，调用方已持有Source。
// 返回：原owner与当前全部材料一致时的私有冻结执行；任何拒绝或异常无部分上下文，不ACK、不补建、不续租。
func (s *fanoutAttemptState) readFanoutExecution(ctx context.Context) (*executionState, error) {
	p := s.profile
	r := s.request.accept
	plan, err := p.fanoutSnapshotPlan(&ExecutorDeclaration{state: r.notification.receiver}, r.description.WireCodec)
	if err != nil {
		return nil, ErrExecutionContract
	}
	started := time.Now()
	deadline, _ := ctx.Deadline()
	budget := deadline.Sub(started).Milliseconds()
	if err := p.readFanoutDeliveryMarkers(ctx); err != nil {
		return nil, err
	}
	proof, err := p.readFanoutDeliveryRootProof(ctx, r, true)
	if err != nil || proof == nil || !sameFanoutClaim(s.native, proof.native) {
		return nil, ErrFanoutAcceptRootVerification
	}
	root, err := p.verifyFanoutAcceptOrdinary(ctx, r, proof)
	if err != nil {
		return nil, err
	}
	target, err := p.verifyFanoutAcceptTarget(ctx, r, plan)
	if err != nil {
		return nil, err
	}
	material, err := p.readFanoutCurrentMaterial(ctx, r, plan, true, proof.native)
	if err != nil {
		return nil, err
	}
	if err := p.bindFanoutAcceptRootMaterial(r, proof, material); err != nil {
		return nil, err
	}
	d := material.record.description
	s.mu.Lock()
	attempt, token, leaseUntil, startedAt := s.attempt, s.token, s.leaseUntil, s.startedAt
	err = s.fanoutAuthorityErrorLocked(time.Now())
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if d.State != StateRunning || d.Attempt != attempt || d.AttemptToken != strconv.FormatInt(token, 10) || token <= 0 ||
		d.Owner != r.description.Notification.Receiver.Identity.ExecutorID || d.LeaseUntil != leaseUntil || material.startedAt != startedAt {
		return nil, ErrExecutionStaleOwner
	}
	keys, args, err := p.fanoutCurrentPacket(r, proof, root, target, material, budget, s.request, fanoutLoadClaim)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	script := readFanoutExecutionScript
	if r.description.Notification.AssignmentEpoch > 0 {
		script = readReassignedFanoutExecutionScript
	}
	script, keys, args = nativeClaimPacket(script, keys, args, proof.native)
	raw, err := p.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if ctx.Err() != nil {
		return nil, ErrLayoutContext
	}
	if err != nil {
		return nil, ErrExecutionRead
	}
	result, err := parseFanoutStartReply(raw, s.request, material, root, target, budget)
	if err != nil {
		return nil, fanoutExecutionReplyError(result, err)
	}
	v := result.description
	if v.Code != "ADOPTED" || v.Attempt != attempt || v.AttemptToken != token || v.LeaseUntil != leaseUntil || v.StartedAt != startedAt {
		return nil, ErrExecutionRecord
	}
	// 最终脚本已经逐字节复验同次material；只冻结数据，不采用其新观察截止或重置原单调窗口。
	return s.freezeFanoutExecution(material.record, token)
}
