package job

import (
	"context"
	_ "embed"
	"encoding/hex"
	"strings"
)

//go:embed lua/promote_fanout_ready.lua
var promoteFanoutReadyScript string

var promoteReassignedFanoutReadyScript = strings.Replace(promoteFanoutReadyScript, "-- PENDING_REASSIGNMENT", verifyPendingFanoutReassignmentScript, 1)

// ReopenCapacity 业务作用：在监视器判定没有可切换兼容目标或容量改派额度受限时，为当前已达容量裁决阈值的分片开启新等待窗口。
// 参数说明：
// - ctx：覆盖来源复验、提交、结果解释及诊断真实退出的总预算，剩余最多30秒。
// - request：监视器容量裁决使用的同一原Ready观察，须绑定当前分配及达到阈值的计数。
// 返回：DEFERRED及新可见时刻，或未到期、陈旧和确定拒绝；无法确认的提交保留独立重开意图并关闭处理域。
func (r *FanoutReadyPromoter) ReopenCapacity(ctx context.Context, request *FanoutReadyPromotionRequest) (*FanoutReadyPromotionResult, error) {
	if r == nil || r.state == nil {
		return nil, ErrFanoutReadyPromoter
	}
	if request == nil || request.state == nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	intent := *request.state
	d := &intent.description
	// 严格快照沿既有退避，未达阈值的接收继续原等待，只有监视器裁决才允许替换起点。
	if d.FailurePolicy == FanoutStrictSnapshot || d.ReadyWakeupCount < d.ReadyMaxWakeups {
		return nil, ErrFanoutReadyPromotionRequest
	}
	intent.reopenCapacity = true
	digest := framedJobDigest("fanout_ready_capacity_reopen", d.IntentDigest)
	d.IntentDigest = hex.EncodeToString(digest[:])
	return r.Promote(ctx, &FanoutReadyPromotionRequest{state: &intent})
}

// Promote 业务作用：在当前完整桶与当前assignment门禁下唤醒到期分片或清理同一后继状态的陈旧Ready坐标。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖Source、marker复验、提交、解释及诊断真实退出。
// - request：同原私有来源与完整配置形成的Ready请求，仅冻结定位，不单独授予当前发布权。
// 返回：完整正常唤醒事实或封闭确定拒绝；提交授权后无法确认的结局先停门留账并保护共同任务域。无自动重发、补偿、重新建消息、Handler调用或普通根完成。
func (r *FanoutReadyPromoter) Promote(ctx context.Context, request *FanoutReadyPromotionRequest) (result *FanoutReadyPromotionResult, err error) {
	if r == nil || r.state == nil {
		return nil, ErrFanoutReadyPromoter
	}
	s := r.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutReadyPromotionRequest
	}
	intent := request.state
	keys, args, err := s.packet(intent)
	if err != nil {
		return nil, err
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	s.beginControl()
	defer s.endControl()
	select {
	case s.profile.layout.source.slots <- struct{}{}:
	default:
		s.observe(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	// 取消或调用者停止等待不证明服务端和诊断已经退出，来源额度必须覆盖同次真实责任。
	defer func() {
		<-s.profile.layout.source.slots
	}()
	s.mu.Lock()
	closed := s.stopped || fanoutControlContextClosed(ctx)
	s.mu.Unlock()
	if closed {
		s.observe(nil, ErrFanoutReadyPromotionClosed)
		return nil, ErrFanoutReadyPromotionClosed
	}
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutReadyPromotionVerification
			if sent {
				err = ErrFanoutReadyPromotionUnknown
			}
		}
		if sent && err == ErrFanoutReadyPromotionUnknown {
			s.protectUnknown(ctx, intent)
		}
		s.observe(result, err)
	}()
	// 只读核对已有基础和运行声明，未确认来源不能借Ready唤醒补造marker或改变运行配置。
	if err = s.profile.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutReadyPromotionVerification
		}
		return nil, err
	}
	script := promoteFanoutReadyScript
	if intent.description.AssignmentEpoch > 0 {
		script = promoteReassignedFanoutReadyScript
	}
	script, keys, args = s.profile.fanoutMaintenancePacket(ctx, intent.description.FanoutID, keys[3], script, keys, args)
	if err = layoutCallContext(ctx); err != nil {
		completed = true
		return nil, err
	}
	s.mu.Lock()
	closed = s.stopped || fanoutControlContextClosed(ctx)
	if !closed {
		sent = true
	}
	s.mu.Unlock()
	// 发送授权与本域停止同锁串行化；后续停止只禁止新授权，不能将该实际调用改写为未发送。
	if closed {
		completed = true
		return nil, ErrFanoutReadyPromotionClosed
	}
	raw, commandErr := s.profile.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutReadyPromotionUnknown
	} else {
		result, err = parseFanoutReadyPromotionReply(raw, intent)
	}
	completed = true
	return result, err
}
