package job

import (
	"context"
	_ "embed"
	"strings"
)

//go:embed lua/retry_fanout_receipt.lua
var retryFanoutReceiptScript string

var retryReassignedFanoutReceiptScript = strings.Replace(retryFanoutReceiptScript, "-- PENDING_REASSIGNMENT", verifyPendingFanoutReassignmentScript, 1)

// Retry 业务作用：在当前完整桶与当前assignment门禁下推进到期回执或清理同一后继状态的陈旧回执坐标。
// 参数说明：
// - ctx：存活且剩余最多30秒的总预算，覆盖Source、marker复验、提交、解释及诊断真实退出。
// - request：同原私有来源与完整配置形成的回执请求，仅冻结定位，不单独授予当前发布权。
// 返回：完整正常回执事实或封闭确定拒绝；提交授权后无法确认的结局先停门留账并保护共同任务域。无自动重发、补偿、重新建消息、Handler调用或普通根完成。
func (r *FanoutReceiptRetrier) Retry(ctx context.Context, request *FanoutReceiptRetryRequest) (result *FanoutReceiptRetryResult, err error) {
	if r == nil || r.state == nil {
		return nil, ErrFanoutReceiptRetrier
	}
	s := r.state
	if request == nil || request.state == nil {
		return nil, ErrFanoutReceiptRetryRequest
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
		s.observe(nil, ErrFanoutReceiptRetryClosed)
		return nil, ErrFanoutReceiptRetryClosed
	}
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutReceiptRetryVerification
			if sent {
				err = ErrFanoutReceiptRetryUnknown
			}
		}
		if sent && err == ErrFanoutReceiptRetryUnknown {
			s.protectUnknown(ctx, intent.description)
		}
		s.observe(result, err)
	}()
	// 只读核对已有基础和运行声明，未确认来源不能借回执协调补造marker或改变运行配置。
	if err = s.profile.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		if err == ErrFanoutDeliveryVerification {
			err = ErrFanoutReceiptRetryVerification
		}
		return nil, err
	}
	script := retryFanoutReceiptScript
	if intent.description.AssignmentEpoch > 0 {
		script = retryReassignedFanoutReceiptScript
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
		return nil, ErrFanoutReceiptRetryClosed
	}
	raw, commandErr := s.profile.layout.source.client.Eval(ctx, script, keys, args...).Result()
	if commandErr != nil {
		err = ErrFanoutReceiptRetryUnknown
	} else {
		result, err = parseFanoutReceiptRetryReply(raw, intent)
	}
	completed = true
	return result, err
}
