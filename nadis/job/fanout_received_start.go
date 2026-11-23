package job

import "strconv"

// NewReceivedStartRequest 业务作用：从已接收通知的同源观察冻结领取定位，使后续通知不依赖宿主仍保存首次待接收请求。
// 参数说明：
// - notification：本catalog精确原声明、私有来源及完整配置形成的定向通知。
// - observed：同私有Keyspace的RECEIVED投影，保留原消息、目标及接收重发和执行RETRY历史；调用期间不得并发替换wrapper。
// 返回：独立意图的原九键二十三参数Start请求，嵌套接收描述只提供关联定位，不证明曾有首次接收请求。状态、身份或预算不成立拒绝；不借用Source、登记、确认消息、交付可用于接收的请求、启动业务或重开准入，当前完整权威仍须沿实际Start复验。
func (c *FanoutHandlerCatalog) NewReceivedStartRequest(notification *FanoutNotification, observed *FanoutShardRecord) (*FanoutStartRequest, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	c = &FanoutHandlerCatalog{
		state: c.state,
	}
	if notification == nil || notification.state == nil || observed == nil || observed.description == nil {
		return nil, ErrFanoutStartRequest
	}
	if _, err := c.bindNotification(notification.state); err != nil {
		return nil, err
	}
	n, o := notification.state, observed.description
	reassigned := o.AssignmentEpoch > 0
	// 首次交接与同代次业务重试都必须先退出执行权，接收观察中的旧 token 只能绑定后续领取的递增基线。
	if o.State != StateReceived || (!reassigned && o.AssignmentCount != 1) || o.ReceiptRetryCount < 0 ||
		o.ReadyWakeupCount < 0 || o.Owner != "" || o.LeaseUntil != 0 || o.StartVisibleAt <= 0 ||
		o.Attempt < 0 || o.Attempt >= n.receiver.definition.description.MaxAttempts {
		return nil, ErrFanoutStartRequest
	}
	if reassigned && (o.ReceiptRetryCount != 0 || o.ReadyWakeupCount != 0 || int64(o.AssignmentCount)-1 > o.AssignmentEpoch) {
		return nil, ErrFanoutStartRequest
	}
	if o.AttemptToken == "" {
		if o.Attempt > 0 && !reassigned {
			return nil, ErrFanoutStartRequest
		}
	} else {
		token, err := runRecordInteger(o.AttemptToken)
		if o.Attempt == 0 || err != nil || token <= 0 || strconv.FormatInt(token, 10) != o.AttemptToken {
			return nil, ErrFanoutStartRequest
		}
	}
	reference, err := c.state.profile.freezeFanoutAcceptReference(notification, observed, "fanout_received_start_reference")
	if err != nil {
		return nil, ErrFanoutStartRequest
	}
	return c.state.profile.freezeFanoutStartRequest(reference.state, true)
}
