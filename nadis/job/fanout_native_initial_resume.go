package job

import (
	"context"
	_ "embed"
	"strconv"
	"strings"
	"time"
)

//go:embed lua/write_native_fanout_initial_delivery.lua
var writeNativeFanoutInitialDeliveryTail string

var writeNativeFanoutInitialDeliveryScript = strings.Replace(
	strings.Replace(readNativeFanoutInitialDeliveryScript, "local writing = false", "local writing = true", 1),
	"-- NATIVE_INITIAL_DELIVERY_WRITE", writeNativeFanoutInitialDeliveryTail, 1,
)

// ResumeNativeFanoutInitialDelivery 业务作用：沿原生根的冻结成员和原等待期限接续一次有界首投。
// 参数说明：
// - ctx：覆盖两槽观察、等待复验和一次同桶写入的原期限，剩余最多30秒。
// - root：本布局仍开放的原生根及当前未投游标。
// 返回：已发布批次和实际消息 ID。普通槽仍需交接等待时返回 ErrFanoutInitialDeliveryHandoff；过期或游标变化时拒绝；部分写入或未知时保留原责任。
func (p *RuntimeProfile) ResumeNativeFanoutInitialDelivery(ctx context.Context, root *FanoutRootRecord) (result *FanoutDeliveryResultDescription, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	if err := s.checkNativeFanoutInitialDeliveryRoot(root); err != nil {
		return nil, err
	}
	v := *root.description
	if v.DeliveryCursor == v.ShardTotal {
		return nil, ErrFanoutInitialDeliveryInput
	}
	if err := layoutCallContext(ctx); err != nil {
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutDeliveryVerification
	}
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutInitialDeliveryRead
			if sent {
				err = ErrFanoutDeliveryUnknown
			}
		}
		if err == ErrFanoutDeliveryUnknown || err == ErrFanoutInitialDeliveryUnsettled {
			// 原批可能已经建立全部或部分收件，保护受管入口以免另起一批覆盖当前责任。
			protectFanoutHandlerUnsettled(ctx, true)
			protectOrdinaryUnknown(ctx, err)
		}
	}()
	result, err = s.resumeNativeFanoutInitialDelivery(ctx, v, &sent)
	completed = true
	return result, err
}

// resumeNativeFanoutInitialDelivery 业务作用：以两槽现存的提交与等待证据只发布下一原生批次。
// 参数说明：
// - ctx：已占用来源额度的原期限。
// - root：调用方提交的原根观察。
// - sent：写入提交边界，用于异常退出时保留未决责任。
// 返回：完整回执或明确错误；已送达服务器而回复未知时不在同次调用重放。
func (s *runtimeProfileState) resumeNativeFanoutInitialDelivery(ctx context.Context, root FanoutRootRecordDescription,
	sent *bool,
) (*FanoutDeliveryResultDescription, error) {
	observation, err := s.readNativeFanoutInitialDeliveryWindow(ctx, root)
	if err != nil {
		return nil, err
	}
	if observation == nil {
		return nil, ErrFanoutInitialDeliveryStale
	}
	k := &Keyspace{state: s.layout.keyspace}
	d := observation.description
	keys := observation.keys
	for _, target := range d.Targets {
		channel, err := k.FanoutNotifyChannel(d.Bucket, target.TargetNodeIdentity)
		if err != nil {
			return nil, ErrFanoutInitialDeliveryInput
		}
		keys = append(keys, channel)
	}
	publish, err := s.layout.description.PubSubMode.PublishCommand()
	if err != nil {
		return nil, ErrFanoutInitialDeliveryInput
	}
	cfg := s.description.Config
	started := time.Now()
	deadline, _ := ctx.Deadline()
	budget := deadline.Sub(started).Milliseconds()
	if budget <= 0 || layoutCallContext(ctx) != nil {
		return nil, ErrLayoutContext
	}
	// 键和实际区间派生后复验普通槽，只允许继续原等待截止内仍开放的同一个尝试。
	proof := d
	if err := s.readNativeFanoutInitialWait(ctx, k, root, &proof, observation.origin, observation.started); err != nil {
		return nil, err
	}
	if proof.OrdinaryObservedAt < d.OrdinaryObservedAt || proof.WaitDeadlineAt != d.WaitDeadlineAt {
		return nil, ErrFanoutInitialDeliveryStale
	}
	margin := cfg.RenewRTTAllowanceMillis + cfg.ClockDriftAllowanceMillis
	usable := d.WaitDeadlineAt - proof.OrdinaryObservedAt - margin
	if usable <= 0 {
		return nil, ErrFanoutInitialDeliveryStale
	}
	args := append(observation.arguments, strconv.FormatInt(proof.OrdinaryObservedAt, 10), strconv.FormatInt(budget, 10),
		strconv.FormatInt(d.WaitDeadlineAt, 10), strconv.FormatInt(margin, 10), strconv.FormatInt(d.BucketObservedAt, 10),
		strconv.FormatInt(d.CommittedAt, 10), d.CommitEventID, publish, observation.origin)
	windowDeadline := started.Add(time.Duration(usable) * time.Millisecond)
	rpc, cancel := context.WithDeadline(ctx, windowDeadline)
	defer cancel()
	if err := layoutCallContext(rpc); err != nil {
		// 复验耗尽原等待窗口后不得再发首投；父轮次仍存活时由普通到期控制处理原尝试。
		if ctx.Err() == nil && !time.Now().Before(windowDeadline) {
			return nil, ErrFanoutInitialDeliveryStale
		}
		return nil, err
	}
	if fanoutControlContextClosed(ctx) {
		return nil, ErrFanoutDeliveryVerification
	}
	// 同桶先重新确认原游标、提交、持久前缀和未发分片；通过后才建立首投收件与通知。
	*sent = true
	raw, err := s.layout.source.client.Eval(rpc, writeNativeFanoutInitialDeliveryScript, keys, args...).Result()
	if err != nil {
		return nil, ErrFanoutDeliveryUnknown
	}
	return parseNativeFanoutInitialDeliveryReceipt(raw, d, proof.OrdinaryObservedAt, budget, root.ReceiptTimeoutMillis, margin, cfg.ClockDriftAllowanceMillis)
}

// parseNativeFanoutInitialDeliveryReceipt 业务作用：确认原生批次确实发布当前连续范围的各个消息。
// 参数说明：
// - raw：实际原桶发布动作的一次回复。
// - window：该批次之前已确认的同一范围和提交坐标。
// - proofAt：普通槽最新等待证据的 Redis 时刻。
// - budget：确认普通槽至写入的实际毫秒期限。
// - timeout：原根持久声明的回执毫秒数。
// - margin：原等待截止需保留的时钟和往返余量。
// - drift：两槽允许的毫秒时钟漂移。
// 返回：范围和回执完全相符时交付正式结果；无法确认的回复始终保留为未知。
func parseNativeFanoutInitialDeliveryReceipt(raw any, window FanoutInitialDeliveryWindowDescription, proofAt, budget, timeout, margin, drift int64) (*FanoutDeliveryResultDescription, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutDeliveryUnknown
	}
	code, ok := fields[0].(string)
	if !ok {
		return nil, ErrFanoutDeliveryUnknown
	}
	if len(fields) == 1 {
		switch code {
		case "STALE", "RECORD", "CONTRACT", "UNSETTLED":
			return nil, initialDeliveryReadRejection(code)
		}
	}
	if len(fields) != 5 || code != "OK" {
		return nil, ErrFanoutDeliveryUnknown
	}
	now, nowErr := fanoutDueNumber(fields[1])
	receipt, receiptErr := fanoutDueNumber(fields[2])
	next, nextErr := fanoutDueNumber(fields[3])
	messages, ok := fields[4].([]any)
	if nowErr != nil || receiptErr != nil || nextErr != nil || !ok || len(messages) != len(window.Targets) ||
		now < window.BucketObservedAt || now-proofAt < -drift || now-proofAt > budget+drift || now >= window.WaitDeadlineAt-margin ||
		timeout <= 0 || now > MaxPersistentInteger-timeout || receipt != now+timeout || next != int64(window.NextCursor) {
		return nil, ErrFanoutDeliveryUnknown
	}
	ids := make([]string, len(messages))
	for i, raw := range messages {
		message, ok := raw.(string)
		if !ok || !manualFireStreamID(message) {
			return nil, ErrFanoutDeliveryUnknown
		}
		ids[i] = message
	}
	return &FanoutDeliveryResultDescription{
		Code:              FanoutDeliveryOK,
		RedisNow:          now,
		DeliveredAt:       now,
		ReceiptDeadlineAt: receipt,
		NextCursor:        int32(next),
		Completed:         next == int64(window.ShardTotal),
		MessageIDs:        ids,
	}, nil
}
