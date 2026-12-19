package job

import (
	"context"
	_ "embed"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

//go:embed lua/verify_fanout_delivery_root.lua
var verifyFanoutDeliveryRootPrefix string

var verifyFanoutDeliveryRootScript = verifyFanoutDeliveryRootPrefix + "\n" + markFanoutRootWaitingScript

//go:embed lua/deliver_fanout_batch.lua
var deliverFanoutBatchTemplate string

//go:embed lua/verify_pending_fanout_reassignment.lua
var verifyPendingFanoutReassignmentScript string

var deliverFanoutBatchScript = strings.Replace(deliverFanoutBatchTemplate, "-- PENDING_REASSIGNMENT", verifyPendingFanoutReassignmentScript, 1)

// DeliverFanoutBatch 业务作用：沿当前普通根和完整原参数证明建立一批持久inbox与回执，再连续发布游标和通知。
// 参数说明：
// - ctx：存活且剩余期限最多30秒的整次预算，覆盖编码、真实I/O、解析与日志。
// - batch：真实普通根等待确认形成的原私有投递批次。
// - original：同一原Begin与PlanDigest的完整Add参数计划，不能以公开摘要替代原正文。
// - previous：首批为空；后批须同私有计划真实完整前批，不能从持久游标重建。
// 返回：完整OK或严格只读ADOPTED；当前门禁拒绝不写入，发送后异常Unknown先保护Node且不重发。不补半发布，不清旧Unknown，不执行分片业务或回收共享消息。
func (p *RuntimeProfile) DeliverFanoutBatch(ctx context.Context, batch *FanoutDeliveryBatchRequest, original *FanoutAddShardsRequest, previous *FanoutDeliveryResult) (result *FanoutDeliveryResult, err error) {
	if p == nil || p.state == nil {
		return nil, ErrRuntimeProfile
	}
	s := p.state
	plan, prior, err := s.bindFanoutDelivery(batch, original, previous)
	if err != nil {
		return nil, err
	}
	b := &FanoutDeliveryBatchRequest{
		state:       plan,
		description: batch.description,
	}
	add := original.state
	if err := layoutCallContext(ctx); err != nil {
		s.observeFanoutDelivery(nil, err)
		return nil, err
	}
	// 编码和回执日志也是本次投递责任；先取得Source，取消等待不能释放仍在运行的I/O。
	select {
	case s.layout.source.slots <- struct{}{}:
	default:
		s.observeFanoutDelivery(nil, ErrSourceBusy)
		return nil, ErrSourceBusy
	}
	defer func() {
		<-s.layout.source.slots
	}()
	completed, sent := false, false
	defer func() {
		if !completed {
			_ = recover()
			result, err = nil, ErrFanoutDeliveryVerification
			if sent {
				err = ErrFanoutDeliveryUnknown
			}
		}
		if sent {
			// inbox或游标可能已经部分发布，必须先关闭节点准入并保留独立未决，再输出可能阻塞的日志。
			protectOrdinaryUnknown(ctx, err)
		}
		s.observeFanoutDelivery(result, err)
	}()
	s.recoverFanoutDeliveryCapacity()
	_, _, rootKeys, rootArgs, planErr := s.fanoutRootWaitingPlan(plan.waiting)
	if planErr != nil {
		completed = true
		return nil, ErrFanoutDeliveryRequest
	}
	// 投递只读取现有来源合同，不能以一次业务动作创建或替换未知marker。
	if err = s.readFanoutDeliveryMarkers(ctx); err != nil {
		completed = true
		return nil, err
	}
	started := time.Now()
	deadline, _ := ctx.Deadline()
	proofBudget := deadline.Sub(started).Milliseconds()
	if proofBudget <= 0 {
		completed = true
		return nil, ErrLayoutContext
	}
	raw, readErr := s.layout.source.client.Eval(ctx, verifyFanoutDeliveryRootScript, rootKeys, rootArgs...).Result()
	if readErr != nil {
		completed = true
		return nil, ErrFanoutDeliveryVerification
	}
	root, rootErr := parseFanoutRootWaitingReply(raw, plan.waiting.description.WaitDeadlineAt, plan.config.FanoutMaxWaitMillis, plan.config.ClockDriftAllowanceMillis)
	if rootErr != nil {
		completed = true
		if rootErr == ErrFanoutRootWaitingRejected && root != nil && root.description != nil {
			return &FanoutDeliveryResult{description: &FanoutDeliveryResultDescription{
				Code:            FanoutDeliveryRootRejected,
				RootRefusalCode: root.description.Code,
			}}, ErrFanoutDeliveryRejected
		}
		return nil, ErrFanoutDeliveryVerification
	}
	if root.description.Code != FanoutRootWaitingAdopted || root.description.RedisNow < plan.description.WaitingConfirmation.RedisNow {
		completed = true
		return nil, ErrFanoutDeliveryVerification
	}
	keys, args, packetErr := s.fanoutDeliveryPacket(b, add, prior, root.description.RedisNow, proofBudget)
	if packetErr != nil {
		completed = true
		return nil, packetErr
	}
	usable := plan.waiting.description.WaitDeadlineAt - root.description.RedisNow - plan.config.RenewRTTAllowanceMillis - plan.config.ClockDriftAllowanceMillis
	if usable <= 0 || time.Since(started) >= time.Duration(usable)*time.Millisecond {
		completed = true
		return &FanoutDeliveryResult{description: &FanoutDeliveryResultDescription{Code: FanoutDeliveryDeadlineExpired}}, ErrFanoutDeliveryRejected
	}
	rpc, cancel := context.WithDeadline(ctx, started.Add(time.Duration(usable)*time.Millisecond))
	defer cancel()
	if err = layoutCallContext(rpc); err != nil {
		completed = true
		return nil, err
	}
	// 普通根证明与桶不是跨槽事务；桶同次全批复验后才写入，任何发送异常均保留未知责任。
	sent = true
	raw, writeErr := s.layout.source.client.Eval(rpc, deliverFanoutBatchScript, keys, args...).Result()
	if writeErr != nil {
		result, err = nil, ErrFanoutDeliveryUnknown
	} else {
		result, err = parseFanoutDeliveryReply(raw, b, prior, root.description.RedisNow, proofBudget)
	}
	completed = true
	return result, err
}

// readFanoutDeliveryMarkers 业务作用：在既有Source责任内有界只读复验基础布局和完整运行合同，不返回存储正文。
// 参数说明：
// - ctx：调用方的当前只读预算，不重新计时。
// 返回：两个 marker 完整匹配时成功。上下文到期与独立来源错误分别返回，缺席、超量或不一致时拒绝；不写 marker。
func (s *runtimeProfileState) readFanoutDeliveryMarkers(ctx context.Context) error {
	for _, marker := range []struct {
		key         string
		fingerprint string
		mismatch    error
	}{
		{
			key:         s.layout.marker,
			fingerprint: s.layout.description.Fingerprint,
			mismatch:    ErrLayoutMismatch,
		},
		{
			key:         s.marker,
			fingerprint: s.description.Fingerprint,
			mismatch:    ErrRuntimeProfileMismatch,
		},
	} {
		if err := layoutCallContext(ctx); err != nil {
			return err
		}
		raw, read, err := s.layout.source.evalFanoutRead(ctx, readExecutionMarkerScript, []string{marker.key}, marker.fingerprint)
		if readErr := s.layout.source.fanoutReadError(ctx, read, err, ErrFanoutDeliveryVerification); readErr != nil {
			return readErr
		}
		values, ok := raw.([]any)
		if !ok || len(values) != 1 {
			return ErrFanoutDeliveryVerification
		}
		switch values[0] {
		case "OK":
		case "ABSENT":
			return ErrLayoutUnconfirmed
		case "MISMATCH", "LIMIT":
			return marker.mismatch
		default:
			return ErrFanoutDeliveryVerification
		}
	}
	return nil
}

// parseFanoutDeliveryReply 业务作用：只接受完整本批消息与原期限的连续确认，畸形或部分回执不能授予后批权威。
// 参数说明：
// - raw：真实桶命令的单次响应，不调用其中任意动态对象方法。
// - batch：入口已冻结的原连续范围。
// - previous：本次入口已核对的真实私有前批。
// - proofNow：本次普通根证明的精确时刻。
// - proofBudgetMillis：原调用用于普通根证明及桶动作的有界剩余预算，不续期。
// 返回：完整成功与不可变前批链，或确定零写拒绝；未知形状整体Unknown，不交付部分消息或游标。
func parseFanoutDeliveryReply(raw any, batch *FanoutDeliveryBatchRequest, previous *fanoutDeliveryConfirmation, proofNow, proofBudgetMillis int64) (*FanoutDeliveryResult, error) {
	p, v := batch.state, batch.description
	bounds := fanoutDeliveryReceiptBounds{
		total:        p.description.ShardTotal,
		timeout:      p.description.Beginning.ReceiptTimeoutMillis,
		committed:    p.waiting.description.CommittedAt,
		waitDeadline: p.waiting.description.WaitDeadlineAt,
		priorWaiting: p.description.WaitingConfirmation.RedisNow,
		drift:        p.config.ClockDriftAllowanceMillis,
		proofNow:     proofNow,
		proofBudget:  proofBudgetMillis,
	}
	if previous != nil {
		bounds.previousNow = previous.description.RedisNow
	}
	d, marker, err := parseFanoutDeliveryReceipt(raw, v, bounds)
	if d == nil {
		return nil, err
	}
	result := &FanoutDeliveryResult{description: d}
	if err != nil {
		return result, err
	}
	result.delivered = &fanoutDeliveryConfirmation{
		plan:        p,
		request:     v,
		description: *d,
		previous:    previous,
		marker:      marker,
	}
	return result, nil
}

type fanoutDeliveryReceiptBounds struct {
	total        int32
	timeout      int64
	committed    int64
	waitDeadline int64
	priorWaiting int64
	previousNow  int64
	drift        int64
	proofNow     int64
	proofBudget  int64
}

// parseFanoutDeliveryReceipt 业务作用：以同一持久回执合同确认原计划或接续计划提交的一批首投。
// 参数说明：
// - raw：原桶实际发布脚本的单次回复。
// - batch：当前计划的精确范围和原批次摘要。
// - bounds：已复验的提交时刻、原等待和本次两槽预算。
// 返回：完整的有界结果和原批次账，或确定拒绝。回复异常时不交付部分结果。
func parseFanoutDeliveryReceipt(raw any, batch FanoutDeliveryBatchRequestDescription, bounds fanoutDeliveryReceiptBounds) (*FanoutDeliveryResultDescription, string, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 || len(fields) > 7 {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	name, ok := fields[0].(string)
	if !ok || len(name) > 32 {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	code, err := ParseFanoutDeliveryCode(name)
	if err != nil || code == FanoutDeliveryRootRejected {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	if code != FanoutDeliveryOK && code != FanoutDeliveryAdopted {
		if len(fields) != 1 {
			return nil, "", ErrFanoutDeliveryUnknown
		}
		return &FanoutDeliveryResultDescription{Code: code}, "", ErrFanoutDeliveryRejected
	}
	if len(fields) != 7 {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	var numbers [4]int64
	for i := range numbers {
		text, ok := fields[i+1].(string)
		if !ok || len(text) > 16 {
			return nil, "", ErrFanoutDeliveryUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil {
			return nil, "", ErrFanoutDeliveryUnknown
		}
		numbers[i] = value
	}
	now, at, deadline, next := numbers[0], numbers[1], numbers[2], numbers[3]
	timeout := bounds.timeout
	if at <= 0 ||
		now < at ||
		now >= bounds.waitDeadline ||
		now < bounds.priorWaiting-bounds.drift ||
		at > MaxPersistentInteger-timeout ||
		deadline != at+timeout ||
		next != int64(batch.Start+batch.Count) ||
		(code == FanoutDeliveryOK && now != at) {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	if at < bounds.committed ||
		at < bounds.priorWaiting-bounds.drift ||
		now < bounds.proofNow-bounds.drift ||
		now-bounds.proofNow > bounds.proofBudget+bounds.drift ||
		now < bounds.previousNow {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	messages, ok := fields[5].([]any)
	if !ok || len(messages) != int(batch.Count) {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	ids := make([]string, len(messages))
	for i, value := range messages {
		id, ok := value.(string)
		if !ok || !manualFireStreamID(id) {
			return nil, "", ErrFanoutDeliveryUnknown
		}
		ids[i] = id
	}
	marker, ok := fields[6].(string)
	if !ok || len(marker) > 128*1024 {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	expected, err := json.Marshal([]any{batch.IntentDigest, strconv.FormatInt(at, 10), strconv.FormatInt(deadline, 10), strconv.FormatInt(next, 10), ids})
	if err != nil || marker != string(expected) {
		return nil, "", ErrFanoutDeliveryUnknown
	}
	return &FanoutDeliveryResultDescription{
		Code:              code,
		RedisNow:          now,
		DeliveredAt:       at,
		ReceiptDeadlineAt: deadline,
		NextCursor:        int32(next),
		Completed:         next == int64(bounds.total),
		MessageIDs:        ids,
	}, marker, nil
}
