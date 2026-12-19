package job

import (
	"log/slog"
	"sort"
	"strconv"
	"sync"

	"nasa/nalog"
)

type fanoutStartControl struct {
	mu        sync.Mutex
	stopped   bool
	active    int
	unsettled map[fanoutAcceptPendingKey]FanoutStartPendingDescription
	events    [40]nalog.EventGate
}

type FanoutStartPendingDescription struct {
	FanoutID            string
	Seq                 int64
	AssignmentEpoch     int64
	MessageID           string
	WorkerName          string
	RequestIntentDigest string
}

type FanoutStartStatus struct {
	Accepting bool
	Active    int
	Unsettled int
}

type FanoutStartResultDescription struct {
	Code                string
	Attempt             int32
	AttemptToken        int64
	RedisNow            int64
	LeaseUntil          int64
	StartedAt           int64
	RequestIntentDigest string
}

type FanoutStartResult struct {
	native         *nativeInitialDeliveryObservation
	request        *fanoutStartRequestState
	authorityUntil int64
	staleNow       int64
	staleVisibleAt int64
	description    FanoutStartResultDescription
}

// StartStatus 业务作用：区分当前新领取准入、真实调用与独立未决，不将接收完成等同于分片已执行。
// 参数说明: 无。
// 返回：同锁一致的值副本；空catalog拒绝，停止或旧Unknown不因成功观察重开或清除。
func (c *FanoutHandlerCatalog) StartStatus() (FanoutStartStatus, error) {
	if c == nil || c.state == nil {
		return FanoutStartStatus{}, ErrFanoutHandlerCatalog
	}
	a, s := &c.state.accept, &c.state.start
	a.mu.Lock()
	s.mu.Lock()
	defer a.mu.Unlock()
	defer s.mu.Unlock()
	return FanoutStartStatus{
		Accepting: !a.stopped && !s.stopped && !c.state.registry.admission.closed(),
		Active:    s.active,
		Unsettled: len(s.unsettled),
	}, nil
}

// StartPending 业务作用：显式交付待核对的分片领取身份，元数据注销或其它分片成功不能覆盖原不确定责任。
// 参数说明: 无。
// 返回：按稳定分配排序的独立列表，不含参数正文；空catalog拒绝，不补写或重放。
func (c *FanoutHandlerCatalog) StartPending() ([]FanoutStartPendingDescription, error) {
	if c == nil || c.state == nil {
		return nil, ErrFanoutHandlerCatalog
	}
	s := &c.state.start
	s.mu.Lock()
	values := make([]FanoutStartPendingDescription, 0, len(s.unsettled))
	for _, value := range s.unsettled {
		values = append(values, value)
	}
	s.mu.Unlock()
	sort.Slice(values, func(i, j int) bool {
		a, b := values[i], values[j]
		if a.FanoutID != b.FanoutID {
			return a.FanoutID < b.FanoutID
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		if a.AssignmentEpoch != b.AssignmentEpoch {
			return a.AssignmentEpoch < b.AssignmentEpoch
		}
		return a.MessageID < b.MessageID
	})
	return values, nil
}

// parseFanoutStartReply 业务作用：仅让完整递增领取或同owner当前存活租约成为事实，畸形、矛盾或部分ACK均保留未知。
// 参数说明：
// - raw：本次真实桶命令的原始回执，不调用动态格式化方法。
// - request：本次入口固定的私有领取请求。
// - material：本次已核对的原接收或执行历史材料。
// - root：同次当前普通根等待证据。
// - target：同次唯一目标与登记截止。
// - budget：原总预算毫秒，不能为回复重新计时。
// 返回：完整六字段事实并私有保留同次根与目标共同截止，或固定只读拒绝。Ready 陈旧须返回实际可见点；畸形事实返回 Unknown，不授予本地业务许可。
func parseFanoutStartReply(raw any, request *fanoutStartRequestState, material *fanoutAcceptMaterial, root *FanoutAcceptRootVerification, target *FanoutAcceptTargetVerification, budget int64) (*FanoutStartResult, error) {
	fields, ok := raw.([]any)
	if !ok || len(fields) == 0 {
		return nil, ErrFanoutStartUnknown
	}
	code, ok := fields[0].(string)
	if !ok {
		return nil, ErrFanoutStartUnknown
	}
	config := request.accept.notification.config
	if code == "STALE_READY" && len(fields) == 3 {
		nowText, nowOK := fields[1].(string)
		visibleText, visibleOK := fields[2].(string)
		now, nowErr := runRecordInteger(nowText)
		visible, visibleErr := runRecordInteger(visibleText)
		row := material.record.description
		if nowOK && visibleOK && nowErr == nil && visibleErr == nil && now > 0 &&
			strconv.FormatInt(now, 10) == nowText && strconv.FormatInt(visible, 10) == visibleText &&
			row.State == StateReceived && visible > row.StartVisibleAt && now < root.description.Root.WaitDeadlineAt &&
			now < target.description.ValidUntil &&
			now >= root.description.Root.RedisNow-config.ClockDriftAllowanceMillis &&
			now-root.description.Root.RedisNow <= budget+config.ClockDriftAllowanceMillis &&
			now >= target.description.RedisNow-config.ClockDriftAllowanceMillis &&
			now-target.description.RedisNow <= budget+config.ClockDriftAllowanceMillis &&
			visible-now <= config.MaxScanIntervalMillis {
			return &FanoutStartResult{
				staleNow:       now,
				staleVisibleAt: visible,
				description:    FanoutStartResultDescription{Code: code},
			}, ErrFanoutStartRejected
		}
		return nil, ErrFanoutStartUnknown
	}
	if code != "STARTED" && code != "ADOPTED" {
		if len(fields) != 1 {
			return nil, ErrFanoutStartUnknown
		}
		switch code {
		case "STATE_MISMATCH", "IDENTITY_MISMATCH", "STORAGE_MISMATCH", "CLOCK_MISMATCH", "DEADLINE_EXPIRED", "INTENT_MISMATCH", "INCOMPLETE", "CONTRACT_MISMATCH", "LIMIT", "RETENTION_LIMIT", "NOT_DUE", "LEASE_EXPIRED", "FENCING_REGRESSION":
			return &FanoutStartResult{
				description: FanoutStartResultDescription{
					Code: code,
				},
			}, ErrFanoutStartRejected
		}
		return nil, ErrFanoutStartUnknown
	}
	if len(fields) != 6 {
		return nil, ErrFanoutStartUnknown
	}
	var values [5]int64
	for i := range values {
		text, ok := fields[i+1].(string)
		if !ok || len(text) == 0 || len(text) > 16 {
			return nil, ErrFanoutStartUnknown
		}
		value, err := runRecordInteger(text)
		if err != nil || value <= 0 || strconv.FormatInt(value, 10) != text {
			return nil, ErrFanoutStartUnknown
		}
		values[i] = value
	}
	attempt, token, now, leaseUntil, startedAt := values[0], values[1], values[2], values[3], values[4]
	previous := material.record.description
	expectedAttempt, expectedToken := int64(previous.Attempt), int64(0)
	if previous.AttemptToken != "" {
		expectedToken, _ = runRecordInteger(previous.AttemptToken)
	}
	if request.accept.description.Notification.AssignmentEpoch > 0 {
		expectedToken = material.fence
	}
	if code == "STARTED" {
		expectedAttempt++
		expectedToken++
	}
	earliest := previous.StartVisibleAt
	if root.proof != nil && root.proof.native != nil && previous.State == StateReceived && previous.Attempt == 0 &&
		request.accept.description.Notification.AssignmentEpoch == 0 && material.capacityAt == "" {
		// 原生首次领取与接收通知共用当前执行窗口。后续重试和容量等待仍校验各自的真实下限。
		earliest = material.receivedAt
	} else if material.retryAt > 0 && material.capacityAt == "" {
		earliest = material.retryAt
	}
	if attempt != expectedAttempt || attempt > 2147483647 || token != expectedToken ||
		startedAt < earliest || startedAt > now ||
		startedAt > MaxPersistentInteger-config.LeaseMillis || leaseUntil < startedAt+config.LeaseMillis || leaseUntil <= now || leaseUntil-now > config.LeaseMillis ||
		now >= root.description.Root.WaitDeadlineAt || now >= target.description.ValidUntil ||
		now < root.description.Root.RedisNow-config.ClockDriftAllowanceMillis || now-root.description.Root.RedisNow > budget+config.ClockDriftAllowanceMillis ||
		now < target.description.RedisNow-config.ClockDriftAllowanceMillis || now-target.description.RedisNow > budget+config.ClockDriftAllowanceMillis ||
		code == "STARTED" && (material.record.description.State != StateReceived || startedAt != now || leaseUntil != startedAt+config.LeaseMillis) ||
		code == "ADOPTED" && (material.record.description.State != StateRunning || startedAt != material.startedAt || leaseUntil != material.record.description.LeaseUntil) {
		return nil, ErrFanoutStartUnknown
	}
	return &FanoutStartResult{
		request:        request,
		authorityUntil: min(root.description.Root.WaitDeadlineAt, target.description.ValidUntil),
		description: FanoutStartResultDescription{
			Code:                code,
			Attempt:             int32(attempt),
			AttemptToken:        token,
			RedisNow:            now,
			LeaseUntil:          leaseUntil,
			StartedAt:           startedAt,
			RequestIntentDigest: request.description.IntentDigest,
		},
	}, nil
}

// Description 业务作用：显式交付本次真实领取或原租约采用事实，调用方仍须独立保留业务容量与单调权威。
// 参数说明: 无。
// 返回：独立值；确定拒绝仅含Code，空结果拒绝，不开放Handler、checkpoint或自动续租。
func (r *FanoutStartResult) Description() (FanoutStartResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutStartResultDescription{}, ErrFanoutStartVerification
	}
	return r.description, nil
}

// String 业务作用：默认格式化保持分片、原消息、token和参数见证私有。
// 参数说明: 无。
// 返回：固定分片领取事实类别。
func (r FanoutStartResult) String() string {
	return "job.FanoutStartResult"
}

// GoString 业务作用：详细格式化仍不隐式展开执行租约与身份。
// 参数说明: 无。
// 返回：固定类别，不读取远端或改变权威。
func (r FanoutStartResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动输出可关联分片与执行器的执行材料。
// 参数说明: 无。
// 返回：固定字符串属性，不展开业务结果或参数。
func (r FanoutStartResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
