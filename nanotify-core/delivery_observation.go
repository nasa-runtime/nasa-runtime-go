package nanotify_core

import (
	"context"
	"errors"
	"math"
	"time"
)

var ErrDeliveryObserved = errors.New("nanotify-core: envelope delivery is already observed")

type DeliveryOutcome uint8

const (
	DeliveryInvalid DeliveryOutcome = iota
	DeliveryAccepted
	DeliveryTimeout
	DeliveryUnavailable
	DeliveryRateLimited
	DeliveryRejected
	DeliveryAuthentication
	DeliveryInvalidRequest
	DeliveryOther
	DeliveryPanic
	DeliveryShutdown
)

type DeliveryDuration struct {
	Count       uint64
	Nanoseconds uint64
	Buckets     [16]uint64
	Saturated   bool
}

type DeliveryReport struct {
	Observed   bool
	ProviderID string
	Event      EventKind
	Outcome    DeliveryOutcome
	Duration   time.Duration
}

type deliveryToken struct {
	queue    *queueState
	provider int
	event    EventKind
	claimed  bool
}

var deliveryLatencyBounds = [...]time.Duration{
	500 * time.Microsecond,
	time.Millisecond,
	2500 * time.Microsecond,
	5 * time.Millisecond,
	10 * time.Millisecond,
	25 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
	2500 * time.Millisecond,
	5 * time.Second,
	10 * time.Second,
	30 * time.Second,
}

// IgnoreDelivery 业务作用：在没有业务实现时一次消费已领取消息的处理资格，不制造投递失败或稍后补发旧事件。
// 参数说明：
// - envelope：原队列交付的消息，所有副本共享一次处理资格。
// 返回：首次忽略成功，零值或已观察、已忽略消息拒绝；不调用渠道、不增加在途、完成或失败指标。
func IgnoreDelivery(envelope Envelope) error {
	if envelope.delivery == nil || envelope.notification.state == nil {
		return ErrInvalid
	}
	token := envelope.delivery
	token.queue.mu.Lock()
	defer token.queue.mu.Unlock()
	if token.claimed {
		return ErrDeliveryObserved
	}
	// 未提供实现的消息在本次消费后终结，后续初始化不能借保留副本重获旧消息的发送资格。
	token.claimed = true
	return nil
}

// ObserveDelivery 业务作用：围绕已领取消息的同步投递动作记录唯一终态和真实在途，不把排队或重试次数当成独立投递。
// 参数说明：
// - ctx：原始投递预算与任务身份，已领取消息仍需宿主在取消时给出终态，不因取消提前解除执行责任。
// - envelope：原队列交付的只读消息，所有副本共享一次观察资格，关闭队列不抹去其完成权。
// - action：包含本条全部有限尝试、退避及真实defer，返回宿主裁决的固定最终结果，不得脱离监督执行。
// 返回：真实返回后的独立报告；未知结果归Other。预检拒绝不执行动作，重复观察拒绝；panic/Goexit原样展开且全部defer真实退出后记Panic，不隔离、不自动投递、重试或强制终止动作。
func ObserveDelivery(ctx context.Context, envelope Envelope, action func(context.Context, Notification) DeliveryOutcome) (DeliveryReport, error) {
	if ctx == nil || action == nil || envelope.delivery == nil || envelope.notification.state == nil {
		return DeliveryReport{}, ErrInvalid
	}
	token := envelope.delivery
	state := token.queue
	state.mu.Lock()
	if token.claimed {
		state.mu.Unlock()
		return DeliveryReport{}, ErrDeliveryObserved
	}
	if state.providers[token.provider].Open == math.MaxUint64 {
		// 在途不能饱和后继续接受，否则一次归还会把仍在执行的真实数量变小。
		state.mu.Unlock()
		return DeliveryReport{}, ErrInvalid
	}
	token.claimed = true
	state.providers[token.provider].Open++
	state.mu.Unlock()
	started := time.Now()
	finished := false
	defer func() {
		if !finished {
			// 异常先沿原调用栈完成真实清理，再发布终态和归还在途，不能把等待取消当成动作退出。
			finishDeliveryObservation(token, DeliveryPanic, time.Since(started))
		}
	}()
	outcome := action(ctx, envelope.notification)
	elapsed := time.Since(started)
	if outcome < DeliveryAccepted || outcome > DeliveryShutdown {
		outcome = DeliveryOther
	}
	finishDeliveryObservation(token, outcome, elapsed)
	finished = true
	return DeliveryReport{
		Observed:   true,
		ProviderID: envelope.providerID,
		Event:      token.event,
		Outcome:    outcome,
		Duration:   elapsed,
	}, nil
}

// finishDeliveryObservation 业务作用：在真实动作及defer退出后同锁发布唯一终态与完整耗时，再归还原渠道在途。
// 参数说明：
// - token：已取得唯一观察资格的原消息令牌，调用方必须且只能结束一次。
// - outcome：已经收敛的十种固定最终结果之一。
// - elapsed：包含本条全部尝试和退避的真实非负时长，不含排队。
// 返回：无，固定单元饱和累计；不执行渠道或日志I/O。
func finishDeliveryObservation(token *deliveryToken, outcome DeliveryOutcome, elapsed time.Duration) {
	state := token.queue
	state.mu.Lock()
	defer state.mu.Unlock()
	slot := &state.providers[token.provider]
	state.increment(&slot.Deliveries[token.event][outcome-1])
	duration := &slot.Durations[outcome-1]
	index := 0
	for index < len(deliveryLatencyBounds) && elapsed > deliveryLatencyBounds[index] {
		index++
	}
	duration.Saturated = addDeliveryCount(&duration.Buckets[index], 1) || duration.Saturated
	duration.Saturated = addDeliveryCount(&duration.Count, 1) || duration.Saturated
	duration.Saturated = addDeliveryCount(&duration.Nanoseconds, uint64(elapsed)) || duration.Saturated
	state.saturated = state.saturated || duration.Saturated
	// 终态和分布先发布，在途后归还，同次快照不会把未发布事实的责任视为已经退出。
	slot.Open--
}

// addDeliveryCount 业务作用：以完整uint64累加投递次数、非累积桶和纳秒，保持长期事实单调。
// 参数说明：
// - target：由原队列控制锁保护的固定统计单元。
// - amount：非负本次增量。
// 返回：溢出时固定最大值并返回true，已有饱和状态由持有方持续保留。
func addDeliveryCount(target *uint64, amount uint64) bool {
	if amount > math.MaxUint64-*target {
		*target = math.MaxUint64
		return true
	}
	*target += amount
	return false
}

// DeliveryLatencyBounds 业务作用：交付投递总时长的固定秒桶对应时长，禁止渠道或请求扩张分布维度。
// 参数说明: 无。
// 返回：十五个独立升序上界，第十六桶为超过30秒，修改副本不影响记录器。
func DeliveryLatencyBounds() []time.Duration {
	return append([]time.Duration(nil), deliveryLatencyBounds[:]...)
}

// DeliveryOutcomeForErrorKind 业务作用：把稳定渠道失败映射到投递终态，不检查原始错误或重试证据。
// 参数说明：
// - kind：七个固定渠道失败之一。
// 返回：对应有限结果，未知值保守归Other，不因Timeout推断下游未受理。
func DeliveryOutcomeForErrorKind(kind NotifyErrorKind) DeliveryOutcome {
	switch kind {
	case NotifyTimeout:
		return DeliveryTimeout
	case NotifyUnavailable:
		return DeliveryUnavailable
	case NotifyRateLimited:
		return DeliveryRateLimited
	case NotifyRejected:
		return DeliveryRejected
	case NotifyAuthentication:
		return DeliveryAuthentication
	case NotifyInvalidRequest:
		return DeliveryInvalidRequest
	default:
		return DeliveryOther
	}
}

// String 业务作用：为完整投递终态交付十个固定指标标签，不带任务或原始失败材料。
// 参数说明: 无。
// 返回：固定snake_case结果，零值或未知值为invalid，不能成为新的指标维度。
func (o DeliveryOutcome) String() string {
	if o < DeliveryAccepted || o > DeliveryShutdown {
		return "invalid"
	}
	return [...]string{
		"accepted",
		"timeout",
		"unavailable",
		"rate_limited",
		"rejected",
		"authentication",
		"invalid_request",
		"other",
		"panic",
		"shutdown",
	}[o-1]
}
