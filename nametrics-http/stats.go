package nametrics_http

import "sync/atomic"

type saturatedCounter struct {
	value     atomic.Uint64
	saturated atomic.Bool
}

type handlerCounters struct {
	accepted          saturatedCounter
	rejected          saturatedCounter
	unauthorized      saturatedCounter
	responsesWritten  saturatedCounter
	bytesWritten      saturatedCounter
	collectionsFailed saturatedCounter
	encodingsFailed   saturatedCounter
	writesFailed      saturatedCounter
	canceled          saturatedCounter
	abnormal          saturatedCounter
	stoppedRejections saturatedCounter
	outcomes          [scrapeOutcomeCount]saturatedCounter
}

type scrapeOutcome uint8

const (
	scrapeUnobserved scrapeOutcome = iota
	scrapeOK
	scrapeUnauthorized
	scrapeBusy
	scrapeTimeout
	scrapeFailed
	scrapeOutcomeCount
)

// ScrapeOutcomeStats 记录抓取实际返回的有限结局，每个被观察请求只归属一个结果。
type ScrapeOutcomeStats struct {
	OK           uint64
	Unauthorized uint64
	Busy         uint64
	Timeout      uint64
	Failed       uint64
}

type Snapshot struct {
	ID                uint64
	MaxConcurrent     int
	InFlight          int
	Authentication    bool
	StopRequested     bool
	PendingRequests   int
	Drained           bool
	ObserverTimeouts  uint64
	StoppedRejections uint64
	Accepted          uint64
	Rejected          uint64
	Unauthorized      uint64
	ResponsesWritten  uint64
	BytesWritten      uint64
	CollectionsFailed uint64
	EncodingsFailed   uint64
	WritesFailed      uint64
	Canceled          uint64
	Abnormal          uint64
	Saturated         bool
	Outcomes          ScrapeOutcomeStats
}

// add 业务作用：饱和累计长期HTTP阶段事实，避免溢出后把累计值变成较小数。
// 参数说明：
// - delta：本阶段确认的非负增量。
// 返回：更新计数及溢出标记，不分配按请求增长的状态。
func (c *saturatedCounter) add(delta uint64) {
	for {
		current := c.value.Load()
		next := current + delta
		overflow := delta > ^uint64(0)-current
		if overflow {
			next = ^uint64(0)
		}
		if c.value.CompareAndSwap(current, next) {
			if overflow {
				c.saturated.Store(true)
			}
			return
		}
	}
}

// Snapshot 业务作用：观察本处理器实际容量和各独立阶段事实，供宿主检查响应与来源责任。
// 参数说明: 无。
// 返回：独立统计值，阶段计数可重叠且不承诺整体同一时刻；零值处理器返回ErrInvalid。
func (h *Handler) Snapshot() (Snapshot, error) {
	if h == nil || h.state == nil {
		return Snapshot{}, ErrInvalid
	}
	state := h.state
	state.lifetime.mu.Lock()
	stopping, pending, drained, observerTimeouts := state.lifetime.stopping, state.lifetime.pending, state.lifetime.drained, state.lifetime.observerTimeouts
	timeoutsSaturated := state.lifetime.timeoutsSaturated
	state.lifetime.mu.Unlock()
	counters := &state.counts
	result := Snapshot{
		ID:                state.id,
		MaxConcurrent:     cap(state.slots),
		InFlight:          len(state.slots),
		Authentication:    state.token != nil,
		StopRequested:     stopping,
		PendingRequests:   pending,
		Drained:           drained,
		ObserverTimeouts:  observerTimeouts,
		StoppedRejections: counters.stoppedRejections.value.Load(),
		Accepted:          counters.accepted.value.Load(),
		Rejected:          counters.rejected.value.Load(),
		Unauthorized:      counters.unauthorized.value.Load(),
		ResponsesWritten:  counters.responsesWritten.value.Load(),
		BytesWritten:      counters.bytesWritten.value.Load(),
		CollectionsFailed: counters.collectionsFailed.value.Load(),
		EncodingsFailed:   counters.encodingsFailed.value.Load(),
		WritesFailed:      counters.writesFailed.value.Load(),
		Canceled:          counters.canceled.value.Load(),
		Abnormal:          counters.abnormal.value.Load(),
		Outcomes: ScrapeOutcomeStats{
			OK:           counters.outcomes[scrapeOK].value.Load(),
			Unauthorized: counters.outcomes[scrapeUnauthorized].value.Load(),
			Busy:         counters.outcomes[scrapeBusy].value.Load(),
			Timeout:      counters.outcomes[scrapeTimeout].value.Load(),
			Failed:       counters.outcomes[scrapeFailed].value.Load(),
		},
	}
	for i := scrapeOK; i < scrapeOutcomeCount; i++ {
		result.Saturated = result.Saturated || counters.outcomes[i].saturated.Load()
	}
	for _, counter := range []*saturatedCounter{
		&counters.accepted,
		&counters.rejected,
		&counters.unauthorized,
		&counters.responsesWritten,
		&counters.bytesWritten,
		&counters.collectionsFailed,
		&counters.encodingsFailed,
		&counters.writesFailed,
		&counters.canceled,
		&counters.abnormal,
		&counters.stoppedRejections,
	} {
		result.Saturated = result.Saturated || counter.saturated.Load()
	}
	result.Saturated = result.Saturated || timeoutsSaturated
	return result, nil
}
