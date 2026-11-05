package nalog

import (
	"sync"
	"time"
)

// EventDecision 描述一次故障或恢复观察的日志裁决，Sequence 可解释并发输出的先后关系。
type EventDecision struct {
	Emit       bool
	Suppressed uint64
	Sequence   uint64
}

// EventGateSnapshot 提供当前故障窗口的未报告计数，供终止状态汇总而不伪造恢复。
type EventGateSnapshot struct {
	Active     bool
	Suppressed uint64
	Sequence   uint64
}

// EventGate 对一个固定事件来源限频，不按用户、请求或历史 key 建立索引；使用后不得复制。
// 零值使用 30 秒窗口，宿主应为每个有限事件类别持有固定实例。
type EventGate struct {
	mu         sync.Mutex
	interval   time.Duration
	next       time.Time
	active     bool
	suppressed uint64
	sequence   uint64
}

// NewEventGate 业务作用：为固定故障来源创建有界日志限频状态。
// 参数说明：
// - interval：同一故障两次重复日志之间的最小间隔，必须为正。
// 返回：独立限频器；非法间隔在构造时 panic，不创建后台任务或计时器。
func NewEventGate(interval time.Duration) *EventGate {
	if interval <= 0 {
		panic("log event interval must be positive")
	}
	return &EventGate{interval: interval}
}

// Failure 业务作用：为首次或持续故障决定是否记录，累计窗口内被抑制的重复次数。
// 参数说明: 无。
// 返回：首次及窗口到期时 Emit 为 true，并交付上一窗口抑制数；不执行日志 I/O。
func (g *EventGate) Failure() EventDecision {
	return g.failureAt(time.Now())
}

// failureAt 业务作用：用同一个单调时刻完成故障窗口与抑制计数裁决。
// 参数说明：
// - now：本次故障观察时间。
// 返回：有限状态的值副本；计数饱和，不回绕成较早的事件序号。
func (g *EventGate) failureAt(now time.Time) EventDecision {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sequence = incrementEventCounter(g.sequence)
	if g.active && now.Before(g.next) {
		g.suppressed = incrementEventCounter(g.suppressed)
		return EventDecision{Sequence: g.sequence}
	}
	decision := EventDecision{
		Emit:       true,
		Suppressed: g.suppressed,
		Sequence:   g.sequence,
	}
	interval := g.interval
	if interval == 0 {
		interval = 30 * time.Second
	}
	g.active = true
	g.next = now.Add(interval)
	g.suppressed = 0
	return decision
}

// Recovery 业务作用：在实际恢复证据成立后关闭故障窗口，并输出剩余抑制数。
// 参数说明: 无。
// 返回：此前存在故障时 Emit 为 true；连续正常观察保持静默，新故障重新获得首条日志。
func (g *EventGate) Recovery() EventDecision {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.active {
		return EventDecision{}
	}
	g.sequence = incrementEventCounter(g.sequence)
	decision := EventDecision{
		Emit:       true,
		Suppressed: g.suppressed,
		Sequence:   g.sequence,
	}
	g.active = false
	g.next = time.Time{}
	g.suppressed = 0
	return decision
}

// Snapshot 业务作用：读取仍处于故障状态的抑制事实，不解除故障或重置限频窗口。
// 参数说明: 无。
// 返回：独立值副本，可在 owner 最终关闭时汇总不可恢复故障的剩余抑制数。
func (g *EventGate) Snapshot() EventGateSnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	return EventGateSnapshot{
		Active:     g.active,
		Suppressed: g.suppressed,
		Sequence:   g.sequence,
	}
}

// incrementEventCounter 业务作用：保持长期故障计数和事件顺序单调。
// 参数说明：
// - value：当前观察值。
// 返回：递增后的值；达到 uint64 上限后保持饱和。
func incrementEventCounter(value uint64) uint64 {
	if value == ^uint64(0) {
		return value
	}
	return value + 1
}
