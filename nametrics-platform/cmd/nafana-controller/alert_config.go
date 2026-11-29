package main

import (
	platform "nasa/nametrics-platform"
)

type alertConfig struct {
	Enabled   *bool        `naml:"enabled"`
	Interval  *uint64      `naml:"evaluation_interval_ms"`
	Policy    *string      `naml:"notification_policy_ref"`
	ErrorRate ratioRule    `naml:"error_rate,optional"`
	P99       latencyRule  `naml:"p99,optional"`
	Pool      useRule      `naml:"pool_saturation,optional"`
	Acquire   countRule    `naml:"acquire_timeout,optional"`
	Slot      latencyRule  `naml:"transaction_slot_wait,optional"`
	Stream    streamRule   `naml:"stream_cancel_rate,optional"`
	Queue     useRule      `naml:"notification_queue,optional"`
	Provider  providerRule `naml:"provider_failure_rate,optional"`
	Presence  downRule     `naml:"instance_down,optional"`
	Collision holdRule     `naml:"identity_collision,optional"`
}

type holdRule struct {
	Enabled *bool   `naml:"enabled"`
	Hold    *uint64 `naml:"for_ms"`
}

type useRule struct {
	Enabled   *bool    `naml:"enabled"`
	Hold      *uint64  `naml:"for_ms"`
	Threshold *float64 `naml:"threshold_ratio"`
}

type ratioRule struct {
	Enabled   *bool    `naml:"enabled"`
	Hold      *uint64  `naml:"for_ms"`
	Window    *uint64  `naml:"window_ms"`
	Threshold *float64 `naml:"threshold_ratio"`
}

type streamRule struct {
	Enabled   *bool    `naml:"enabled"`
	Hold      *uint64  `naml:"for_ms"`
	Window    *uint64  `naml:"window_ms"`
	Threshold *float64 `naml:"threshold_ratio"`
	Minimum   *uint64  `naml:"minimum_calls"`
}

type providerRule struct {
	Enabled   *bool    `naml:"enabled"`
	Hold      *uint64  `naml:"for_ms"`
	Window    *uint64  `naml:"window_ms"`
	Threshold *float64 `naml:"threshold_ratio"`
	Minimum   *uint64  `naml:"minimum_deliveries"`
}

type latencyRule struct {
	Enabled   *bool   `naml:"enabled"`
	Hold      *uint64 `naml:"for_ms"`
	Window    *uint64 `naml:"window_ms"`
	Threshold *uint64 `naml:"threshold_ms"`
}

type countRule struct {
	Enabled   *bool   `naml:"enabled"`
	Hold      *uint64 `naml:"for_ms"`
	Window    *uint64 `naml:"window_ms"`
	Threshold *uint64 `naml:"threshold_count"`
}

type downRule struct {
	Enabled  *bool   `naml:"enabled"`
	Hold     *uint64 `naml:"for_ms"`
	Expected *string `naml:"expected_instances_metric"`
}

// options 业务作用：将显式策略映射到原平台规则，保持未声明字段的约定值和显式关闭。</n+// 参数说明: 无。
// 返回：完整的候选规则参数，可交给平台按实际发现方式统一校验。
func (a alertConfig) options() platform.AlertOptions {
	o := platform.DefaultAlertOptions()
	o.Enabled = configured(a.Enabled, o.Enabled)
	o.EvaluationInterval = milliseconds(a.Interval, o.EvaluationInterval)
	o.NotificationPolicy = configured(a.Policy, o.NotificationPolicy)
	o.ErrorRate = a.ErrorRate.apply(o.ErrorRate)
	o.SuccessfulP99 = a.P99.apply(o.SuccessfulP99)
	o.PoolSaturation = a.Pool.apply(o.PoolSaturation)
	o.AcquireTimeout.RuleHold = applyHold(o.AcquireTimeout.RuleHold, a.Acquire.Enabled, a.Acquire.Hold)
	o.AcquireTimeout.Window = milliseconds(a.Acquire.Window, o.AcquireTimeout.Window)
	o.AcquireTimeout.Threshold = configured(a.Acquire.Threshold, o.AcquireTimeout.Threshold)
	o.TransactionSlotWait = a.Slot.apply(o.TransactionSlotWait)
	o.StreamCancellation.RatioAlert = ratioRule{
		Enabled:   a.Stream.Enabled,
		Hold:      a.Stream.Hold,
		Window:    a.Stream.Window,
		Threshold: a.Stream.Threshold,
	}.apply(o.StreamCancellation.RatioAlert)
	o.StreamCancellation.Minimum = configured(a.Stream.Minimum, o.StreamCancellation.Minimum)
	o.NotificationQueue = a.Queue.apply(o.NotificationQueue)
	o.ProviderFailureRate.RatioAlert = ratioRule{
		Enabled:   a.Provider.Enabled,
		Hold:      a.Provider.Hold,
		Window:    a.Provider.Window,
		Threshold: a.Provider.Threshold,
	}.apply(o.ProviderFailureRate.RatioAlert)
	o.ProviderFailureRate.Minimum = configured(a.Provider.Minimum, o.ProviderFailureRate.Minimum)
	o.InstanceDown.RuleHold = applyHold(o.InstanceDown.RuleHold, a.Presence.Enabled, a.Presence.Hold)
	o.InstanceDown.ExpectedMetric = configured(a.Presence.Expected, o.InstanceDown.ExpectedMetric)
	o.IdentityCollision = applyHold(o.IdentityCollision, a.Collision.Enabled, a.Collision.Hold)
	return o
}

// apply 业务作用：覆盖失败比例类规则的窗口、触发比例和保持策略。
// 参数说明：
// - o：原规则约定的默认策略。
// 返回：保留显式关闭或零阈值的候选策略。
func (r ratioRule) apply(o platform.RatioAlert) platform.RatioAlert {
	o.RuleHold = applyHold(o.RuleHold, r.Enabled, r.Hold)
	o.Window = milliseconds(r.Window, o.Window)
	o.Threshold = configured(r.Threshold, o.Threshold)
	return o
}

// apply 业务作用：将延迟阈值与采样窗口从声明毫秒的单位转换给规则计划。
// 参数说明：
// - o：原延迟规则的默认窗口和阈值。
// 返回：候选规则策略，非法时限留给规则计划拒绝。
func (r latencyRule) apply(o platform.LatencyAlert) platform.LatencyAlert {
	o.RuleHold = applyHold(o.RuleHold, r.Enabled, r.Hold)
	o.Window = milliseconds(r.Window, o.Window)
	o.Threshold = milliseconds(r.Threshold, o.Threshold)
	return o
}

// apply 业务作用：保留资源占用规则的管理员阈值和启停状态。
// 参数说明：
// - o：连接池或队列规则的默认占用策略。
// 返回：候选占用阈值和持续触发策略。
func (r useRule) apply(o platform.SaturationAlert) platform.SaturationAlert {
	o.RuleHold = applyHold(o.RuleHold, r.Enabled, r.Hold)
	o.Threshold = configured(r.Threshold, o.Threshold)
	return o
}

// applyHold 业务作用：让关停个别规则和零持续时间在合并后仍具有明确业务语义。
// 参数说明：
// - o：该规则的默认启停与持续时间。
// - enabled：管理员的可选启停声明。
// - hold：管理员的可选持续毫秒数。
// 返回：候选启停与持续策略，未声明字段沿用项目默认值。
func applyHold(o platform.RuleHold, enabled *bool, hold *uint64) platform.RuleHold {
	o.Enabled = configured(enabled, o.Enabled)
	o.Hold = milliseconds(hold, o.Hold)
	return o
}
