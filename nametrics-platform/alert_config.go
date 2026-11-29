package nametrics_platform

import (
	"math"
	"time"
)

type RuleHold struct {
	Enabled bool
	Hold    time.Duration
}

type RatioAlert struct {
	RuleHold
	Window    time.Duration
	Threshold float64
}

type MinimumRateAlert struct {
	RatioAlert
	Minimum uint64
}

type LatencyAlert struct {
	RuleHold
	Window    time.Duration
	Threshold time.Duration
}

type CountAlert struct {
	RuleHold
	Window    time.Duration
	Threshold uint64
}

type SaturationAlert struct {
	RuleHold
	Threshold float64
}

type PresenceAlert struct {
	RuleHold
	ExpectedMetric string
}

// AlertOptions 固定同一个部署范围的规则开关、阈值和外部实例权威。
type AlertOptions struct {
	Enabled             bool
	EvaluationInterval  time.Duration
	NotificationPolicy  string
	ErrorRate           RatioAlert
	SuccessfulP99       LatencyAlert
	PoolSaturation      SaturationAlert
	AcquireTimeout      CountAlert
	TransactionSlotWait LatencyAlert
	StreamCancellation  MinimumRateAlert
	NotificationQueue   SaturationAlert
	ProviderFailureRate MinimumRateAlert
	InstanceDown        PresenceAlert
	IdentityCollision   RuleHold
}

// DefaultAlertOptions 业务作用：为公用 Mapper、数据源、通知及实例身份提供有限且可审计的告警参数。
// 参数说明: 无。
// 返回：每分钟评估、五分钟聚合窗口及全部固定规则；实例清单由平台指标提供。
func DefaultAlertOptions() AlertOptions {
	window := 5 * time.Minute
	fiveMinutes := RuleHold{
		Enabled: true,
		Hold:    5 * time.Minute,
	}
	tenMinutes := RuleHold{
		Enabled: true,
		Hold:    10 * time.Minute,
	}
	return AlertOptions{
		Enabled:            true,
		EvaluationInterval: time.Minute,
		ErrorRate: RatioAlert{
			RuleHold:  tenMinutes,
			Window:    window,
			Threshold: 0.02,
		},
		SuccessfulP99: LatencyAlert{
			RuleHold:  tenMinutes,
			Window:    window,
			Threshold: time.Second,
		},
		PoolSaturation: SaturationAlert{
			RuleHold:  fiveMinutes,
			Threshold: 0.9,
		},
		AcquireTimeout: CountAlert{
			RuleHold:  RuleHold{Enabled: true},
			Window:    window,
			Threshold: 1,
		},
		TransactionSlotWait: LatencyAlert{
			RuleHold:  fiveMinutes,
			Window:    window,
			Threshold: 250 * time.Millisecond,
		},
		StreamCancellation: MinimumRateAlert{
			RatioAlert: RatioAlert{
				RuleHold:  fiveMinutes,
				Window:    window,
				Threshold: 0.05,
			},
			Minimum: 20,
		},
		NotificationQueue: SaturationAlert{
			RuleHold:  fiveMinutes,
			Threshold: 0.8,
		},
		ProviderFailureRate: MinimumRateAlert{
			RatioAlert: RatioAlert{
				RuleHold:  fiveMinutes,
				Window:    window,
				Threshold: 0.10,
			},
			Minimum: 10,
		},
		InstanceDown: PresenceAlert{
			RuleHold: RuleHold{
				Enabled: true,
				Hold:    2 * time.Minute,
			},
			ExpectedMetric: "platform_expected_instance_info",
		},
		IdentityCollision: RuleHold{
			Enabled: true,
			Hold:    time.Minute,
		},
	}
}

// validate 业务作用：限制告警权威、采样窗口、各规则阈值和既有通知策略引用。
// 参数说明: 无。
// 返回：全部声明通过时成功，任一非法数值或外部指标名拒绝，不查询平台。
func (a AlertOptions) validate() error {
	if !validExpectedMetric(a.InstanceDown.ExpectedMetric) || !validMilliseconds(a.EvaluationInterval, 10*time.Second, 5*time.Minute) ||
		a.NotificationPolicy != "" && !validIdentifier(a.NotificationPolicy, 128) {
		return ErrInvalid
	}
	minWindow := max(time.Minute, 2*a.EvaluationInterval)
	for _, window := range []time.Duration{
		a.ErrorRate.Window, a.SuccessfulP99.Window, a.AcquireTimeout.Window,
		a.TransactionSlotWait.Window, a.StreamCancellation.Window, a.ProviderFailureRate.Window,
	} {
		if !validMilliseconds(window, minWindow, time.Hour) {
			return ErrInvalid
		}
	}
	for _, hold := range []time.Duration{
		a.ErrorRate.Hold, a.SuccessfulP99.Hold, a.AcquireTimeout.Hold, a.TransactionSlotWait.Hold,
		a.StreamCancellation.Hold, a.ProviderFailureRate.Hold, a.PoolSaturation.Hold,
		a.NotificationQueue.Hold, a.InstanceDown.Hold, a.IdentityCollision.Hold,
	} {
		if !validMilliseconds(hold, 0, time.Hour) {
			return ErrInvalid
		}
	}
	for _, ratio := range []float64{
		a.ErrorRate.Threshold, a.PoolSaturation.Threshold, a.StreamCancellation.Threshold,
		a.NotificationQueue.Threshold, a.ProviderFailureRate.Threshold,
	} {
		if math.IsNaN(ratio) || ratio < 0 || ratio > 1 {
			return ErrInvalid
		}
	}
	if !validMilliseconds(a.SuccessfulP99.Threshold, time.Millisecond, 5*time.Minute) ||
		!validMilliseconds(a.TransactionSlotWait.Threshold, time.Millisecond, 5*time.Minute) {
		return ErrInvalid
	}
	for _, count := range []uint64{a.AcquireTimeout.Threshold, a.StreamCancellation.Minimum, a.ProviderFailureRate.Minimum} {
		if count < 1 || count > 1_000_000 {
			return ErrInvalid
		}
	}
	return nil
}

// validExpectedMetric 业务作用：只接受外部权威提供的库存指标名，阻止配置注入任意查询或使用进程自报代替库存。
// 参数说明：
// - value：外部库存指标的精确名称。
// 返回：合法 Prometheus 指标名判定，实例信息和出口心跳保留给实际运行事实。
func validExpectedMetric(value string) bool {
	if len(value) == 0 || len(value) > 128 || value == "napp_instance_info" || value == "napp_observability_heartbeat_unixtime_seconds" {
		return false
	}
	for index, char := range value {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char == '_' || char == ':' || index > 0 && char >= '0' && char <= '9' {
			continue
		}
		return false
	}
	return true
}
