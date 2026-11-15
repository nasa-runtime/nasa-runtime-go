package job

import (
	"errors"
	"time"
)

const MaxRuntimeDurationMillis = int64(1<<63-1) / int64(time.Millisecond)

var ErrRuntimeConfig = errors.New("nadis/job: runtime configuration rejected")

type RuntimeConfig struct {
	MinScanIntervalMillis        int64                `json:"min_scan_interval_ms"`
	MaxScanIntervalMillis        int64                `json:"max_scan_interval_ms"`
	ScanBatchSize                int32                `json:"scan_batch_size"`
	ScheduleRTTAllowanceMillis   int64                `json:"schedule_rtt_allowance_ms"`
	NeedRecomputeMaxRetries      int32                `json:"need_recompute_max_retries"`
	ExecutorCapacity             int32                `json:"executor_capacity"`
	HandlerCapacity              int32                `json:"handler_capacity"`
	LeaseMillis                  int64                `json:"lease_ms"`
	LeaseRenewMillis             int64                `json:"lease_renew_ms"`
	RenewRTTAllowanceMillis      int64                `json:"renew_rtt_allowance_ms"`
	ClockDriftAllowanceMillis    int64                `json:"clock_drift_allowance_ms"`
	MaxToleratedGCPauseMillis    int64                `json:"max_tolerated_gc_pause_ms"`
	VisibilityTimeoutMillis      int64                `json:"visibility_timeout_ms"`
	HeartbeatMillis              int64                `json:"heartbeat_ms"`
	ExecutorExpireMillis         int64                `json:"executor_expire_ms"`
	XAutoClaimMinIdleMillis      int64                `json:"xautoclaim_min_idle_ms"`
	RegistryGCGraceMillis        int64                `json:"registry_gc_grace_ms"`
	MaxRunDurationMillis         int64                `json:"max_run_duration_ms"`
	MaxResultSummaryBytes        int32                `json:"max_result_summary_bytes"`
	MaxDispatchAttempts          int32                `json:"max_dispatch_attempts"`
	MaxSerialBacklog             int32                `json:"max_serial_backlog"`
	SerialOverflowPolicy         SerialOverflowPolicy `json:"serial_overflow_policy"`
	ReadyMaxWakeups              int32                `json:"ready_max_wakeups"`
	FanoutCapacityWaitMillis     int64                `json:"fanout_capacity_wait_ms"`
	FanoutMaxAssignments         int32                `json:"fanout_max_assignments"`
	NodeUnreadyEvidenceCount     int32                `json:"node_unready_evidence_count"`
	RunRetentionMillis           int64                `json:"run_retention_ms"`
	CompletionRetentionMillis    int64                `json:"completion_retention_ms"`
	TombstoneRetentionMillis     int64                `json:"tombstone_retention_ms"`
	FanoutMaxMembers             int32                `json:"fanout_max_members"`
	FanoutDeliveryBatchSize      int32                `json:"fanout_delivery_batch_size"`
	FanoutCreateTimeoutMillis    int64                `json:"fanout_create_timeout_ms"`
	FanoutMaxWaitMillis          int64                `json:"fanout_max_wait_ms"`
	FanoutRetentionMillis        int64                `json:"fanout_retention_ms"`
	FanoutCleanupBatchSize       int32                `json:"fanout_cleanup_batch_size"`
	MaxParameterBytes            int32                `json:"max_parameter_bytes"`
	MaxCatchUpRuns               int32                `json:"max_catch_up_runs"`
	MaxCatchUpWindowMillis       int64                `json:"max_catch_up_window_ms"`
	FanoutMaxTotalParameterBytes int32                `json:"fanout_max_total_parameter_bytes"`
	CompletionMaxLen             int64                `json:"completion_max_len"`
	CompletionTrimBatchSize      int32                `json:"completion_trim_batch_size"`
	JSONDefaultTyping            bool                 `json:"json_default_typing"`
}

// DefaultRuntimeConfig 业务作用：提供与共同运行参数对应的保守容量、租约、可见性、保留与Fanout声明，不启动后台责任。
// 参数说明: 无。
// 返回：满足安全关系的独立标量配置，布局与来源仍须由原Layout提供，不隐式接线客户端或节点身份。
func DefaultRuntimeConfig() RuntimeConfig {
	return RuntimeConfig{
		MinScanIntervalMillis:        50,
		MaxScanIntervalMillis:        30000,
		ScanBatchSize:                100,
		ScheduleRTTAllowanceMillis:   100,
		NeedRecomputeMaxRetries:      3,
		ExecutorCapacity:             128,
		HandlerCapacity:              8,
		LeaseMillis:                  30000,
		LeaseRenewMillis:             10000,
		RenewRTTAllowanceMillis:      1000,
		ClockDriftAllowanceMillis:    1000,
		MaxToleratedGCPauseMillis:    1000,
		VisibilityTimeoutMillis:      60000,
		HeartbeatMillis:              10000,
		ExecutorExpireMillis:         30000,
		XAutoClaimMinIdleMillis:      30000,
		RegistryGCGraceMillis:        3600000,
		MaxRunDurationMillis:         3600000,
		MaxResultSummaryBytes:        4096,
		MaxDispatchAttempts:          20,
		MaxSerialBacklog:             1000,
		SerialOverflowPolicy:         SerialOverflowSkipOldest,
		ReadyMaxWakeups:              3,
		FanoutCapacityWaitMillis:     10000,
		FanoutMaxAssignments:         5,
		NodeUnreadyEvidenceCount:     3,
		RunRetentionMillis:           604800000,
		CompletionRetentionMillis:    604800000,
		TombstoneRetentionMillis:     604800000,
		FanoutMaxMembers:             512,
		FanoutDeliveryBatchSize:      64,
		FanoutCreateTimeoutMillis:    60000,
		FanoutMaxWaitMillis:          1800000,
		FanoutRetentionMillis:        604800000,
		FanoutCleanupBatchSize:       100,
		MaxParameterBytes:            65536,
		MaxCatchUpRuns:               50,
		MaxCatchUpWindowMillis:       3600000,
		FanoutMaxTotalParameterBytes: 16 * 1024 * 1024,
		CompletionMaxLen:             100000,
		CompletionTrimBatchSize:      1000,
		JSONDefaultTyping:            false,
	}
}

// Validate 业务作用：在建立连接或发布运行参数声明前校验本地可表示范围与共同安全不等式，防止溢出或失权窗口被参数确认掩盖。
// 参数说明: 无。
// 返回：全部门禁成立时nil；预算、枚举、JSON类型开关或时间关系不成立时固定ErrRuntimeConfig，不产生外部副作用。
func (config RuntimeConfig) Validate() error {
	for _, value := range []int64{
		config.MinScanIntervalMillis,
		config.MaxScanIntervalMillis,
		config.LeaseMillis,
		config.LeaseRenewMillis,
		config.VisibilityTimeoutMillis,
		config.HeartbeatMillis,
		config.ExecutorExpireMillis,
		config.XAutoClaimMinIdleMillis,
		config.RegistryGCGraceMillis,
		config.MaxRunDurationMillis,
		config.FanoutCapacityWaitMillis,
		config.RunRetentionMillis,
		config.CompletionRetentionMillis,
		config.TombstoneRetentionMillis,
		config.FanoutCreateTimeoutMillis,
		config.FanoutMaxWaitMillis,
		config.FanoutRetentionMillis,
		config.MaxCatchUpWindowMillis,
	} {
		// 毫秒转Go计时器或TTL时必须可表示，拒绝大数而不是窄化后声明另一套时间关系。
		if value <= 0 || value > MaxRuntimeDurationMillis {
			return ErrRuntimeConfig
		}
	}
	for _, value := range []int64{
		config.ScheduleRTTAllowanceMillis,
		config.RenewRTTAllowanceMillis,
		config.ClockDriftAllowanceMillis,
		config.MaxToleratedGCPauseMillis,
	} {
		if value < 0 || value > MaxRuntimeDurationMillis {
			return ErrRuntimeConfig
		}
	}
	for _, value := range []int32{
		config.ScanBatchSize,
		config.NeedRecomputeMaxRetries,
		config.ExecutorCapacity,
		config.HandlerCapacity,
		config.MaxResultSummaryBytes,
		config.MaxDispatchAttempts,
		config.MaxSerialBacklog,
		config.FanoutMaxAssignments,
		config.FanoutMaxMembers,
		config.FanoutDeliveryBatchSize,
		config.FanoutCleanupBatchSize,
		config.MaxParameterBytes,
		config.MaxCatchUpRuns,
		config.FanoutMaxTotalParameterBytes,
		config.CompletionTrimBatchSize,
	} {
		if value <= 0 {
			return ErrRuntimeConfig
		}
	}
	if _, err := config.SerialOverflowPolicy.WireName(); err != nil {
		return ErrRuntimeConfig
	}
	// JSON动态类型入口必须保持关闭，参数确认不能开放载荷所禁止的按类型名解码能力。
	if config.JSONDefaultTyping || config.HandlerCapacity > config.ExecutorCapacity ||
		config.ReadyMaxWakeups < 0 || config.NodeUnreadyEvidenceCount <= 1 || config.CompletionMaxLen <= 0 ||
		config.CompletionMaxLen > MaxPersistentInteger || config.MaxParameterBytes > MaxPayloadBytes {
		return ErrRuntimeConfig
	}
	if config.MaxScanIntervalMillis < config.MinScanIntervalMillis ||
		config.FanoutDeliveryBatchSize > config.FanoutMaxMembers ||
		config.MaxParameterBytes > config.FanoutMaxTotalParameterBytes {
		return ErrRuntimeConfig
	}
	// 完整创建和等待窗口必须先于注册表回收，Completion保留覆盖根仍有合法责任的整个等待期。
	if config.FanoutMaxWaitMillis <= config.FanoutCreateTimeoutMillis ||
		config.RegistryGCGraceMillis <= config.FanoutMaxWaitMillis ||
		config.CompletionRetentionMillis < config.FanoutMaxWaitMillis {
		return ErrRuntimeConfig
	}
	// 租约覆盖两次续期和停顿，同时为RTT与漂移留出保守余量；所有输入已受毫秒范围约束。
	if config.LeaseMillis <= 2*config.LeaseRenewMillis+config.MaxToleratedGCPauseMillis ||
		config.RenewRTTAllowanceMillis+config.ClockDriftAllowanceMillis >= config.LeaseMillis/3 ||
		config.VisibilityTimeoutMillis < 2*config.LeaseMillis ||
		config.ExecutorExpireMillis < 2*config.HeartbeatMillis {
		return ErrRuntimeConfig
	}
	// PEL接管在扫描之后、可见性超时之前，禁止重复推进和重领路径以相反的截止顺序竞争同一Run。
	if config.MinScanIntervalMillis >= config.XAutoClaimMinIdleMillis ||
		config.XAutoClaimMinIdleMillis >= config.VisibilityTimeoutMillis {
		return ErrRuntimeConfig
	}
	return nil
}
