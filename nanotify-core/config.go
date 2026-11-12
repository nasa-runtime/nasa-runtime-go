package nanotify_core

type DispatcherConfig struct {
	QueueCapacity                    int
	MaxInFlight                      int
	DeliveryTimeoutMilliseconds      uint64
	ShutdownDrainTimeoutMilliseconds uint64
	MaxAttempts                      int
	RetryInitialBackoffMilliseconds  uint64
	RetryMaxBackoffMilliseconds      uint64
}

type ConfigError struct {
	field string
}

// DefaultDispatcherConfig 业务作用：为宿主通知队列与投递设置有限的资源、总期限和安全重试预算。
// 参数说明: 无。
// 返回：512队列、4并发、3000毫秒投递与排干、一次尝试、250至2000毫秒退避，不创建运行资源。
func DefaultDispatcherConfig() DispatcherConfig {
	return DispatcherConfig{
		QueueCapacity:                    512,
		MaxInFlight:                      4,
		DeliveryTimeoutMilliseconds:      3000,
		ShutdownDrainTimeoutMilliseconds: 3000,
		MaxAttempts:                      1,
		RetryInitialBackoffMilliseconds:  250,
		RetryMaxBackoffMilliseconds:      2000,
	}
}

// Validate 业务作用：在分配通知资源或调用渠道前校验整份宿主预算，不允许无限队列、投递或重试。
// 参数说明: 无。
// 返回：全部范围一致时nil；首个非法字段仅报告固定配置路径，不显示配置值或创建部分资源。
func (c DispatcherConfig) Validate() error {
	for _, check := range []struct {
		valid bool
		field string
	}{
		{
			c.QueueCapacity >= 1 && c.QueueCapacity <= 65536,
			"dispatcher.queue_capacity",
		},
		{
			c.MaxInFlight >= 1 && c.MaxInFlight <= 32,
			"dispatcher.max_in_flight",
		},
		{
			c.DeliveryTimeoutMilliseconds >= 100 && c.DeliveryTimeoutMilliseconds <= 30000,
			"dispatcher.delivery_timeout_ms",
		},
		{
			c.ShutdownDrainTimeoutMilliseconds <= 30000,
			"dispatcher.shutdown_drain_timeout_ms",
		},
		{
			c.MaxAttempts >= 1 && c.MaxAttempts <= 5,
			"dispatcher.max_attempts",
		},
		{
			c.RetryInitialBackoffMilliseconds >= 50 && c.RetryInitialBackoffMilliseconds <= 5000,
			"dispatcher.retry_initial_backoff_ms",
		},
		{
			c.RetryMaxBackoffMilliseconds >= c.RetryInitialBackoffMilliseconds && c.RetryMaxBackoffMilliseconds <= 10000,
			"dispatcher.retry_max_backoff_ms",
		},
	} {
		if !check.valid {
			return &ConfigError{field: check.field}
		}
	}
	return nil
}

// Error 业务作用：只展示固定通知配置路径，不将配置值写入普通诊断。
// 参数说明: 无。
// 返回：固定前缀及受控字段路径，零值仅展示固定前缀。
func (e ConfigError) Error() string {
	return "invalid notification configuration: " + e.field
}

// Field 业务作用：让宿主定位通知配置的固定拒绝字段，不解析错误正文。
// 参数说明: 无。
// 返回：构造时选定的静态字段路径，零值为空，不包含用户输入。
func (e ConfigError) Field() string {
	return e.field
}

// GoString 业务作用：详细格式化配置失败也不暴露预算值或配置材料。
// 参数说明: 无。
// 返回：与普通错误相同的安全摘要。
func (e ConfigError) GoString() string {
	return e.Error()
}
