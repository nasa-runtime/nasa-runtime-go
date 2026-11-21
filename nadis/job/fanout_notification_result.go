package job

import "log/slog"

// Description 业务作用：显式交付通知处理的已知阶段，等待提示不被解释为已经取得执行权。
// 参数说明: 无。
// 返回：独立标量副本；空结果拒绝。Accepted仅表示本调用获得完整接收回执，Observed不等于持续在线或已经调用业务。
func (r *FanoutNotificationResult) Description() (FanoutNotificationResultDescription, error) {
	if r == nil || r.description.Code == "" {
		return FanoutNotificationResultDescription{}, ErrFanoutNotificationConsumer
	}
	return r.description, nil
}

// Acceptance 业务作用：保留本通知实际取得的完整接收事实，使后续读取、取消或业务失败不抹去原回执。
// 参数说明: 无。
// 返回：实际接收回执的独立wrapper；未提交接收或没有完整回执时nil、nil，空通知结果拒绝，不推断旧接收来自本调用。
func (r *FanoutNotificationResult) Acceptance() (*FanoutAcceptResult, error) {
	if _, err := r.Description(); err != nil {
		return nil, err
	}
	if r.accept == nil {
		return nil, nil
	}
	value := *r.accept
	return &value, nil
}

// Deferral 业务作用：显式交付本通知因真实业务满载得到的CONTINUE回执，不把等待或重复当作持久延后。
// 参数说明: 无。
// 返回：实际容量回执的独立wrapper，无完整延后回执为nil、nil；空通知结果拒绝，不清除任何未决。
func (r *FanoutNotificationResult) Deferral() (*FanoutCapacityDeferResult, error) {
	if _, err := r.Description(); err != nil {
		return nil, err
	}
	if r.capacity == nil {
		return nil, nil
	}
	value := *r.capacity
	return &value, nil
}

// Execution 业务作用：交付内部受管执行器已经确认的领取、调用及完成事实，不因父阶段错误伪造或丢失回执。
// 参数说明: 无。
// 返回：原已知执行结果及各独立wrapper，未尝试业务时为零值；空通知结果拒绝。结果存在不表示业务安全点仍开放。
func (r *FanoutNotificationResult) Execution() (FanoutHandlerExecutionResult, error) {
	if _, err := r.Description(); err != nil {
		return FanoutHandlerExecutionResult{}, err
	}
	value := r.execution
	if value.Start != nil {
		copied := *value.Start
		value.Start = &copied
	}
	if value.Finish != nil {
		copied := *value.Finish
		value.Finish = &copied
	}
	if value.Outcome != nil {
		copied := *value.Outcome
		value.Outcome = &copied
	}
	return value, nil
}

// String 业务作用：默认格式化不展开等待时刻、业务结果或通知控制。
// 参数说明: 无。
// 返回：固定结果类别，不读取持久状态。
func (r FanoutNotificationResult) String() string {
	return "job.FanoutNotificationResult"
}

// GoString 业务作用：详细格式化仍保持部分回执和通知材料私有。
// 参数说明: 无。
// 返回：固定结果类别。
func (r FanoutNotificationResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动记录时刻、领取或业务结果。
// 参数说明: 无。
// 返回：固定字符串属性，显式描述和回执须由宿主另行读取。
func (r FanoutNotificationResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
