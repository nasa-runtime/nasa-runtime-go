package namapper_core

// MapperEffectiveLogPolicy 是当前方法实际使用的固定输出策略，不含模板、参数或错误正文。
type MapperEffectiveLogPolicy struct {
	Slow                      *MapperSlowLogConfig
	SlowThresholdMilliseconds uint64
	Error                     *MapperErrorLogConfig
}

// EffectiveMapperLogPolicy 业务作用：读取固定方法的有效慢日志与错误日志策略，供应用诊断解释覆盖结果。
// 参数说明：
// - method：属于原启动目录的实际方法。
// - slow：该实现采用的慢日志策略，可为空。
// - failure：该实现采用的错误日志策略，可为空。
// 返回：独立可修改的配置副本与实际慢阈值。同名异目录策略拒绝，不读取模板或改变许可。
func EffectiveMapperLogPolicy(method MapperMethod, slow *MapperSlowLogPolicy, failure *MapperErrorLogPolicy) (MapperEffectiveLogPolicy, error) {
	if method.catalog == nil || method.index < 0 || method.index >= len(method.catalog.methods) {
		return MapperEffectiveLogPolicy{}, ErrMapperMethodInvalid
	}
	var policy MapperEffectiveLogPolicy
	if slow != nil {
		if slow.state == nil || method.catalog != slow.state.catalog {
			return MapperEffectiveLogPolicy{}, ErrMapperSlowLogPolicyInvalid
		}
		config := slow.state.configs[method.index]
		policy.Slow = &config
		policy.SlowThresholdMilliseconds = slow.state.thresholds[method.index]
	}
	if failure != nil {
		if failure.state == nil || method.catalog != failure.state.catalog {
			return MapperEffectiveLogPolicy{}, ErrMapperErrorLogPolicyInvalid
		}
		config := failure.state.configs[method.index]
		policy.Error = &config
	}
	return policy, nil
}
