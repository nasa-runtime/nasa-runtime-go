package job

import "log/slog"

type FanoutAbsentCreationCancelResultDescription struct {
	Code            FanoutCancelCode
	RootRefusalCode FanoutRootPrepareCode `json:"RootRefusalCode,omitempty"`
	State           FanoutRootState       `json:"State,omitempty"`
	ShardTotal      int32
	ObservedAbsent  int32
	ProtectedAt     int64
	NextWatchAt     int64
	RedisNow        int64
}

type FanoutAbsentCreationCancelResult struct {
	description *FanoutAbsentCreationCancelResultDescription
	confirmed   *fanoutAbsentCreationCancelRequestState
}

// Description 业务作用：交付整桶缺席取消屏障的完整结果，不将当前缺席或保护状态转换为普通根完成证明。
// 参数说明: 无。
// 返回：完整值副本，普通根拒绝另保留RootRefusalCode；空句柄返回共同取消Unknown。成功不清除旧未知、不生成分片终态或取得清理权。
func (r *FanoutAbsentCreationCancelResult) Description() (FanoutAbsentCreationCancelResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutAbsentCreationCancelResultDescription{}, ErrFanoutCancelUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持屏障的批次、原权威及观察时刻私有。
// 参数说明: 无。
// 返回：固定屏障结果类别。
func (r FanoutAbsentCreationCancelResult) String() string {
	return "job.FanoutAbsentCreationCancelResult"
}

// GoString 业务作用：详细格式化不展开原创建控制材料。
// 参数说明: 无。
// 返回：固定屏障结果类别。
func (r FanoutAbsentCreationCancelResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式交付原身份、原因、摘要或时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不形成完成或清理权威。
func (r FanoutAbsentCreationCancelResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
