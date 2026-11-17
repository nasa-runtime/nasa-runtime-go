package job

import "log/slog"

type FanoutAbsentCreationCancelFinalizationResultDescription struct {
	Code             FanoutCancelFinalizationCode
	State            FanoutRootState `json:"State,omitempty"`
	ShardTotal       int32
	AbsentRegistered int32
	ProtectedAt      int64
	FinishedAt       int64
	ExpireAt         int64
	CompletionID     string
	RedisNow         int64
}

type FanoutAbsentCreationCancelFinalizationResult struct {
	description *FanoutAbsentCreationCancelFinalizationResultDescription
	confirmed   *fanoutAbsentCreationCancelFinalizationRequestState
}

// Description 业务作用：交付独立整桶缺席取消的最终结果，保留原屏障与真实最终发布的私有关联。
// 参数说明: 无。
// 返回：完整值副本；确定拒绝只有Code，空句柄返回共同最终发布Unknown。不将独立缺席数变为物理取消计数，也不完成普通根、对账或清除旧未知。
func (r *FanoutAbsentCreationCancelFinalizationResult) Description() (FanoutAbsentCreationCancelFinalizationResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutAbsentCreationCancelFinalizationResultDescription{}, ErrFanoutCancelFinalizationUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持最终事件、原屏障身份和固定期限私有。
// 参数说明: 无。
// 返回：固定最终结果类别。
func (r FanoutAbsentCreationCancelFinalizationResult) String() string {
	return "job.FanoutAbsentCreationCancelFinalizationResult"
}

// GoString 业务作用：详细格式化不隐式展开独立创建控制材料。
// 参数说明: 无。
// 返回：固定最终结果类别。
func (r FanoutAbsentCreationCancelFinalizationResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不交付原身份、意图、完成事件或时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不形成普通根完成或清理权威。
func (r FanoutAbsentCreationCancelFinalizationResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
