package job

import "log/slog"

type FanoutCreatingCancelFinalizationResultDescription struct {
	Code              FanoutCancelFinalizationCode
	State             FanoutRootState `json:"State,omitempty"`
	ShardTotal        int32
	PhysicalCancelled int32
	AbsentRegistered  int32
	BatchCount        int32
	LedgerDigest      string
	FinishedAt        int64
	ExpireAt          int64
	CompletionID      string
	RedisNow          int64
}

type FanoutCreatingCancelFinalizationResult struct {
	description *FanoutCreatingCancelFinalizationResultDescription
	confirmed   *fanoutCreatingCancelFinalizationRequestState
}

// Description 业务作用：交付独立创建取消最终确认，保留真实物理取消与独立缺席的区别及原事件和期限。
// 参数说明: 无。
// 返回：完整值副本；确定拒绝只有Code，空句柄拒绝。桶终态不完成普通根、不标记对账或证明旧业务真实退出，也不清除节点旧未知。
func (r *FanoutCreatingCancelFinalizationResult) Description() (FanoutCreatingCancelFinalizationResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCreatingCancelFinalizationResultDescription{}, ErrFanoutCancelFinalizationUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持创建取消根、账本、原事件及固定时刻私有。
// 参数说明: 无。
// 返回：固定创建取消最终回执类别。
func (r FanoutCreatingCancelFinalizationResult) String() string {
	return "job.FanoutCreatingCancelFinalizationResult"
}

// GoString 业务作用：详细格式化不展开创建取消的最终控制材料。
// 参数说明: 无。
// 返回：固定回执类别。
func (r FanoutCreatingCancelFinalizationResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式交付身份、完成事件、账本摘要或固定期限。
// 参数说明: 无。
// 返回：固定字符串属性，不授予普通根完成或清理权。
func (r FanoutCreatingCancelFinalizationResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
