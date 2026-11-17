package job

import "log/slog"

type FanoutCreatingCancelResultDescription struct {
	Code             FanoutCancelApplyCode
	BatchIndex       int32
	Start            int32
	Count            int32
	Cancelled        int32
	AbsentRegistered int32
	AlreadyCancelled int32
	AppliedAt        int64
	NextWatchAt      int64
	RedisNow         int64
}

type FanoutCreatingCancelResult struct {
	description *FanoutCreatingCancelResultDescription
}

// Description 业务作用：交付本批真实物理取消和独立缺席登记数量，不把缺席记账解释为物理成员终态。
// 参数说明: 无。
// 返回：完整值副本；确定拒绝只有Code，空句柄拒绝。根仍CANCELLING，不证明旧业务已退出、不完成普通根或授予最终化及回收权。
func (r *FanoutCreatingCancelResult) Description() (FanoutCreatingCancelResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCreatingCancelResultDescription{}, ErrFanoutCancelApplyUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持创建取消的范围、身份、时刻及控制材料私有。
// 参数说明: 无。
// 返回：固定创建取消回执类别。
func (r FanoutCreatingCancelResult) String() string {
	return "job.FanoutCreatingCancelResult"
}

// GoString 业务作用：详细格式化不展开创建取消回执材料。
// 参数说明: 无。
// 返回：固定回执类别。
func (r FanoutCreatingCancelResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不隐式记录业务身份、取消原因、范围或时刻。
// 参数说明: 无。
// 返回：固定字符串属性，不形成最终化或清理权。
func (r FanoutCreatingCancelResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
