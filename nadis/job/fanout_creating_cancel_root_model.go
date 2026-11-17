package job

import "log/slog"

type FanoutCreatingCancelRootResultDescription = FanoutRootCancelResultDescription

type FanoutCreatingCancelRootResult struct {
	description *FanoutCreatingCancelRootResultDescription
	confirmed   *fanoutCreatingCancelRootConfirmation
}

type fanoutCreatingCancelRootConfirmation struct {
	request   *fanoutCreatingCancelRootRequestState
	beginning *fanoutBeginRequestState
	intent    string
}

// Description 业务作用：交付独立创建取消的普通根完成及有界交接结果，保留其自身私有责任来源。
// 参数说明: 无。
// 返回：共同普通根结果的完整值副本；确定拒绝只有Code及明确桶拒绝码，空句柄拒绝。结果不标记对账、删除桶数据或清除Node旧未知，也不证明旧业务实际退出。
func (r *FanoutCreatingCancelRootResult) Description() (FanoutCreatingCancelRootResultDescription, error) {
	if r == nil || r.description == nil {
		return FanoutCreatingCancelRootResultDescription{}, ErrFanoutRootCancelUnknown
	}
	return *r.description, nil
}

// String 业务作用：默认格式化保持独立创建取消普通根、完成事件和交接身份私有。
// 参数说明: 无。
// 返回：固定普通根收尾类别。
func (r FanoutCreatingCancelRootResult) String() string {
	return "job.FanoutCreatingCancelRootResult"
}

// GoString 业务作用：详细格式化不展开普通根控制材料和后继身份。
// 参数说明: 无。
// 返回：固定收尾类别。
func (r FanoutCreatingCancelRootResult) GoString() string {
	return r.String()
}

// LogValue 业务作用：结构日志不自动交付根、完成事件、时间及后继执行身份。
// 参数说明: 无。
// 返回：固定字符串属性，不授予对账、清理或清除旧未决的权威。
func (r FanoutCreatingCancelRootResult) LogValue() slog.Value {
	return slog.StringValue(r.String())
}
