package job

import "log/slog"

type FanoutCancelReconciliationRootProofDescription struct {
	Code                FanoutRootCancelCode
	RequestIntentDigest string
	RedisNow            int64
	HandoffDigest       string
}

type FanoutCancelReconciliationRootProof struct {
	description *FanoutCancelReconciliationRootProofDescription
	request     *fanoutCancelReconciliationRequestState
}

// Description 业务作用：交付对账前普通根持久完成事实的当前只读结果，不把观察变为桶回收或执行权威。
// 参数说明: 无。
// 返回：完整值副本；确定拒绝仅Code，空句柄拒绝。成功保留原请求摘要、当前时刻及实际交接见证摘要，不证明旧业务真实退出或清除未知。
func (p *FanoutCancelReconciliationRootProof) Description() (FanoutCancelReconciliationRootProofDescription, error) {
	if p == nil || p.description == nil {
		return FanoutCancelReconciliationRootProofDescription{}, ErrFanoutCancelReconciliationRead
	}
	return *p.description, nil
}

// String 业务作用：默认格式化保持原根身份、对账意图和交接见证摘要私有。
// 参数说明: 无。
// 返回：固定普通根只读证据类别。
func (p FanoutCancelReconciliationRootProof) String() string {
	return "job.FanoutCancelReconciliationRootProof"
}

// GoString 业务作用：详细格式化仍不展开对账所用的当前持久材料。
// 参数说明: 无。
// 返回：固定证据类别。
func (p FanoutCancelReconciliationRootProof) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式交付当前观察时刻、原完成意图或见证材料。
// 参数说明: 无。
// 返回：固定字符串属性，不标记对账或开放清理。
func (p FanoutCancelReconciliationRootProof) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
