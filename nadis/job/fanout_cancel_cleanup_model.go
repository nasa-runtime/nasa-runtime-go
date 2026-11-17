package job

import "log/slog"

type FanoutCancelCleanupProofDescription struct {
	Code                FanoutCancelReconciliationCode
	RequestIntentDigest string
	Confirmation        FanoutCancelReconciliationResultDescription
	RetentionElapsed    bool
}

type FanoutCancelCleanupProof struct {
	description *FanoutCancelCleanupProofDescription
	request     *fanoutCancelCleanupRequestState
}

// Description 业务作用：显式交付当前完整标记及原保留截止的观察，副本不授予当前删除或清旧未知的权威。
// 参数说明: 无。
// 返回：独立值副本；确定拒绝仅Code，空句柄拒绝。RetentionElapsed只比较真实桶时刻与固定expireAt，不代表游标、目标或共享inbox已通过清理门禁。
func (p *FanoutCancelCleanupProof) Description() (FanoutCancelCleanupProofDescription, error) {
	if p == nil || p.description == nil {
		return FanoutCancelCleanupProofDescription{}, ErrFanoutCancelCleanupRead
	}
	return *p.description, nil
}

// String 业务作用：默认格式化保持当前标记、原清理意图和控制坐标私有。
// 参数说明: 无。
// 返回：固定清理观察类别。
func (p FanoutCancelCleanupProof) String() string {
	return "job.FanoutCancelCleanupProof"
}

// GoString 业务作用：详细格式化仍不展开清理观察的原责任链。
// 参数说明: 无。
// 返回：固定证据类别。
func (p FanoutCancelCleanupProof) GoString() string {
	return p.String()
}

// LogValue 业务作用：结构日志不隐式记录原意图、标记时刻或摘要。
// 参数说明: 无。
// 返回：固定字符串属性，不发布清理状态。
func (p FanoutCancelCleanupProof) LogValue() slog.Value {
	return slog.StringValue(p.String())
}
