package naauthz

import "log/slog"

// String 业务作用：默认格式化不展开认证身份、租户或已授予scope。
// 参数说明: 无。
// 返回：固定类型摘要，不构成授权结果的替代证据。
func (v Principal) String() string {
	return "naauthz.Principal"
}

// GoString 业务作用：详细格式化同样保持认证身份、租户或已授予scope私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v Principal) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历认证身份、租户或已授予scope。
// 参数说明: 无。
// 返回：固定类型摘要，不触发业务裁决或IO。
func (v Principal) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开路由策略或required scope。
// 参数说明: 无。
// 返回：固定类型摘要，不构成授权结果的替代证据。
func (v PolicySet) String() string {
	return "naauthz.PolicySet"
}

// GoString 业务作用：详细格式化同样保持路由策略或required scope私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v PolicySet) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历路由策略或required scope。
// 参数说明: 无。
// 返回：固定类型摘要，不触发业务裁决或IO。
func (v PolicySet) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开原策略、豁免或策略代次材料。
// 参数说明: 无。
// 返回：固定类型摘要，不构成授权结果的替代证据。
func (v DecisionSnapshot) String() string {
	return "naauthz.DecisionSnapshot"
}

// GoString 业务作用：详细格式化同样保持原策略、豁免或策略代次材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v DecisionSnapshot) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历原策略、豁免或策略代次材料。
// 参数说明: 无。
// 返回：固定类型摘要，不触发业务裁决或IO。
func (v DecisionSnapshot) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开缺失scope列表或业务请求材料。
// 参数说明: 无。
// 返回：固定类型摘要，不构成授权结果的替代证据。
func (v Decision) String() string {
	return "naauthz.Decision"
}

// GoString 业务作用：详细格式化同样保持缺失scope列表或业务请求材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v Decision) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历缺失scope列表或业务请求材料。
// 参数说明: 无。
// 返回：固定类型摘要，不触发业务裁决或IO。
func (v Decision) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：把封闭拒绝原因映射为固定诊断词表，不输出主体或scope材料。
// 参数说明: 无。
// 返回：固定原因标签；未识别数值为unknown，不据此授予权限。
func (r DenyReason) String() string {
	switch r {
	case DenyNone:
		return "none"
	case DenyInvalidSnapshot:
		return "invalid_snapshot"
	case DenyInvalidRoute:
		return "invalid_route"
	case DenyMissingRequiredScopes:
		return "missing_required_scopes"
	case DenyNoMatchingScope:
		return "no_matching_scope"
	case DenyUnmatchedRoute:
		return "unmatched_route"
	default:
		return "unknown"
	}
}

// String 业务作用：为显式未命中政策提供固定配置与观测词表。
// 参数说明: 无。
// 返回：permit、observe或deny；未知数值返回unknown，不作缺省转换。
func (p UnmatchedRoutePolicy) String() string {
	switch p {
	case UnmatchedPermit:
		return "permit"
	case UnmatchedObserve:
		return "observe"
	case UnmatchedDeny:
		return "deny"
	default:
		return "unknown"
	}
}

// String 业务作用：默认格式化不展开策略、路由合同或当前授权材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v PolicyRegistry) String() string {
	return "naauthz.PolicyRegistry"
}

// GoString 业务作用：详细格式化同样保持策略、路由合同或当前授权材料私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v PolicyRegistry) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历策略、路由合同或当前授权材料。
// 参数说明: 无。
// 返回：固定类型摘要，不执行策略读取或发布。
func (v PolicyRegistry) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开违规路由证据。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v CoverageFailure) String() string {
	return "naauthz.CoverageFailure"
}

// GoString 业务作用：详细格式化同样保持违规路由证据私有。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v CoverageFailure) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历违规路由证据。
// 参数说明: 无。
// 返回：固定类型摘要，不执行策略读取或发布。
func (v CoverageFailure) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开原请求主体、策略与对象授权材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v RequestSecurityContext) String() string {
	return "naauthz.RequestSecurityContext"
}

// GoString 业务作用：详细格式化同样保留原请求主体、策略与对象授权材料的私有边界。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v RequestSecurityContext) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历原请求主体、策略与对象授权材料。
// 参数说明: 无。
// 返回：固定摘要，不执行授权或IO。
func (v RequestSecurityContext) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开主体、对象、动作或策略代次。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v ObjectAuthorizationRequest) String() string {
	return "naauthz.ObjectAuthorizationRequest"
}

// GoString 业务作用：详细格式化同样保留主体、对象、动作或策略代次的私有边界。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v ObjectAuthorizationRequest) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历主体、对象、动作或策略代次。
// 参数说明: 无。
// 返回：固定摘要，不执行授权或IO。
func (v ObjectAuthorizationRequest) LogValue() slog.Value {
	return slog.StringValue(v.String())
}

// String 业务作用：默认格式化不展开provider及实际调用材料。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v ObjectAuthorizationOwner) String() string {
	return "naauthz.ObjectAuthorizationOwner"
}

// GoString 业务作用：详细格式化同样保留provider及实际调用材料的私有边界。
// 参数说明: 无。
// 返回：固定类型摘要。
func (v ObjectAuthorizationOwner) GoString() string {
	return v.String()
}

// LogValue 业务作用：结构化日志不遍历provider及实际调用材料。
// 参数说明: 无。
// 返回：固定摘要，不执行授权或IO。
func (v ObjectAuthorizationOwner) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
