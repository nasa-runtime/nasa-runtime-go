package napp

import (
	"context"
	"log/slog"

	"nasa/naml"
)

// Version 业务作用：提供请求固定的期望配置版本，不查询后续全局发布。
// 参数说明: 无。
// 返回：固定正版本，nil或零值返回0；期望版本不等于所有目标的实际应用版本。
func (v *ConfigReadView) Version() uint64 {
	if v == nil {
		return 0
	}
	return v.view.Snapshot().Version()
}

// Lookup 业务作用：读取与请求材料同代的普通配置子树，不重新求值或自动解释秘密引用。
// 参数说明：
// - ctx：沿naml子树复制的取消和期限。
// - path：确切配置路径，空串表示根，沿原求值结果预算。
// 返回：独立值和存在性，缺失与null不同；即使材料作用域退出仍可读取固定普通配置，不取得新的材料资格。
func (v *ConfigReadView) Lookup(ctx context.Context, path string) (any, bool, error) {
	var snapshot *ConfigSnapshot
	if v != nil {
		snapshot = v.view.Snapshot()
	}
	return snapshot.Lookup(ctx, path)
}

// BindSection 业务作用：把请求固定配置段绑定到业务类型，避免字段读取之间切换期望版本。
// 参数说明：
// - ctx：复制和类型绑定过程的取消与期限。
// - path：确切配置段路径，空串表示根，缺失段明确拒绝。
// - binder：宿主固定类型策略与目标预算的绑定器。
// - target：宿主独占的非nil目标指针，成功才替换。
// 返回：沿原ConfigSnapshot绑定报告与失败语义；不复制秘密材料，不解释secret://字符串。
func (v *ConfigReadView) BindSection(ctx context.Context, path string, binder *naml.Binder, target any) (naml.BindReport, error) {
	var snapshot *ConfigSnapshot
	if v != nil {
		snapshot = v.view.Snapshot()
	}
	return snapshot.BindSection(ctx, path, binder, target)
}

// CopySecret 业务作用：从当前请求作用域取得同代独立材料副本，保存请求视图不能延长退役资格。
// 参数说明：
// - ctx：材料复制前后的取消与期限，不抢占同步复制或日志。
// - id：nasecret确切材料身份，不从普通配置推导授权或重新访问来源。
// 返回：命中返回独立字节和true，正常缺失为nil、false、nil；过期作用域拒绝，副本由调用方清除。
func (v *ConfigReadView) CopySecret(ctx context.Context, id string) ([]byte, bool, error) {
	if v == nil || v.reader == nil {
		observeConfigViewOwner(1, false, ErrConfigViewInvalid)
		return nil, false, ErrConfigViewInvalid
	}
	return v.reader.Copy(ctx, id)
}

// Status 业务作用：读取与本请求期望配置同时冻结的单个目标实际应用结论。
// 参数说明：
// - target：稳定目标名，非法或未登记视为不存在。
// 返回：独立状态及存在性，不推断缺失目标成功，不查询后续发布。
func (v *ConfigReadView) Status(target string) (ReloadStatus, bool) {
	if v == nil {
		return ReloadStatus{}, false
	}
	return v.view.Status(target)
}

// Statuses 业务作用：提供本请求固定的完整目标状态副本，便于业务解释部分应用与重启要求。
// 参数说明: 无。
// 返回：最多1024项独立状态表，nil或零值返回nil；目标名可能敏感，不应直接记录日志。
func (v *ConfigReadView) Statuses() map[string]ReloadStatus {
	if v == nil {
		return nil
	}
	return v.view.Statuses()
}

// String 业务作用：避免请求视图的默认格式化展开配置、目标名或秘密材料。
// 参数说明: 无。
// 返回：固定类型名称。
func (v ConfigReadView) String() string {
	return "napp.ConfigReadView"
}

// GoString 业务作用：保持详细格式化中的请求材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (v ConfigReadView) GoString() string {
	return v.String()
}

// LogValue 业务作用：阻止结构化日志遍历请求视图。
// 参数说明: 无。
// 返回：固定类型文本。
func (v ConfigReadView) LogValue() slog.Value {
	return slog.StringValue(v.String())
}
