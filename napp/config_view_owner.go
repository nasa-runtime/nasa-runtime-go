package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/nasecret"
)

// ConfigViewOwner 为一代配置和目标状态保留独立材料，以显式请求作用域确定材料退役边界。
// 只接管自身材料副本；不取得配置发布槽、目标资源或来源文件的关闭权。
type ConfigViewOwner struct {
	view     *ConfigView
	material *nasecret.SnapshotOwner
}

// ConfigReadView 只在所属Use内授予材料读取；普通配置与状态仍可作为不可变历史值观察。
// 保存句柄不会延长材料读取资格，也不表示所有目标已经使用本代期望配置。
type ConfigReadView struct {
	view   *ConfigView
	reader *nasecret.SnapshotReader
}

var configViewOwnerFaults [2][5]nalog.EventGate

// NewConfigViewOwner 业务作用：固定完整配置视图并复制同代材料，为请求建立可真实排干的独立读取拥有者。
// 参数说明：
// - ctx：复制准备及交付前取消和期限，不抢占同步复制、清理或日志。
// - view：已绑定有效同代材料的完整视图；调用期间保持句柄变量稳定，不重新校验宿主安装事实。
// - options：独立材料正文、实际请求和复制额度，沿nasecret的有限默认和硬上限。
// 返回：独立Owner；未绑定、代号不一致或失效拒绝，失败清理未交付副本，不修改原视图、不自动脱敏或发布。
func NewConfigViewOwner(ctx context.Context, view *ConfigView, options nasecret.SnapshotOwnerOptions) (result *ConfigViewOwner, err error) {
	var material *nasecret.SnapshotOwner
	completed, delivered := false, false
	defer func() {
		defer func() {
			if !delivered && material != nil {
				// 未交付的独立材料没有外部读者，构造日志异常也必须完成其真实退役。
				material.Close(context.Background())
			}
		}()
		observeConfigViewOwner(0, completed, err)
		delivered = completed
	}()
	if ctx == nil || !validStoredView(view) || view.snapshot.resolution.Report().Nodes == 0 || len(view.statuses) > MaxReloadTargets {
		return nil, ErrConfigViewInvalid
	}
	if view.snapshot.secrets == nil || checkConfigSecretPublication(nil, view.snapshot) != nil {
		// 未绑定不能被当成空材料，避免请求默默丢失本代凭据合同。
		return nil, ErrConfigSecretBinding
	}
	resolution := *view.snapshot.resolution
	snapshot := &ConfigSnapshot{
		version:    view.snapshot.version,
		resolution: &resolution,
	}
	statuses := view.Statuses()
	material, err = nasecret.NewSnapshotOwner(ctx, view.snapshot.secrets, options)
	if err != nil {
		return nil, err
	}
	// 私有配置只保留不可变普通值，材料读取必须经过作用域，不能从旧借用快照旁路取得无限期读取资格。
	result = &ConfigViewOwner{
		view: &ConfigView{
			snapshot: snapshot,
			statuses: statuses,
		},
		material: material,
	}
	completed = true
	return result, nil
}

// Use 业务作用：让一次业务请求固定同代配置、目标状态与受管材料读取能力，关闭不撤回已受理请求。
// 参数说明：
// - ctx：请求准入前的取消和期限，业务回调自行遵守实际操作预算。
// - action：同步请求正文，应等待自己启动的子操作；读取所得字节和配置副本由调用方管理。
// 返回：保留业务错误、panic或Goexit；回调退出后停止新材料复制，等待实际Copy与终态日志结束才归还请求名额。
func (o *ConfigViewOwner) Use(ctx context.Context, action func(*ConfigReadView) error) error {
	if o == nil || o.view == nil || o.material == nil || action == nil {
		observeConfigViewOwner(1, false, ErrConfigViewInvalid)
		return ErrConfigViewInvalid
	}
	view, material := o.view, o.material
	return material.Use(ctx, func(reader *nasecret.SnapshotReader) error {
		observeConfigViewOwner(1, true, nil)
		return action(&ConfigReadView{
			view:   view,
			reader: reader,
		})
	})
}

// Close 业务作用：停止本代新请求，等待既有请求、材料复制与日志退出后清除独立材料副本。
// 参数说明：
// - ctx：本次等待预算，超时不取消既有请求或丢失最后读者的清理责任。
// 返回：独立材料真实退役才成功；沿nasecret关闭错误，不销毁原视图材料、不关闭配置发布槽或外部目标。
func (o *ConfigViewOwner) Close(ctx context.Context) error {
	if o == nil || o.material == nil {
		observeConfigViewOwner(1, false, ErrConfigViewInvalid)
		return ErrConfigViewInvalid
	}
	return o.material.Close(ctx)
}

// Snapshot 业务作用：观察本代材料拥有者的安全规模与真实请求责任，不输出配置或目标名称。
// 参数说明: 无。
// 返回：同代材料状态，nil或零值视为已关闭；Closed仅表示物理清除，Close仍等待最终退役日志。
func (o *ConfigViewOwner) Snapshot() nasecret.SnapshotOwnerState {
	if o == nil {
		return (*nasecret.SnapshotOwner)(nil).Snapshot()
	}
	return o.material.Snapshot()
}

// observeConfigViewOwner 业务作用：有限观察应用同代拥有者构造与非法入口，实际请求和退役由材料拥有者保留观测责任。
// 参数说明：
// - phase：零为构造，一为未初始化或缺少回调的入口。
// - completed：构造已经完整准备，或入口恢复为有效。
// - err：只参与固定错误分类，不输出正文、路径、ID或底层错误文本。
// 返回：取消INFO，期限和容量WARN，其它拒绝ERROR，构造与恢复INFO；同步日志不持状态锁。
func observeConfigViewOwner(phase int, completed bool, err error) {
	if !completed {
		index, reason, level := 4, "abnormal_exit", slog.LevelError
		switch {
		case errors.Is(err, context.Canceled):
			index, reason, level = 0, "canceled", slog.LevelInfo
		case errors.Is(err, context.DeadlineExceeded):
			index, reason, level = 1, "deadline_exceeded", slog.LevelWarn
		case errors.Is(err, nasecret.ErrSnapshotOwnerCapacity):
			index, reason, level = 2, "capacity", slog.LevelWarn
		case err != nil:
			index, reason = 3, "invalid"
		}
		if decision := configViewOwnerFaults[phase][index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration view owner rejected", "operation", "config_view_owner_reject", "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range configViewOwnerFaults[phase] {
		if decision := configViewOwnerFaults[phase][index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration view owner recovered", "operation", "config_view_owner_recovered", "phase", phase, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	if phase == 0 {
		applicationLogger.Info("configuration view owner prepared", "operation", "config_view_owner_prepared")
	}
}

// String 业务作用：避免格式化展开私有配置、目标名和材料。
// 参数说明: 无。
// 返回：固定类型名称。
func (o ConfigViewOwner) String() string {
	return "napp.ConfigViewOwner"
}

// GoString 业务作用：保持详细格式化中的配置与材料保护。
// 参数说明: 无。
// 返回：固定类型名称。
func (o ConfigViewOwner) GoString() string {
	return o.String()
}

// LogValue 业务作用：阻止结构化日志遍历配置拥有者。
// 参数说明: 无。
// 返回：固定类型文本。
func (o ConfigViewOwner) LogValue() slog.Value {
	return slog.StringValue(o.String())
}
