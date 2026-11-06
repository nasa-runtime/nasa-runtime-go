package napp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
	"nasa/nasecret"
)

const MaxReloadTargets = 1024
const MaxReloadTargetBytes = MaxResourceNameBytes

var ErrConfigSnapshotInvalid = errors.New("napp: invalid configuration snapshot")
var ErrConfigSectionMissing = errors.New("napp: configuration section is missing")
var ErrConfigViewInvalid = errors.New("napp: invalid configuration view or target status")
var ErrConfigViewCapacity = errors.New("napp: configuration target capacity exceeded")

// ReloadState 描述单个目标相对于期望配置的实际结论，缺少状态不能视为已应用。
type ReloadState string

const (
	ReloadApplied         ReloadState = "applied"
	ReloadApplyFailed     ReloadState = "apply_failed"
	ReloadRestartRequired ReloadState = "restart_required"
)

// ReloadStatus 保留目标最后成功版本；构造此值不会执行安装、回滚或重启。
type ReloadStatus struct {
	State ReloadState
	// AppliedVersion 为0表示尚无成功应用记录；失败与重启要求不得冒用新的期望版本。
	AppliedVersion uint64
}

// ConfigSnapshot 固定一份已经求值的配置、可选同代材料读取能力与宿主分配的期望版本，不持有全局更新入口。
// 材料只借用，实际使用者结束后由宿主销毁；快照不取得文件根、来源读取权或材料销毁权。
type ConfigSnapshot struct {
	version    uint64
	resolution *naml.Resolution
	secrets    *nasecret.SecretSnapshot
}

// ConfigView 把期望快照、其中可选的同代材料与目标状态绑定为固定视图；后续发布不改变旧视图的代际。
// 本类型不解析密钥材料，也不声称全部外部资源已经跟上期望版本。
type ConfigView struct {
	snapshot *ConfigSnapshot
	statuses map[string]ReloadStatus
}

var configViewFaults [2][2]nalog.EventGate
var configAccessFaults [2][9]nalog.EventGate

// NewConfigSnapshot 业务作用：固定完整求值结果与正的期望版本，使一次业务操作可持有稳定配置。
// 参数说明：
// - version：宿主分配的期望版本，必须非零；跨快照递增由发布方负责。
// - resolution：naml 完整求值的不可变结果，宿主须已完成适用的来源权限、结构校验及材料保护。
// 返回：共享不可变值的独立快照；不重新读取、求值、脱敏或应用配置，nil 与未初始化结果拒绝。
func NewConfigSnapshot(version uint64, resolution *naml.Resolution) (*ConfigSnapshot, error) {
	if version == 0 || resolution == nil || resolution.Report().Nodes == 0 {
		observeConfigView(0, 0, 0, ErrConfigSnapshotInvalid)
		return nil, ErrConfigSnapshotInvalid
	}
	result := &ConfigSnapshot{
		version:    version,
		resolution: resolution,
	}
	observeConfigView(0, version, 0, nil)
	return result, nil
}

// NewConfigView 业务作用：将宿主的实际应用结论与期望快照整批冻结，拒绝未来或不完整的成功版本。
// 参数说明：
// - snapshot：有效期望快照；其版本不等于各组件最后成功版本。
// - statuses：最多1024个稳定目标名称及状态，调用期间不得修改；名称最多256字节，语法同命名资源。
// 返回：独立状态表与固定快照；非法名称、状态或版本整体拒绝，不推断缺失目标成功，不验证宿主安装事实。
func NewConfigView(snapshot *ConfigSnapshot, statuses map[string]ReloadStatus) (result *ConfigView, err error) {
	defer func() {
		observeConfigView(1, snapshot.Version(), len(statuses), err)
	}()
	if snapshot == nil || snapshot.version == 0 || snapshot.resolution == nil {
		return nil, ErrConfigViewInvalid
	}
	// 先限制目标集合，避免任意组件名称扩展为无界状态目录。
	if len(statuses) > MaxReloadTargets {
		return nil, ErrConfigViewCapacity
	}
	frozen := make(map[string]ReloadStatus, len(statuses))
	for target, status := range statuses {
		if !validResourceName(target) || status.AppliedVersion > snapshot.version {
			return nil, ErrConfigViewInvalid
		}
		switch status.State {
		case ReloadApplied:
			// 当前版本成功必须由宿主实际安装事实支持，旧成功版本不能掩盖仍未应用的期望配置。
			if status.AppliedVersion != snapshot.version {
				return nil, ErrConfigViewInvalid
			}
		case ReloadApplyFailed, ReloadRestartRequired:
		default:
			return nil, ErrConfigViewInvalid
		}
		frozen[target] = status
	}
	return &ConfigView{
		snapshot: snapshot,
		statuses: frozen,
	}, nil
}

// Version 业务作用：提供当前快照的固定期望版本，不访问后续全局状态。
// 参数说明: 无。
// 返回：构造时版本；nil 或未初始化快照为0，不表示组件已应用。
func (s *ConfigSnapshot) Version() uint64 {
	if s == nil {
		return 0
	}
	return s.version
}

// Tree 业务作用：向有权调用者提供同一快照的独立配置容器。
// 参数说明: 无。
// 返回：完整树副本；nil 或未初始化快照返回nil，正文可能含敏感材料，读取不会自动脱敏。
func (s *ConfigSnapshot) Tree() map[string]any {
	if s == nil || s.resolution == nil {
		return nil
	}
	return s.resolution.Tree()
}

// Bind 业务作用：只从本快照绑定宿主类型，避免业务操作在字段读取之间切换期望版本。
// 参数说明：
// - ctx：逐节点复制和绑定过程的取消及期限。
// - binder：宿主固定输入、目标容量和未知字段策略的 naml 绑定器。
// - target：宿主独占的非nil目标指针，全部绑定成功才替换其值。
// 返回：成功绑定报告；失败保持原目标，沿 naml 错误和日志语义，不读取更新版本或重新求值表达式。
func (s *ConfigSnapshot) Bind(ctx context.Context, binder *naml.Binder, target any) (naml.BindReport, error) {
	return s.BindSection(ctx, "", binder, target)
}

// Lookup 业务作用：从同一固定快照取得独立子树，避免组件读取时复制无关配置或再次解释表达式。
// 参数说明：
// - ctx：路径遍历、复制及交付前的取消和期限。
// - path：naml确切字段和数组路径，空串表示根，最多4096字节和128段。
// 返回：节点副本及是否存在，缺失与显式null保持区别；无效快照或路径、取消均不交付部分结果。
func (s *ConfigSnapshot) Lookup(ctx context.Context, path string) (value any, exists bool, err error) {
	completed := false
	defer func() {
		observeConfigAccess(0, s.Version(), completed, err)
	}()
	if s == nil || s.version == 0 || s.resolution == nil {
		return nil, false, ErrConfigSnapshotInvalid
	}
	value, exists, err = s.resolution.Lookup(ctx, path)
	completed = err == nil
	return value, exists, err
}

// BindSection 业务作用：只对固定快照中的一个配置段执行受检类型绑定，不把未声明的段默认为零值。
// 参数说明：
// - ctx：节点读取和绑定的取消及期限。
// - path：naml确切字段和数组路径，空串表示整个快照。
// - binder：宿主固定策略的绑定器，对选中节点执行独立输入和目标预算。
// - target：宿主独占的非nil目标指针，完整成功才替换。
// 返回：成功绑定计数；缺失返回ErrConfigSectionMissing，显式null交给目标类型判断，失败保持原目标。
func (s *ConfigSnapshot) BindSection(ctx context.Context, path string, binder *naml.Binder, target any) (report naml.BindReport, err error) {
	completed := false
	defer func() {
		observeConfigAccess(1, s.Version(), completed, err)
	}()
	if ctx == nil || binder == nil || s == nil || s.version == 0 || s.resolution == nil {
		return naml.BindReport{}, ErrConfigSnapshotInvalid
	}
	if err := ctx.Err(); err != nil {
		return naml.BindReport{}, err
	}
	value, exists, err := s.Lookup(ctx, path)
	if err != nil {
		return naml.BindReport{}, err
	}
	if !exists {
		// 必需段缺失不能转换为零值配置，否则可能把未声明的目标误报为已准备。
		return naml.BindReport{}, ErrConfigSectionMissing
	}
	report, err = binder.Bind(ctx, value, target)
	completed = err == nil
	return report, err
}

// observeConfigAccess 业务作用：分别观察快照读取与段绑定的固定失败，正常读取缺失不冒充必需段绑定成功。
// 参数说明：
// - phase：读取或绑定的固定阶段位置。
// - version：本次固定快照版本，非法接收者可能为0。
// - completed：实际调用是否完整返回成功。
// - err：正常返回错误；未完成且nil表示异常退出。
// 返回：只有失败与恢复输出有限事件，不逐次记录正常读取，也不输出字段路径或材料。
func observeConfigAccess(phase int, version uint64, completed bool, err error) {
	operation := [...]string{"config_snapshot_lookup", "config_snapshot_bind"}[phase]
	if !completed {
		index, reason, level := configSourceReason(err)
		if errors.Is(err, ErrConfigSnapshotInvalid) {
			index, reason, level = 0, "invalid", slog.LevelError
		} else if errors.Is(err, ErrConfigSectionMissing) {
			index, reason, level = 8, "missing_section", slog.LevelError
		} else if index == 6 {
			reason = "read_failed"
		}
		if decision := configAccessFaults[phase][index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration snapshot access rejected", "operation", operation, "version", version, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range configAccessFaults[phase] {
		if decision := configAccessFaults[phase][index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration snapshot access completed after rejection", "operation", operation, "version", version, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// Snapshot 业务作用：取得视图固定的期望快照，保持后续多次读取的版本一致。
// 参数说明: 无。
// 返回：不可变快照；nil 或未初始化视图返回nil，不代表所有目标已应用。
func (v *ConfigView) Snapshot() *ConfigSnapshot {
	if v == nil {
		return nil
	}
	return v.snapshot
}

// Statuses 业务作用：提供与期望快照同时固定的完整目标应用状态。
// 参数说明: 无。
// 返回：独立状态表；目标名可能敏感，nil 或未初始化视图返回nil，缺失目标没有成功结论。
func (v *ConfigView) Statuses() map[string]ReloadStatus {
	if v == nil || v.statuses == nil {
		return nil
	}
	result := make(map[string]ReloadStatus, len(v.statuses))
	for target, status := range v.statuses {
		result[target] = status
	}
	return result
}

// Status 业务作用：读取同一视图中显式登记的目标结论，不把缺失状态当作已应用。
// 参数说明：
// - target：稳定目标名；不合法或超长名称视为未登记。
// 返回：状态副本与是否存在，未登记时返回零值及false。
func (v *ConfigView) Status(target string) (ReloadStatus, bool) {
	if v == nil || !validResourceName(target) {
		return ReloadStatus{}, false
	}
	status, exists := v.statuses[target]
	return status, exists
}

// String 业务作用：避免快照默认格式化泄漏配置正文。
// 参数说明: 无。
// 返回：仅固定版本，不包含来源、值或摘要。
func (s ConfigSnapshot) String() string {
	return fmt.Sprintf("napp.ConfigSnapshot{version:%d}", s.version)
}

// GoString 业务作用：保持详细快照格式化的材料保护。
// 参数说明: 无。
// 返回：仅固定版本。
func (s ConfigSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：让结构化日志只观察快照期望版本。
// 参数说明: 无。
// 返回：不含配置正文的版本属性。
func (s ConfigSnapshot) LogValue() slog.Value {
	return slog.GroupValue(slog.Uint64("version", s.version))
}

// String 业务作用：避免视图默认格式化展开目标名称和配置材料。
// 参数说明: 无。
// 返回：固定版本与状态数量。
func (v ConfigView) String() string {
	return fmt.Sprintf("napp.ConfigView{version:%d,targets:%d}", v.snapshot.Version(), len(v.statuses))
}

// GoString 业务作用：保持详细视图格式化的材料保护。
// 参数说明: 无。
// 返回：固定版本与状态数量。
func (v ConfigView) GoString() string {
	return v.String()
}

// LogValue 业务作用：向结构化日志提供安全视图规模，不展开各目标名称。
// 参数说明: 无。
// 返回：固定版本与目标数量。
func (v ConfigView) LogValue() slog.Value {
	return slog.GroupValue(slog.Uint64("version", v.snapshot.Version()), slog.Int("targets", len(v.statuses)))
}

// observeConfigView 业务作用：使用固定状态观察快照与视图的整批构造，不把声明的状态当作实际安装事件。
// 参数说明：
// - phase：快照或视图的固定阶段位置。
// - version：成功快照的期望版本，失败时可能为0。
// - targets：声明数量，只作安全规模使用。
// - err：固定非法或容量错误。
// 返回：构造与恢复INFO、容量WARN、非法声明ERROR，不输出目标或配置材料。
func observeConfigView(phase int, version uint64, targets int, err error) {
	operation := [...]string{"config_snapshot", "config_view"}[phase]
	if err != nil {
		index, reason, level := 0, "invalid", slog.LevelError
		if errors.Is(err, ErrConfigViewCapacity) {
			index, reason, level = 1, "capacity", slog.LevelWarn
		}
		if decision := configViewFaults[phase][index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration view rejected", "operation", operation, "result", "rejected", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range configViewFaults[phase] {
		if decision := configViewFaults[phase][index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration view observed valid", "operation", operation, "result", "recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	applicationLogger.Info("configuration view prepared", "operation", operation, "result", "prepared", "version", version, "targets", targets)
}
