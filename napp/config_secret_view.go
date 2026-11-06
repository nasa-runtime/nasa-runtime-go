package napp

import (
	"context"
	"errors"

	"nasa/nalog"
	"nasa/nasecret"
)

var (
	// ErrConfigSecretBinding 表示配置或材料未初始化、材料已经销毁，或绑定代号不一致。
	ErrConfigSecretBinding = errors.New("napp: unavailable or mismatched configuration secret binding")
	// ErrConfigSecretRequired 表示已绑定材料的发布链不能切换为未声明材料的视图。
	ErrConfigSecretRequired = errors.New("napp: configuration secret binding required")
)

var configSecretBindingFaults [2]nalog.EventGate

// WithSecrets 业务作用：为固定配置绑定同代材料的借用读取能力，使同一业务操作无需再次查询全局材料代际。
// 参数说明：
// - secrets：已准备、尚未销毁且代号与配置一致的材料快照；构造与实际使用期间由宿主维持其存活。
// 返回：独立配置句柄，捕获两份不可变内容的身份，不修改原快照、不复制材料正文或取得销毁权；未初始化、已销毁或代号不符时拒绝。
func (s *ConfigSnapshot) WithSecrets(secrets *nasecret.SecretSnapshot) (result *ConfigSnapshot, err error) {
	defer func() {
		observeConfigSecretBinding(0, err)
	}()
	if s == nil || s.version == 0 || s.resolution == nil || s.resolution.Report().Nodes == 0 || secrets == nil {
		return nil, ErrConfigSecretBinding
	}
	state := secrets.Snapshot()
	if state.Destroyed || state.Generation != s.version {
		return nil, ErrConfigSecretBinding
	}
	// 捕获材料和配置句柄，宿主重新赋值原变量不能偷偷替换已经绑定的内容；Destroy仍作用于原共享材料存储。
	material := *secrets
	resolution := *s.resolution
	return &ConfigSnapshot{
		version:    s.version,
		resolution: &resolution,
		secrets:    &material,
	}, nil
}

// CopySecret 业务作用：只从本配置绑定的同代集合读取独立材料副本，避免跨字段读取切换代际。
// 参数说明：
// - ctx：材料复制及交付前的取消和期限，不抢占同步日志或正在进行的复制。
// - id：确切材料ID，沿nasecret身份语法，不从普通配置值解释secret引用。
// 返回：独立副本与是否存在，缺失为nil、false、nil；未绑定或已经销毁时拒绝，成功副本的使用和清除由调用方负责。
func (s *ConfigSnapshot) CopySecret(ctx context.Context, id string) ([]byte, bool, error) {
	if s == nil || s.secrets == nil {
		observeConfigSecretBinding(1, ErrConfigSecretBinding)
		return nil, false, ErrConfigSecretBinding
	}
	// 此处只观察绑定是否存在；真正复制、销毁冲突、取消和异常的责任由材料快照承担，不在副本交付后附加日志。
	observeConfigSecretBinding(1, nil)
	return s.secrets.Copy(ctx, id)
}

// SecretState 业务作用：提供本配置绑定的材料代号与存活状态，便于宿主区分未绑定、空集合和已销毁。
// 参数说明: 无。
// 返回：安全规模及是否绑定；状态不是使用租约，宿主仍须在所有实际读者退出后才销毁材料。
func (s *ConfigSnapshot) SecretState() (nasecret.SnapshotState, bool) {
	if s == nil || s.secrets == nil {
		return nasecret.SnapshotState{}, false
	}
	return s.secrets.Snapshot(), true
}

// checkConfigSecretPublication 业务作用：在发布与安装之前拒绝材料绑定退化或已不可用的候选，保留同一视图内的代际关系。
// 参数说明：
// - current：当前配置，初次构造发布槽时可为nil。
// - next：已经完成结构验证的新配置。
// 返回：新材料可读且代号匹配、旧绑定没有被隐式丢弃时成功；只作短内存状态复核，不取得使用租约或销毁权。
func checkConfigSecretPublication(current, next *ConfigSnapshot) error {
	if current != nil && current.secrets != nil && next.secrets == nil {
		// 移除全部材料也必须显式提供同代空集合，不能通过遗漏绑定绕过这一代的材料准备。
		return ErrConfigSecretRequired
	}
	if next.secrets != nil {
		state := next.secrets.Snapshot()
		if state.Destroyed || state.Generation != next.version {
			return ErrConfigSecretBinding
		}
	}
	return nil
}

// observeConfigSecretBinding 业务作用：对配置材料绑定及读取入口可用性保留固定拒绝和恢复事件，不输出ID或正文。
// 参数说明：
// - phase：零为绑定构造，一为读取入口的绑定存在性，不表示材料尚未被宿主销毁。
// - err：固定绑定错误，nil表示该阶段条件已满足。
// 返回：拒绝ERROR、恢复与构造完成INFO；读取入口正常可用不逐次输出，底层材料读取独立观察实际结果。
func observeConfigSecretBinding(phase int, err error) {
	operation := [2]string{"config_secret_bind", "config_secret_access"}[phase]
	gate := &configSecretBindingFaults[phase]
	if err != nil {
		if decision := gate.Failure(); decision.Emit {
			applicationLogger.Error("configuration secret binding rejected", "operation", operation, "result", "rejected", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	if decision := gate.Recovery(); decision.Emit {
		applicationLogger.Info("configuration secret binding available", "operation", operation, "result", "recovered", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	if phase == 0 {
		applicationLogger.Info("configuration secret binding prepared", "operation", operation, "result", "prepared")
	}
}
