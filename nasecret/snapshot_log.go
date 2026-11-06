package nasecret

import (
	"context"
	"fmt"
	"log/slog"

	"nasa/nalog"
)

var snapshotFaults [3][8]nalog.EventGate

// observeSnapshotPhase 业务作用：为整代构造、读取和比较保留独立有限故障窗口，不按任意ID增长状态。
// 参数说明：
// - phase：0为构造、1为读取、2为变化比较。
// - err：正常错误或表示异常退出的nil，不输出原始正文。
// - success：该阶段是否完整成功。
// 返回：在存储锁外同步输出失败或恢复，原调用继续承担真实日志责任。
func observeSnapshotPhase(phase int, err error, success bool) {
	operation := [...]string{"secret_snapshot_build", "secret_snapshot_read", "secret_snapshot_compare"}[phase]
	if !success {
		index, reason, level := secretReason(err)
		if decision := snapshotFaults[phase][index].Failure(); decision.Emit {
			secretLogger.Log(context.Background(), level, "secret snapshot operation rejected", "operation", operation, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range snapshotFaults[phase] {
		if decision := snapshotFaults[phase][index].Recovery(); decision.Emit {
			secretLogger.Info("secret snapshot operation observed valid", "operation", operation+"_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// observeSnapshotBuild 业务作用：记录整代材料准备完成，不把本地构造等同于资源或业务已发布。
// 参数说明：
// - result：已经完成全部复制的快照，失败时为nil。
// - err：正常错误，不输出身份或材料。
// - normal：是否正常返回，异常保持原控制流。
// 返回：成功INFO只包含代号、条目和总长；任何同步日志结束之前都尚未交付结果。
func observeSnapshotBuild(result *SecretSnapshot, err error, normal bool) {
	if !normal || err != nil || result == nil {
		if !normal {
			err = nil
		}
		observeSnapshotPhase(0, err, false)
		return
	}
	observeSnapshotPhase(0, nil, true)
	state := result.Snapshot()
	secretLogger.Info("secret snapshot prepared", "operation", "secret_snapshot_prepared", "generation", state.Generation, "entries", state.Entries, "material_bytes", state.Bytes)
}

// observeSnapshotRead 业务作用：区分正常缺失与真实读取失败，缺失不解除先前故障，成功读取只记录恢复。
// 参数说明：
// - err：正常失败，原始正文不会写入日志。
// - normal：是否正常返回，异常按固定类别观察。
// - found：是否实际取得所请求材料或完整目录。
// 返回：日志在存储锁外同步完成，不为每次正常读取或缺失逐条输出。
func observeSnapshotRead(err error, normal, found bool) {
	if normal && err == nil && !found {
		return
	}
	if !normal {
		err = nil
	}
	observeSnapshotPhase(1, err, normal && err == nil)
}

// String 业务作用：使快照的普通格式化只显示非敏感代号、规模与销毁状态。
// 参数说明: 无。
// 返回：固定状态文本，不输出身份列表、正文或摘要。
func (s SecretSnapshot) String() string {
	state := s.Snapshot()
	return fmt.Sprintf("nasecret.SecretSnapshot{generation:%d,entries:%d,bytes:%d,destroyed:%t}", state.Generation, state.Entries, state.Bytes, state.Destroyed)
}

// GoString 业务作用：保持详细格式化中的同代材料保护边界。
// 参数说明: 无。
// 返回：与String相同的非敏感状态文本。
func (s SecretSnapshot) GoString() string {
	return s.String()
}

// LogValue 业务作用：阻止结构化日志递归展开快照的材料与身份索引。
// 参数说明: 无。
// 返回：固定的非敏感状态文本。
func (s SecretSnapshot) LogValue() slog.Value {
	return slog.StringValue(s.String())
}
