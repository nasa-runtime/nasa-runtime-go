package napp

import (
	"context"
	"errors"
	"log/slog"

	"nasa/nalog"
	"nasa/naml"
)

var configDriverConstructionFaults [17]nalog.EventGate

// configDriverReason 业务作用：统一驱动与来源失败的有限类别，不记录任意错误正文。
// 参数说明：
// - err：实际失败原因，nil表示异常控制流。
// 返回：固定索引、原因与级别；观察器退出归为不可继续的ERROR。
func configDriverReason(err error) (int, string, slog.Level) {
	if errors.Is(err, naml.ErrFileWatcherExited) {
		return 16, "observer_failed", slog.LevelError
	}
	if errors.Is(err, ErrConfigDriverExited) {
		return 7, "abnormal_exit", slog.LevelError
	}
	if errors.Is(err, naml.ErrFileWatcherStopped) {
		return 9, "stopped", slog.LevelWarn
	}
	return configReloadReason(err)
}

// observeConfigDriverConstruction 业务作用：记录驱动绑定的有限拒绝及恢复，不因不同文件或目标创建日志状态。
// 参数说明：
// - err：初始化结论，nil清除先前初始化失败观察。
// 返回：同步输出且不持控制锁；成功启动事件由实际循环记录。
func observeConfigDriverConstruction(err error) {
	if err != nil {
		index, reason, level := configDriverReason(err)
		if decision := configDriverConstructionFaults[index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration source driver rejected", "operation", "config_driver_construct", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range configDriverConstructionFaults {
		if decision := configDriverConstructionFaults[index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration source driver options observed valid", "operation", "config_driver_construct_recovered", "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// observeConfigDriver 业务作用：分别记录候选处理与真实等待的有限失败，成功等待不能清除候选失败。
// 参数说明：
// - phase：0为重扫，1为等待，均为固定内部阶段。
// - err：正常失败原因，nil表示本阶段成功。
// 返回：同步日志完成后返回；调用方继续保留实际扫描或终态等待责任。
func (d *FileConfigDriver) observeConfigDriver(phase int, err error) {
	if err != nil {
		index, reason, level := configDriverReason(err)
		if decision := d.faults[phase][index].Failure(); decision.Emit {
			applicationLogger.Log(context.Background(), level, "configuration source driver operation rejected", "operation", "config_driver_reject", "owner_id", d.state.OwnerID, "phase", phase, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range d.faults[phase] {
		if decision := d.faults[phase][index].Recovery(); decision.Emit {
			applicationLogger.Info("configuration source driver operation recovered", "operation", "config_driver_recovered", "owner_id", d.state.OwnerID, "phase", phase, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
}

// String 业务作用：阻止默认格式化展开来源基线和借入资源。
// 参数说明: 无。
// 返回：固定类型标识。
func (d *FileConfigDriver) String() string {
	return "napp.FileConfigDriver{}"
}

// GoString 业务作用：保持详细格式化的材料保护。
// 参数说明: 无。
// 返回：固定类型标识。
func (d *FileConfigDriver) GoString() string {
	return d.String()
}

// LogValue 业务作用：避免结构化日志递归读取驱动持有的配置材料。
// 参数说明: 无。
// 返回：固定类型标识。
func (d *FileConfigDriver) LogValue() slog.Value {
	return slog.StringValue(d.String())
}
