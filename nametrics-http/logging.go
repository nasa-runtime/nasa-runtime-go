package nametrics_http

import (
	"context"

	"nasa/nalog"
)

const (
	faultBusy = iota
	faultMethod
	faultCollection
	faultEncoding
	faultWrite
	faultCapacity
	faultTimeout
	faultAbnormal
	faultAuthorization
	faultStopped
	faultCount
)

type handlerFaults [faultCount]nalog.EventGate

var httpLogger = nalog.For("nametrics-http")
var preparationFaults [2]nalog.EventGate

// observePreparation 业务作用：以固定门禁记录处理器准备拒绝与恢复，不带来源错误或配置内容。
// 参数说明：
// - success：完整固定来源和配置是否已经审计通过。
// - sourceFailure：是否为来源元数据的非配置类失败。
// 返回：配置拒绝WARN、来源失败ERROR或恢复INFO，不初始化或关闭全局日志。
func observePreparation(success, sourceFailure bool) {
	if success {
		for i := range preparationFaults {
			if event := preparationFaults[i].Recovery(); event.Emit {
				httpLogger.Info("Metrics handler preparation recovered", "operation", "prepare_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
	} else {
		index := 0
		if sourceFailure {
			index = 1
		}
		if event := preparationFaults[index].Failure(); event.Emit {
			if sourceFailure {
				httpLogger.Error("Metrics handler source preparation failed", "operation", "prepare_failed", "suppressed", event.Suppressed)
			} else {
				httpLogger.Warn("Metrics handler preparation rejected", "operation", "prepare_rejected", "suppressed", event.Suppressed)
			}
		}
	}
}

// observe 业务作用：输出有限HTTP阶段故障及抑制数，错误正文、请求原文和标签均不参与诊断。
// 参数说明：
// - ctx：原请求任务日志元数据。
// - category：本包固定故障枚举。
// 返回：容量、方法、凭据、停止拒绝或超时WARN，其它失败ERROR；门禁锁在日志I/O前解除。
func (s *handlerState) observe(ctx context.Context, category int) {
	event := s.faults[category].Failure()
	if !event.Emit {
		return
	}
	reasons := [...]string{
		"busy",
		"method",
		"collection",
		"encoding",
		"write",
		"capacity",
		"timeout",
		"abnormal",
		"authorization",
		"stopped",
	}
	if category == faultBusy || category == faultMethod || category == faultCapacity || category == faultTimeout || category == faultAuthorization || category == faultStopped {
		httpLogger.WarnContext(ctx, "Metrics HTTP stage rejected", "operation", "http_rejected", "owner_id", s.id, "reason", reasons[category], "suppressed", event.Suppressed)
	} else {
		httpLogger.ErrorContext(ctx, "Metrics HTTP stage failed", "operation", "http_failed", "owner_id", s.id, "reason", reasons[category], "suppressed", event.Suppressed)
	}
}

// recover 业务作用：成功完整写入后记录固定故障来源恢复，不把来源快照成功误写成网络交付确认。
// 参数说明：
// - ctx：原请求任务日志元数据。
// 返回：可恢复门禁的恢复INFO；永久停止不记录恢复，不持容量或来源控制锁执行日志I/O。
func (s *handlerState) recover(ctx context.Context) {
	for i := range s.faults {
		if i == faultStopped {
			// 停止资格不可逆，旧请求成功不能被解释为本实例重新开放了采集入口。
			continue
		}
		if event := s.faults[i].Recovery(); event.Emit {
			httpLogger.InfoContext(ctx, "Metrics HTTP stage recovered", "operation", "http_recovered", "owner_id", s.id, "category", i, "suppressed", event.Suppressed)
		}
	}
}
