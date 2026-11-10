package nainbox_mysql

import "nasa/nalog"

var inboxLogger = nalog.For("nainbox-mysql")
var configurationGate nalog.EventGate
var configurationCancelGate nalog.EventGate

// observeConfiguration 业务作用：记录持久入口准备失败与恢复，不展开配置或原错误材料。
// 参数说明：
// - valid：本次准备是否已经通过结构与来源核验。
// 返回：失败有限ERROR，后续有效准备INFO恢复；不安装额外日志所有者。
func observeConfiguration(valid bool) {
	if valid {
		if event := configurationCancelGate.Recovery(); event.Emit {
			inboxLogger.Info("MySQL inbox preparation resumed", "operation", "configuration_cancel_recovered", "suppressed", event.Suppressed)
		}
		if event := configurationGate.Recovery(); event.Emit {
			inboxLogger.Info("MySQL inbox configuration accepted", "operation", "configuration_recovered", "suppressed", event.Suppressed)
		}
	} else if event := configurationGate.Failure(); event.Emit {
		inboxLogger.Error("MySQL inbox configuration declined", "operation", "configuration_reject", "suppressed", event.Suppressed)
	}
}

// observePreparationCancellation 业务作用：将没有接流的准备取消与持久化执行失败分开观察。
// 参数说明: 无。
// 返回：固定有限INFO，不输出context或来源材料。
func observePreparationCancellation() {
	if event := configurationCancelGate.Failure(); event.Emit {
		inboxLogger.Info("MySQL inbox preparation canceled", "operation", "configuration_cancel", "suppressed", event.Suppressed)
	}
}

// observe 业务作用：在真实操作额度仍保留时记录固定拒绝、事务内完成和后续恢复，不把claim记成提交成功。
// 参数说明：
// - cause：原裁决，只检查是否为空，不调用任意错误方法。
// - category：封闭基础设施、容量或执行前取消类别。
// 返回：容量WARN、执行前取消INFO、失败ERROR、恢复INFO及事务内完成DEBUG；不输出消息身份、SQL或原错误。
func (s *inboxState) observe(cause error, category int) {
	if cause == nil {
		for i := range s.faults {
			if event := s.faults[i].Recovery(); event.Emit {
				inboxLogger.Info("MySQL inbox claim recovered", "operation", "claim_recovered", "category", i, "suppressed", event.Suppressed)
			}
		}
		inboxLogger.Debug("MySQL inbox transactional claim completed", "operation", "claim_complete")
		return
	}
	if event := s.faults[category].Failure(); event.Emit {
		switch category {
		case 1:
			inboxLogger.Warn("MySQL inbox capacity declined", "operation", "claim_reject", "category", category, "suppressed", event.Suppressed)
		case 2:
			inboxLogger.Info("MySQL inbox claim canceled before execution", "operation", "claim_reject", "category", category, "suppressed", event.Suppressed)
		default:
			inboxLogger.Error("MySQL inbox claim unconfirmed", "operation", "claim_reject", "category", category, "suppressed", event.Suppressed)
		}
	}
}
